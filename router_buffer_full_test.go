package audit

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// AIN-356 AC-8: an audit service that hangs fills the producer's buffer; Log must not wait for it.

// newHangingAuditServer accepts batches and doesn't answer them until release is called (at the
// latest at the end of the test). The returned channel gets a value for each batch.
func newHangingAuditServer(t *testing.T) (url string, requests <-chan struct{}, release func()) {
	t.Helper()
	answer, arrived := make(chan struct{}), make(chan struct{}, 1000)
	srv := newTestAuditServer(t)
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-answer
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	release = sync.OnceFunc(func() { close(answer) })
	t.Cleanup(release) // before the server closes, which waits for its handlers
	return srv.server.URL, arrived, release
}

// fillBuffer logs events until the worker hangs in its HTTP request and the buffer is full.
func fillBuffer(t *testing.T, router *AuditRouter, requests <-chan struct{}) {
	t.Helper()
	for range router.config.BatchSize {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
	waitFor(t, requests, "the worker's first batch")
	for router.BufferLen() < router.BufferCap() {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
}

func TestLog_BufferFullAndAuditServiceHangs_WrittenToTheFallbackWithoutWaiting(t *testing.T) {
	queued := func(t *testing.T, client *pkgredis.MockRedisClient) []uuid.UUID {
		var ids []uuid.UUID
		for _, data := range client.GetListData(DefaultRedisQueueWriterConfig().QueueKey) {
			var e FinalAuditEvent
			require.NoError(t, json.Unmarshal([]byte(data), &e))
			ids = append(ids, e.ID)
		}
		return ids
	}
	inFile := func(t *testing.T, dir string) []uuid.UUID {
		var ids []uuid.UUID
		for _, name := range jsonlFiles(t, dir) {
			ids = append(ids, eventIDsInFile(t, filepath.Join(dir, name))...)
		}
		return ids
	}
	mock, failingRedis := pkgredis.NewMockRedisClient(), newMockRedisWithErrors()
	failingRedis.setLPushErr(errRedis)
	for name, tc := range map[string]struct {
		redis   pkgredis.RedisClient
		written func(t *testing.T, dir string) []uuid.UUID
	}{
		"to the Redis queue":           {mock, func(t *testing.T, _ string) []uuid.UUID { return queued(t, mock) }},
		"to the file without Redis":    {nil, inFile},
		"to the file when Redis fails": {failingRedis, inFile},
	} {
		t.Run(name, func(t *testing.T) {
			url, requests, release := newHangingAuditServer(t)
			cfg := testProducerRouterConfig(t)
			cfg.HTTP.BaseURL = url
			cfg.HTTP.Timeout = 5 * time.Second
			cfg.RedisClient = tc.redis
			cfg.RouterConfig = DefaultConfig()
			cfg.RouterConfig.BufferSize, cfg.RouterConfig.BatchSize = 100, 10
			logs := &syncBuffer{}
			pr, err := NewProducerRouter(cfg, bufTestLogger(logs))
			require.NoError(t, err)
			require.NoError(t, pr.Router.Start(context.Background()))
			t.Cleanup(func() {
				release()
				_ = pr.Router.Shutdown(context.Background())
			})
			fillBuffer(t, pr.Router, requests)
			received := pr.Router.metrics.EventsReceived.Load()

			event := createTestEvent()
			start := time.Now()
			require.NoError(t, pr.Router.Log(context.Background(), event))
			assert.Less(t, time.Since(start), 2*time.Second, "Log waited for the audit service")

			assert.Equal(t, []uuid.UUID{event.ID}, tc.written(t, cfg.FileDir))
			assert.Empty(t, requests, "no request for it to the audit service")
			assert.Equal(t, received+1, pr.Router.metrics.EventsReceived.Load(), "counted once")
			assert.NotContains(t, logs.String(), "failed to enrich event")
		})
	}
}

// Without a fallback writer the HTTPWriter is the only place for the event: Log still sends it.
func TestLog_BufferFullAndOnlyTheHTTPWriter_StillSent(t *testing.T) {
	url, requests, release := newHangingAuditServer(t)
	cfg := createChainTestConfig()
	cfg.BufferSize, cfg.BatchSize = 100, 10
	router := NewAuditRouter(cfg, slog.New(slog.NewTextHandler(os.Stdout, nil)), testNoopRedis())
	router.RegisterWriter(newTestHTTPWriter(t, url), true)
	require.NoError(t, router.Start(context.Background()))
	t.Cleanup(func() { _ = router.Shutdown(context.Background()) })
	fillBuffer(t, router, requests)

	logged := make(chan error, 1)
	go func() { logged <- router.Log(context.Background(), createTestEvent()) }()
	select {
	case <-requests:
	case <-time.After(5 * time.Second):
		t.Error("the event was not sent")
	}
	release()
	require.Error(t, <-logged, "the server answers 503, so the caller learns the event is lost")
}

// When neither Redis nor the file can hold the event, the audit service is its last chance: Log
// tries it rather than losing the event.
func TestLog_BufferFullAndNoFallbackWorks_SentToTheAuditService(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write to a read-only directory")
	}
	url, requests, release := newHangingAuditServer(t)
	cfg := testProducerRouterConfig(t)
	cfg.HTTP.BaseURL = url
	cfg.RedisClient = nil
	cfg.RouterConfig = DefaultConfig()
	cfg.RouterConfig.BufferSize, cfg.RouterConfig.BatchSize = 100, 10
	pr, err := NewProducerRouter(cfg, bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	require.NoError(t, os.Chmod(cfg.FileDir, 0o500))
	require.NoError(t, pr.Router.Start(context.Background()))
	t.Cleanup(func() {
		release()
		_ = pr.Router.Shutdown(context.Background())
	})
	fillBuffer(t, pr.Router, requests)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logged := make(chan error, 1)
	go func() { logged <- pr.Router.Log(ctx, createTestEvent()) }()
	select {
	case <-requests:
	case err := <-logged:
		t.Fatalf("Log returned %v, but the event is stored nowhere", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the event was not sent")
	}
	cancel()
	require.Error(t, <-logged, "the caller learns that nothing took the event")
	assert.Equal(t, uint64(1), pr.Router.metrics.EventsLost.Load())
	assert.Zero(t, pr.Router.metrics.EventsCriticalRejected.Load(), "it wasn't a critical event")
}

// The buffer can also fill between Log's check and its send: the event takes the same path after
// the 100 ms it waits for space.
func TestLog_NoBufferSpaceInTime_WrittenToTheFallbackWithoutWaiting(t *testing.T) {
	url, requests, release := newHangingAuditServer(t)
	cfg := testProducerRouterConfig(t)
	cfg.HTTP.BaseURL = url
	cfg.HTTP.Timeout = 5 * time.Second
	cfg.RedisClient = nil
	cfg.RouterConfig = DefaultConfig()
	cfg.RouterConfig.BufferSize, cfg.RouterConfig.BatchSize = 100, 10
	pr, err := NewProducerRouter(cfg, bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	require.NoError(t, pr.Router.Start(context.Background()))
	t.Cleanup(func() {
		release()
		_ = pr.Router.Shutdown(context.Background())
	})
	fillBuffer(t, pr.Router, requests)
	pr.Router.config.BufferSize++ // the check sees space the channel doesn't have

	event := createTestEvent()
	start := time.Now()
	require.NoError(t, pr.Router.Log(context.Background(), event))
	assert.Less(t, time.Since(start), 2*time.Second, "Log waited for the audit service")
	files := jsonlFiles(t, cfg.FileDir)
	require.Len(t, files, 1)
	assert.Equal(t, []uuid.UUID{event.ID}, eventIDsInFile(t, filepath.Join(cfg.FileDir, files[0])))
}

// A fan-out router writes an event it has no buffer space for to all writers, as before.
func TestLog_BufferFullWithFanOut_WrittenToAllWriters(t *testing.T) {
	cfg := createTestConfig()
	cfg.BufferSize, cfg.BatchSize = 100, 10
	router := NewAuditRouter(cfg, bufTestLogger(&syncBuffer{}), testNoopRedis())
	blocking, first, second := NewBlockingMockWriter("blocking"), NewMockWriter("first"), NewMockWriter("second")
	router.RegisterWriter(first, true)
	router.RegisterWriter(second, true)
	router.RegisterWriter(blocking, false)
	require.NoError(t, router.Start(context.Background()))
	t.Cleanup(func() {
		blocking.Unblock()
		_ = router.Shutdown(context.Background())
	})
	for range cfg.BatchSize {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
	blocking.WaitForBlock() // the worker hangs in the first batch
	for router.BufferLen() < router.BufferCap() {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}

	event := createTestEvent()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond) // ends the blocking writer's turn
	defer cancel()
	require.NoError(t, router.Log(ctx, event))
	for _, w := range []*MockWriter{first, second} {
		calls := w.GetWriteBatchCalls()
		last := calls[len(calls)-1]
		require.Len(t, last, 1, w.Name())
		assert.Equal(t, event.ID, last[0].ID, w.Name())
	}
}
