package audit

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// AIN-356 AC-8: an audit service that hangs fills the producer's buffer; Log must not wait for it.

// failingPushRedis is a Redis whose LPush fails.
type failingPushRedis struct{ pkgredis.RedisClient }

func (failingPushRedis) LPush(context.Context, string, ...interface{}) (int64, error) {
	return 0, errors.New("redis unavailable")
}

func (f failingPushRedis) Unprefixed() pkgredis.RedisClient { return f }

// newHangingAuditServer accepts requests and doesn't answer them until release is
// called. The returned channel gets a value for each request.
func newHangingAuditServer(t *testing.T) (url string, requests <-chan struct{}, release func()) {
	t.Helper()
	answer, arrived := make(chan struct{}), make(chan struct{}, 1000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-answer
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, arrived, func() { close(answer) }
}

// fillBuffer logs events until the worker hangs in its HTTP request and the buffer is full.
func fillBuffer(t *testing.T, router *AuditRouter, requests <-chan struct{}) {
	t.Helper()
	for range router.config.BatchSize {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
	<-requests // the worker sends the first batch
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
	mock := pkgredis.NewMockRedisClient()
	for name, tc := range map[string]struct {
		redis   pkgredis.RedisClient
		written func(t *testing.T, dir string) []uuid.UUID
	}{
		"to the Redis queue":           {mock, func(t *testing.T, _ string) []uuid.UUID { return queued(t, mock) }},
		"to the file without Redis":    {nil, inFile},
		"to the file when Redis fails": {failingPushRedis{pkgredis.NewMockRedisClient()}, inFile},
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
