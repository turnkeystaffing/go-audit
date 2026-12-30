package audit

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/turnkeystaffing/go-authclient"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// AIN-356 AC-8: an audit service that hangs or refuses connections fills the producer's buffer; Log
// must not wait for it.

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

// fillBuffer logs events until the worker is busy with its first batch and the buffer is full.
func fillBuffer(t *testing.T, router *AuditRouter) {
	t.Helper()
	for range router.config.BatchSize {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
	// the worker sends the batch as soon as it has read its last event
	require.Eventually(t, func() bool { return router.BufferLen() == 0 }, 5*time.Second, time.Millisecond)
	for router.BufferLen() < router.BufferCap() {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
}

// fullProducer is a producer whose audit service is out of order and whose event buffer is full.
type fullProducer struct {
	*ProducerRouter
	dir      string
	requests <-chan struct{} // batches at the audit service; nil when it refuses connections
	logs     *syncBuffer
}

// startFullProducer builds one with NewProducerRouter; prepare runs before it starts. The worker
// is busy with its first batch for at least 5 s: in one request to a service that hangs, or in
// the waits between its attempts at one that refuses connections.
func startFullProducer(t *testing.T, refuses bool, redis pkgredis.RedisClient, prepare func(p fullProducer)) fullProducer {
	t.Helper()
	cfg := testProducerRouterConfig(t)
	var requests <-chan struct{}
	release := func() {}
	if refuses {
		cfg.HTTP.BaseURL = "http://127.0.0.1:1" // port 1: refuses connections
		cfg.HTTP.MaxRetries, cfg.HTTP.RetryBaseDelay = 1, 5*time.Second
	} else {
		cfg.HTTP.BaseURL, requests, release = newHangingAuditServer(t)
		cfg.HTTP.Timeout = 5 * time.Second
	}
	cfg.RedisClient = redis
	cfg.RedisQueue = DefaultRedisQueueWriterConfig() // with its queue limit, as producers set it
	cfg.RouterConfig = DefaultConfig()
	cfg.RouterConfig.BufferSize, cfg.RouterConfig.BatchSize = 100, 10
	logs := &syncBuffer{}
	pr, err := NewProducerRouter(cfg, bufTestLogger(logs))
	require.NoError(t, err)
	p := fullProducer{ProducerRouter: pr, dir: cfg.FileDir, requests: requests, logs: logs}
	if prepare != nil {
		prepare(p)
	}
	ctx, stop := context.WithCancel(context.Background())
	require.NoError(t, pr.Router.Start(ctx))
	t.Cleanup(func() {
		stop() // ends the worker's attempts
		release()
		_ = pr.Router.Shutdown(context.Background())
	})
	fillBuffer(t, pr.Router)
	if requests != nil {
		waitFor(t, requests, "the worker's first batch")
	}
	return p
}

// eventsInFiles returns the events in a fallback directory.
func eventsInFiles(t *testing.T, dir string) []string {
	t.Helper()
	var lines []string
	for _, name := range jsonlFiles(t, dir) {
		data, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		lines = append(lines, strings.Split(strings.TrimSpace(string(data)), "\n")...)
	}
	return lines
}

// outOfOrder names the two ways the audit service is out of order (startFullProducer's refuses).
var outOfOrder = map[string]bool{"service hangs": false, "service refuses connections": true}

// fallbackCase is one state of Redis and where an event goes then.
type fallbackCase struct {
	redis   pkgredis.RedisClient
	written func(t *testing.T, dir string) []string
}

func fallbackCases() map[string]fallbackCase {
	mock, failing := newQueueRedis(), newMockRedisWithErrors()
	failing.setLPushErr(errRedis)
	return map[string]fallbackCase{
		"to the Redis queue": {mock, func(*testing.T, string) []string {
			return mock.GetListData(DefaultRedisQueueWriterConfig().QueueKey)
		}},
		"to the file without Redis":    {nil, eventsInFiles},
		"to the file when Redis fails": {failing, eventsInFiles},
	}
}

func TestLog_BufferFullAndAuditServiceOutOfOrder_WrittenToTheFallbackWithoutWaiting(t *testing.T) {
	for service, refuses := range outOfOrder {
		for name, tc := range fallbackCases() {
			t.Run(service+", "+name, func(t *testing.T) {
				p := startFullProducer(t, refuses, tc.redis, func(p fullProducer) {
					p.Router.RegisterEnricher(func(_ context.Context, e *AuditEvent) error {
						e.ContextData = map[string]interface{}{"enrichment.test": "enriched"}
						return nil
					})
				})
				received, processed := p.Router.metrics.EventsReceived.Load(), p.Router.metrics.EventsProcessed.Load()

				event := createTestEvent()
				start := time.Now()
				require.NoError(t, p.Router.Log(context.Background(), event))
				assert.Less(t, time.Since(start), 2*time.Second, "Log waited for the audit service")

				written := tc.written(t, p.dir)
				require.Len(t, written, 1)
				var stored FinalAuditEvent
				require.NoError(t, json.Unmarshal([]byte(written[0]), &stored))
				assert.Equal(t, event.ID, stored.ID)
				assert.Equal(t, "enriched", stored.EnrichmentMetadata["enrichment.test"])
				assert.Empty(t, p.requests, "no request for it to the audit service")
				assert.Equal(t, received+1, p.Router.metrics.EventsReceived.Load(), "counted once")
				assert.Equal(t, processed+1, p.Router.metrics.EventsProcessed.Load())
				assert.NotContains(t, p.logs.String(), "failed to enrich event")
			})
		}
	}
}

// Without a fallback writer the HTTPWriter is the only place for the event: Log still sends it.
func TestLog_BufferFullAndOnlyTheHTTPWriter_StillSent(t *testing.T) {
	url, requests, release := newHangingAuditServer(t)
	cfg := createChainTestConfig()
	cfg.BufferSize, cfg.BatchSize = 100, 10
	router := NewAuditRouter(cfg, bufTestLogger(&syncBuffer{}), testNoopRedis())
	router.RegisterWriter(newTestHTTPWriter(t, url), true)
	require.NoError(t, router.Start(context.Background()))
	t.Cleanup(func() {
		release()
		_ = router.Shutdown(context.Background())
	})
	fillBuffer(t, router)
	waitFor(t, requests, "the worker's first batch")

	logged := make(chan error, 1)
	go func() { logged <- router.Log(context.Background(), createTestEvent()) }()
	waitFor(t, requests, "the event at the audit service")
	release()
	require.Error(t, <-logged, "the server answers 503, so the caller learns the event is lost")
}

// contextRecorder is a token provider that notes a request made without a deadline. The worker's
// requests have one.
type contextRecorder struct {
	authclient.TokenProvider
	sawNoDeadline atomic.Bool
}

func (c *contextRecorder) Token(ctx context.Context) (string, error) {
	if _, limited := ctx.Deadline(); !limited {
		c.sawNoDeadline.Store(true)
	}
	return c.TokenProvider.Token(ctx)
}

// When neither Redis nor the file can hold the event, the audit service is its last chance: Log
// tries it rather than losing the event.
func TestLog_BufferFullAndNoFallbackWorks_SentToTheAuditService(t *testing.T) {
	contexts := &contextRecorder{TokenProvider: NewMockTokenProvider("test-token")}
	p := startFullProducer(t, false, nil, func(p fullProducer) {
		p.Replayer.httpWriter.tokenProvider = contexts
		// a directory in the file's place: the writer can't open it, not even as root
		setWriterDay(p.Replayer.writer, 2)
		require.NoError(t, os.Mkdir(filepath.Join(p.dir, "audit-2026-01-02.jsonl"), 0o700))
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logged := make(chan error, 1)
	go func() { logged <- p.Router.Log(ctx, createTestEvent()) }()
	select {
	case <-p.requests:
	case err := <-logged:
		t.Fatalf("Log returned %v, but the event is stored nowhere", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the event was not sent")
	}
	assert.True(t, contexts.sawNoDeadline.Load(), "its last chance has the time the HTTPWriter needs")
	cancel()
	require.Error(t, <-logged, "the caller learns that nothing took the event")
	assert.Equal(t, uint64(1), p.Router.metrics.EventsFailed.Load())
	assert.Equal(t, uint64(1), p.Router.metrics.EventsLost.Load())
	assert.Zero(t, p.Router.metrics.EventsCriticalRejected.Load(), "it wasn't a critical event")
	assert.Contains(t, p.logs.String(), "buffer full: all writers failed, event lost")
}

// The buffer can also fill up during the call, between Log's check and its send: the event takes
// the same path after the 100 ms it waits for space.
func TestLog_BufferFillsUpDuringTheCall_WrittenToTheFallbackWithoutWaiting(t *testing.T) {
	for service, refuses := range outOfOrder {
		for name, tc := range fallbackCases() {
			t.Run(service+", "+name, func(t *testing.T) {
				p := startFullProducer(t, refuses, tc.redis, nil)
				p.Router.config.BufferSize++ // the check sees space the channel doesn't have

				event := createTestEvent()
				start := time.Now()
				require.NoError(t, p.Router.Log(context.Background(), event))
				assert.Less(t, time.Since(start), 2*time.Second, "Log waited for the audit service")
				written := tc.written(t, p.dir)
				require.Len(t, written, 1)
				assert.Contains(t, written[0], event.ID.String())
			})
		}
	}
}

// A caller whose context ends while it waits for buffer space, such as a canceled request, doesn't
// cost the event: it goes to the file.
func TestLog_CanceledWhileWaitingForBufferSpace_WrittenToTheFile(t *testing.T) {
	p := startFullProducer(t, false, nil, nil)
	p.Router.config.BufferSize++ // the check sees space the channel doesn't have
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	event := createTestEvent()
	require.NoError(t, p.Router.Log(ctx, event))
	written := eventsInFiles(t, p.dir)
	require.Len(t, written, 1)
	assert.Contains(t, written[0], event.ID.String())
}

// A fan-out router writes an event it has no buffer space for to all writers, as before.
func TestLog_BufferFullWithFanOut_WrittenToAllWriters(t *testing.T) {
	cfg := createTestConfig()
	cfg.BufferSize, cfg.BatchSize = 100, 10
	cfg.FlushInterval = time.Minute // the first flush is a full batch, however slow the machine is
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
	blocking.WaitForBlock() // the worker hangs in the first batch, which the others have by then:
	require.True(t, first.WaitForEvents(cfg.BatchSize, 5*time.Second))
	require.True(t, second.WaitForEvents(cfg.BatchSize, 5*time.Second))
	for router.BufferLen() < router.BufferCap() {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}

	event := createTestEvent()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond) // ends the blocking writer's turn
	defer cancel()
	require.NoError(t, router.Log(ctx, event))
	for _, w := range []*MockWriter{first, second} {
		calls := w.GetWriteBatchCalls()
		require.Len(t, calls, 2, w.Name())
		require.Len(t, calls[1], 1, w.Name())
		assert.Equal(t, event.ID, calls[1][0].ID, w.Name())
	}
}

// breakWrites makes every write of fw fail until the returned function is called.
func breakWrites(t *testing.T, fw *FileWriter) (restore func()) {
	t.Helper()
	fw.mu.Lock()
	defer fw.mu.Unlock()
	require.NoError(t, fw.ensureFile())
	working := fw.currentFile
	readOnly, err := os.Open(fw.currentPath)
	require.NoError(t, err)
	fw.currentFile = readOnly
	return func() {
		fw.mu.Lock()
		defer fw.mu.Unlock()
		require.NoError(t, readOnly.Close())
		fw.currentFile = working
	}
}

// breakSync gives fw a pipe for a file: it takes the writes and can't be synced. It returns the
// end to read them from. The path is one that can't be checked, so fw keeps the pipe open.
func breakSync(t *testing.T, fw *FileWriter) io.Reader {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	fw.mu.Lock()
	defer fw.mu.Unlock()
	require.NoError(t, fw.ensureFile())
	blocked := filepath.Join(fw.currentPath, "x") // below a file: ENOTDIR, not ErrNotExist
	require.NoError(t, fw.currentFile.Close())
	fw.currentFile, fw.currentPath = w, blocked
	return r
}

// FileWriter.writeBatch reports what WriteBatch hides: an event that isn't in the file.
func TestFileWriter_FailedWrite_ReportedByWriteBatchOnly(t *testing.T) {
	unmarshalable := makeTestFinalEvent()
	unmarshalable.EnrichmentMetadata = map[string]interface{}{"enrichment.bad": make(chan int)}
	for name, tc := range map[string]struct {
		event   FinalAuditEvent
		prepare func(t *testing.T, fw *FileWriter)
		want    string
	}{
		"write fails": {makeTestFinalEvent(), func(t *testing.T, fw *FileWriter) {
			t.Cleanup(breakWrites(t, fw))
		}, "file writer: write event: "},
		"sync fails": {makeTestFinalEvent(), func(t *testing.T, fw *FileWriter) {
			breakSync(t, fw)
		}, "file writer: sync file: "},
		"event can't be encoded": {unmarshalable, func(*testing.T, *FileWriter) {}, "file writer: marshal event: "},
	} {
		t.Run(name, func(t *testing.T) {
			fw := newClaimTestWriter(t, t.TempDir())
			tc.prepare(t, fw)
			require.ErrorContains(t, fw.writeBatch(context.Background(), []FinalAuditEvent{tc.event}), tc.want)
			require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{tc.event}), "always nil")
		})
	}
}

// freezingRedis is a Redis server that answers until freeze is called, then accepts connections
// and commands and answers nothing.
func freezingRedis(t *testing.T) (addr string, freeze func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	var frozen atomic.Bool
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return // the test is over
			}
			go func() {
				defer conn.Close()
				lines := bufio.NewScanner(conn)
				for lines.Scan() {
					// a command is "*<n>", then "$<length>" and the text for each of its n parts
					parts, isCommand := strings.CutPrefix(lines.Text(), "*")
					if !isCommand {
						continue
					}
					n, _ := strconv.Atoi(parts)
					name := ""
					for i := 0; i < 2*n && lines.Scan(); i++ {
						if i == 1 {
							name = strings.ToUpper(lines.Text())
						}
					}
					switch {
					case frozen.Load():
					case name == "HELLO":
						_, _ = conn.Write([]byte("-ERR unknown command\r\n")) // as Redis before 6 does
					default:
						_, _ = conn.Write([]byte("+OK\r\n"))
					}
				}
			}()
		}
	}()
	return listener.Addr().String(), func() { frozen.Store(true) }
}

// AC-10: with the audit service and Redis both hanging, Log waits for Redis only so long, and the
// event goes to the file. One client is built as producers build it, with Redis's own timeouts; the
// other waits longer for an answer but respects the context's deadline.
func TestLog_BufferFullAndRedisHangsToo_InTheFileWithinFiveSeconds(t *testing.T) {
	for name, newClient := range map[string]func(t *testing.T, addr string) goredis.UniversalClient{
		"default timeouts": func(t *testing.T, addr string) goredis.UniversalClient {
			host, port, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			portNumber, err := strconv.Atoi(port)
			require.NoError(t, err)
			client, err := pkgredis.NewUniversalClient(&pkgredis.ClientConfig{Host: host, Port: portNumber, PoolSize: 5, MaxRetries: 3})
			require.NoError(t, err)
			return client
		},
		"long read timeout with ContextTimeoutEnabled": func(_ *testing.T, addr string) goredis.UniversalClient {
			return goredis.NewClient(&goredis.Options{Addr: addr, ReadTimeout: 8 * time.Second, ContextTimeoutEnabled: true})
		},
	} {
		t.Run(name, func(t *testing.T) {
			addr, freeze := freezingRedis(t)
			client := newClient(t, addr)
			t.Cleanup(func() { _ = client.Close() })
			require.NoError(t, client.Ping(context.Background()).Err(), "Redis worked before")
			freeze()

			p := startFullProducer(t, false, pkgredis.NewPrefixedClient(client, "test:"), nil)
			event := createTestEvent()
			start := time.Now()
			require.NoError(t, p.Router.Log(context.Background(), event))
			waited := time.Since(start)
			t.Log("Log waited", waited)
			assert.Less(t, waited, 5*time.Second)
			assert.Greater(t, waited, 900*time.Millisecond, "Redis was tried first")
			written := eventsInFiles(t, p.dir)
			require.NotEmpty(t, written)
			assert.Contains(t, strings.Join(written, "\n"), event.ID.String())
		})
	}
}

// A Redis that is only slow still gets the event.
func TestLog_BufferFullAndRedisSlow_StillQueued(t *testing.T) {
	redis := newExpireRecorder()
	redis.pushDelay = 300 * time.Millisecond
	p := startFullProducer(t, true, redis, nil)
	require.NoError(t, p.Router.Log(context.Background(), createTestEvent()))
	assert.Len(t, redis.GetListData(DefaultRedisQueueWriterConfig().QueueKey), 1)
	assert.Empty(t, eventsInFiles(t, p.dir))
}

// deadlineWriter is a custom writer that notes whether it was given a time limit.
type deadlineWriter struct {
	*MockWriter
	limited bool
}

func (w *deadlineWriter) WriteBatch(ctx context.Context, events []FinalAuditEvent) error {
	_, w.limited = ctx.Deadline()
	return w.MockWriter.WriteBatch(ctx, events)
}

// The time limit is for Redis, when another writer is left to try. A custom writer, or a Redis
// queue that is an event's only place, gets the time it needs.
func TestLog_BufferFull_NoLimitForACustomOrTheLastWriter(t *testing.T) {
	custom := &deadlineWriter{MockWriter: NewMockWriter("custom")}
	router := NewAuditRouter(createChainTestConfig(), bufTestLogger(&syncBuffer{}), testNoopRedis())
	router.RegisterWriter(custom, true)
	router.RegisterWriter(NewMockWriter("next"), false)
	require.NoError(t, router.logBufferFull(context.Background(), createTestEvent()))
	require.Equal(t, 1, custom.GetWriteBatchCallCount())
	assert.False(t, custom.limited)

	for name, tc := range map[string]struct {
		next    []AuditWriter
		limited bool
	}{"no writer after it": {nil, false}, "a writer after it": {[]AuditWriter{NewMockWriter("next")}, true}} {
		t.Run("Redis with "+name, func(t *testing.T) {
			redis := newExpireRecorder()
			cfg := DefaultRedisQueueWriterConfig()
			queue, err := NewRedisQueueWriter(withTestService(cfg), redis, bufTestLogger(&syncBuffer{}))
			require.NoError(t, err)
			router := NewAuditRouter(createChainTestConfig(), bufTestLogger(&syncBuffer{}), testNoopRedis())
			for _, w := range append([]AuditWriter{queue}, tc.next...) {
				router.RegisterWriter(w, false)
			}
			require.NoError(t, router.logBufferFull(context.Background(), createTestEvent()))
			left := redis.deadlineFor("LPUSH " + cfg.QueueKey)
			if !tc.limited {
				assert.Equal(t, time.Duration(-1), left, "no deadline")
				return
			}
			assert.Positive(t, left)
			assert.LessOrEqual(t, left, time.Second, "with 2 s, many callers at once wait over AC-10's 5 s")
		})
	}
}
