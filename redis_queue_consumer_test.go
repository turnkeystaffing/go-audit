package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// mockAuditLogger implements AuditLogger for tests.
type mockAuditLogger struct {
	mu     sync.Mutex
	events []*AuditEvent
	logErr error // if set, Log() returns this error
}

func (m *mockAuditLogger) Log(_ context.Context, event *AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.logErr != nil {
		return m.logErr
	}
	m.events = append(m.events, event)
	return nil
}

func (m *mockAuditLogger) LogCritical(_ context.Context, event *AuditEvent) error {
	return m.Log(context.Background(), event)
}

func (m *mockAuditLogger) getEvents() []*AuditEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]*AuditEvent, len(m.events))
	copy(result, m.events)
	return result
}

// syncBuffer is a thread-safe bytes.Buffer for use with slog in concurrent tests.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (sb *syncBuffer) Write(p []byte) (int, error) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Write(p)
}

func (sb *syncBuffer) String() string {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.String()
}

// bufTestLogger creates a slog.Logger that writes to a syncBuffer for assertions.
// Named differently from testLogger() in http_writer_test.go (same package).
func bufTestLogger(buf *syncBuffer) *slog.Logger {
	var w io.Writer = buf
	if buf == nil {
		w = io.Discard
	}
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func defaultTestConfig() RedisQueueConsumerConfig {
	return RedisQueueConsumerConfig{
		QueueKey:     "test:queue",
		BRPOPTimeout: 50 * time.Millisecond,
	}
}

func pushEvent(t *testing.T, client *pkgredis.MockRedisClient, key string, event *AuditEvent) {
	t.Helper()
	finalEvent := FinalAuditEvent{
		AuditEvent: *event,
		EnrichedAt: time.Now(),
	}
	// Producers stamp metadata.service (RedisQueueWriter); do the same unless the test set one.
	if _, ok := finalEvent.ContextData["service"]; !ok {
		finalEvent.ContextData = map[string]interface{}{"service": testServiceName}
		for k, v := range event.ContextData {
			finalEvent.ContextData[k] = v
		}
	}
	data, err := json.Marshal(finalEvent)
	require.NoError(t, err)
	_, err = client.LPush(context.Background(), key, string(data))
	require.NoError(t, err)
}

func TestNewRedisQueueConsumer_NilRedisClient_Panics(t *testing.T) {
	assert.PanicsWithValue(t, "NewRedisQueueConsumer: redisClient cannot be nil", func() {
		NewRedisQueueConsumer(defaultTestConfig(), nil, &mockAuditLogger{}, bufTestLogger(nil))
	})
}

func TestNewRedisQueueConsumer_NilRouter_Panics(t *testing.T) {
	assert.PanicsWithValue(t, "NewRedisQueueConsumer: router cannot be nil", func() {
		NewRedisQueueConsumer(defaultTestConfig(), pkgredis.NewMockRedisClient(), nil, bufTestLogger(nil))
	})
}

func TestNewRedisQueueConsumer_NilLogger_Panics(t *testing.T) {
	assert.PanicsWithValue(t, "NewRedisQueueConsumer: log cannot be nil", func() {
		NewRedisQueueConsumer(defaultTestConfig(), pkgredis.NewMockRedisClient(), &mockAuditLogger{}, nil)
	})
}

func TestRedisQueueConsumer_StartShutdown_HappyPath(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	err = consumer.Shutdown(ctx)
	require.NoError(t, err)
}

func TestRedisQueueConsumer_DoubleStart_ReturnsError(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)
	defer consumer.Shutdown(ctx) //nolint:errcheck

	err = consumer.Start(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "already running")
}

func TestRedisQueueConsumer_DoubleShutdown_Idempotent(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	err = consumer.Shutdown(ctx)
	require.NoError(t, err)

	// Second shutdown should be idempotent — no panic from double close(stopCh)
	err = consumer.Shutdown(ctx)
	assert.NoError(t, err)
}

func TestRedisQueueConsumer_DrainOne_ValidEvent(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	event := &AuditEvent{
		Action:       "test.action",
		ResourceType: "test.resource",
	}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Wait for the consumer to drain the event
	require.Eventually(t, func() bool {
		return len(router.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	events := router.getEvents()
	require.Len(t, events, 1)
	assert.Equal(t, "test.action", events[0].Action)
	assert.Equal(t, "test.resource", events[0].ResourceType)
}

func TestRedisQueueConsumer_DrainOne_MalformedJSON(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	// Push invalid JSON
	_, err := client.LPush(context.Background(), "test:queue", "not-valid-json{{{")
	require.NoError(t, err)

	ctx := context.Background()
	err = consumer.Start(ctx)
	require.NoError(t, err)

	// Wait for the consumer to process (and skip) the malformed event
	require.Eventually(t, func() bool {
		return logBuf.String() != "" && len(client.GetListData("test:queue")) == 0
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	// No events routed — malformed was skipped
	assert.Empty(t, router.getEvents())
	// Error was logged
	assert.Contains(t, logBuf.String(), "malformed event")
}

func TestRedisQueueConsumer_DrainOne_BRPopTimeout(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Assert no "brpop error" log appears over 150ms of empty-queue BRPOP cycles.
	// Uses require.Never instead of time.Sleep per project test rules.
	require.Never(t, func() bool {
		return strings.Contains(logBuf.String(), "brpop error")
	}, 150*time.Millisecond, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	// No events routed
	assert.Empty(t, router.getEvents())
}

func TestRedisQueueConsumer_DrainOne_RouterLogError(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{logErr: errors.New("router failure")}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	event := &AuditEvent{Action: "test.action", ResourceType: "test.resource"}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Wait for the consumer to process the event
	require.Eventually(t, func() bool {
		return logBuf.String() != "" && len(client.GetListData("test:queue")) == 0
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	assert.Contains(t, logBuf.String(), "failed to route event")
}

func TestRedisQueueConsumer_ContextCancellation(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx, cancel := context.WithCancel(context.Background())
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Cancel context — consumer should exit
	cancel()

	// Consumer should stop within a reasonable time
	require.Eventually(t, func() bool {
		// After context cancellation, Shutdown should be a no-op or succeed quickly
		return consumer.Shutdown(context.Background()) == nil
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRedisQueueConsumer_ShutdownInterruptsBRPOP(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	start := time.Now()
	err = consumer.Shutdown(ctx)
	require.NoError(t, err)
	elapsed := time.Since(start)

	// Shutdown should complete within a reasonable time (BRPOP timeout + margin)
	assert.Less(t, elapsed, 5*time.Second)
}

func TestRedisQueueConsumer_PanicRecovery(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	logBuf := &syncBuffer{}

	// Create a router that panics
	panicRouter := &panicAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, panicRouter, bufTestLogger(logBuf))

	event := &AuditEvent{Action: "panic.trigger", ResourceType: "test"}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Wait specifically for the panic log — not just any log content, since
	// Start() itself writes to the buffer. The goroutine panics during drainOne
	// when panicAuditLogger.Log() is called, then defer recovery writes the panic log.
	require.Eventually(t, func() bool {
		return strings.Contains(logBuf.String(), "goroutine panicked")
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	assert.Contains(t, logBuf.String(), "goroutine panicked")
	assert.Contains(t, logBuf.String(), "stack")
}

type panicAuditLogger struct{}

func (p *panicAuditLogger) Log(_ context.Context, _ *AuditEvent) error {
	panic("intentional panic in router")
}

func (p *panicAuditLogger) LogCritical(_ context.Context, _ *AuditEvent) error {
	panic("intentional panic in router")
}

func TestRedisQueueConsumer_RedisErrorBackoff(t *testing.T) {
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}

	// Create a mock that returns errors on BRPop
	errorClient := &brpopErrorClient{
		MockRedisClient: pkgredis.NewMockRedisClient(),
		brpopErr:        errors.New("connection refused"),
		callCount:       &atomic.Int32{},
	}

	consumer := NewRedisQueueConsumer(defaultTestConfig(), errorClient, router, bufTestLogger(logBuf))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Let it run — with backoff, it should NOT spin rapidly
	time.Sleep(300 * time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	// With exponential backoff (1s, 2s, 4s...), in 300ms we should have very few calls
	calls := errorClient.callCount.Load()
	assert.Less(t, calls, int32(10), "expected backoff to limit call rate, got %d calls", calls)

	assert.Contains(t, logBuf.String(), "brpop error")
	assert.Contains(t, logBuf.String(), "backing off")
}

func TestRedisQueueConsumer_BackoffResets_OnSuccess(t *testing.T) {
	router := &mockAuditLogger{}
	client := pkgredis.NewMockRedisClient()

	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	// Push an event — success should reset the backoff counter
	event := &AuditEvent{Action: "test.success", ResourceType: "test"}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return len(router.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	assert.Len(t, router.getEvents(), 1)
}

func TestRedisQueueConsumer_ConfigValidation(t *testing.T) {
	cfg := RedisQueueConsumerConfig{BRPOPTimeout: -1}
	err := cfg.Validate()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "must not be negative")
}

func TestRedisQueueConsumer_ConfigDefaults(t *testing.T) {
	cfg := DefaultRedisQueueConsumerConfig()
	assert.Equal(t, "audit:fallback:queue", cfg.QueueKey)
	assert.Equal(t, 2*time.Second, cfg.BRPOPTimeout)

	// Validate should pass on default config
	require.NoError(t, cfg.Validate())
}

func TestRedisQueueConsumer_MultipleEvents_FIFO(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	// Push events in order: A, B, C
	for _, action := range []string{"A", "B", "C"} {
		pushEvent(t, client, "test:queue", &AuditEvent{
			Action:       action,
			ResourceType: "test",
		})
	}

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return len(router.getEvents()) >= 3
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	events := router.getEvents()
	require.Len(t, events, 3)
	// LPUSH+BRPOP = FIFO: A first, then B, then C
	assert.Equal(t, "A", events[0].Action)
	assert.Equal(t, "B", events[1].Action)
	assert.Equal(t, "C", events[2].Action)
}

// brpopErrorClient wraps MockRedisClient but overrides BRPop to return errors.
type brpopErrorClient struct {
	*pkgredis.MockRedisClient
	brpopErr  error
	callCount *atomic.Int32
}

func (c *brpopErrorClient) BRPop(ctx context.Context, timeout time.Duration, keys ...string) ([]string, error) {
	c.callCount.Add(1)
	if c.brpopErr != nil {
		return nil, c.brpopErr
	}
	return c.MockRedisClient.BRPop(ctx, timeout, keys...)
}

// Ensure brpopErrorClient satisfies RedisClient
var _ pkgredis.RedisClient = (*brpopErrorClient)(nil)

// Ensure mockAuditLogger satisfies AuditLogger
var _ AuditLogger = (*mockAuditLogger)(nil)

func TestRedisQueueConsumer_ShutdownWithoutStart(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	// Shutdown without Start should be a no-op (idempotent)
	err := consumer.Shutdown(context.Background())
	assert.NoError(t, err)
}

func TestRedisQueueConsumer_InvalidConfig_Panics(t *testing.T) {
	assert.Panics(t, func() {
		NewRedisQueueConsumer(
			RedisQueueConsumerConfig{BRPOPTimeout: -1},
			pkgredis.NewMockRedisClient(),
			&mockAuditLogger{},
			bufTestLogger(nil),
		)
	})
}

func TestRedisQueueConsumer_DrainOne_ShortResult(t *testing.T) {
	// Test the len(result) < 2 guard
	client := &shortResultClient{
		MockRedisClient: pkgredis.NewMockRedisClient(),
	}
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	ctx := context.Background()
	err := consumer.drainOne(ctx)
	require.NoError(t, err)

	assert.Contains(t, logBuf.String(), "unexpected brpop result length")
}

type shortResultClient struct {
	*pkgredis.MockRedisClient
}

func (c *shortResultClient) BRPop(ctx context.Context, timeout time.Duration, keys ...string) ([]string, error) {
	return []string{"only-key"}, nil
}

var _ pkgredis.RedisClient = (*shortResultClient)(nil)

func TestRedisQueueConsumer_DrainOne_ContextCancelled(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Pre-cancel

	err := consumer.drainOne(ctx)
	assert.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestRedisQueueConsumer_DrainOne_OversizedEvent(t *testing.T) {
	// Events over the limit (1 MiB plus 1 KiB for the service stamp) are rejected before
	// json.Unmarshal (OOM prevention). The size is written out, so raising the limit fails here.
	oversizedPayload := strings.Repeat("x", 1<<20+1<<10+1)
	client := &oversizedResultClient{
		MockRedisClient: pkgredis.NewMockRedisClient(),
		payload:         oversizedPayload,
	}
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	err := consumer.drainOne(context.Background())
	require.NoError(t, err)

	assert.Contains(t, logBuf.String(), "event exceeds size limit")
	assert.Empty(t, router.getEvents(), "oversized event should be skipped")
}

type oversizedResultClient struct {
	*pkgredis.MockRedisClient
	payload string
}

func (c *oversizedResultClient) BRPop(_ context.Context, _ time.Duration, keys ...string) ([]string, error) {
	return []string{keys[0], c.payload}, nil
}

var _ pkgredis.RedisClient = (*oversizedResultClient)(nil)

func TestRedisQueueConsumer_DrainOne_EmptyBRPopResult(t *testing.T) {
	// BRPop returns empty slice — should log warning, not panic
	client := &emptyResultClient{
		MockRedisClient: pkgredis.NewMockRedisClient(),
	}
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	err := consumer.drainOne(context.Background())
	require.NoError(t, err)

	assert.Contains(t, logBuf.String(), "unexpected brpop result length")
	assert.Empty(t, router.getEvents())
}

type emptyResultClient struct {
	*pkgredis.MockRedisClient
}

func (c *emptyResultClient) BRPop(_ context.Context, _ time.Duration, _ ...string) ([]string, error) {
	return []string{}, nil
}

var _ pkgredis.RedisClient = (*emptyResultClient)(nil)

func TestRedisQueueConsumer_DrainOne_ValidJSONWrongStructure(t *testing.T) {
	// Valid JSON but wrong structure (array instead of object) — json.Unmarshal
	// into a struct returns an error, so this is treated as malformed and skipped.
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	// Push valid JSON that can't unmarshal into FinalAuditEvent
	_, err := client.LPush(context.Background(), "test:queue", `["not","an","object"]`)
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	require.Eventually(t, func() bool {
		return len(client.GetListData("test:queue")) == 0
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	// Array-into-struct unmarshal error → logged and skipped, no event routed
	assert.Empty(t, router.getEvents(), "wrong-structure JSON should be skipped")
	assert.Contains(t, logBuf.String(), "malformed event")
}

func TestRedisQueueConsumer_GoroutineActuallyRuns(t *testing.T) {
	// Verify that after Start(), the goroutine is executing by observing
	// it drain an event within a bounded time.
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	event := &AuditEvent{Action: "goroutine.proof", ResourceType: "test"}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	// If goroutine wasn't running, this would timeout
	require.Eventually(t, func() bool {
		return len(router.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond, "goroutine must be running to drain event")

	consumer.Shutdown(ctx) //nolint:errcheck

	events := router.getEvents()
	require.Len(t, events, 1)
	assert.Equal(t, "goroutine.proof", events[0].Action)
}

func TestRedisQueueConsumer_ContextDeadlineExceeded(t *testing.T) {
	// Verify context.DeadlineExceeded is handled without spurious WARN log
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.NoError(t, consumer.Start(ctx))

	// Wait for deadline to expire and consumer to exit
	require.Eventually(t, func() bool {
		return consumer.Shutdown(context.Background()) == nil
	}, 2*time.Second, 10*time.Millisecond)

	// Should NOT contain backoff warning — deadline is handled cleanly
	assert.NotContains(t, logBuf.String(), "brpop error, backing off")
}

func TestRedisQueueConsumer_StartShutdownStart_Cycle(t *testing.T) {
	// Verify consumer cannot be restarted after Shutdown — running flag
	// is cleared by Shutdown, but channels are closed. A new Start must
	// create fresh channels.
	client := pkgredis.NewMockRedisClient()
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	ctx := context.Background()

	// First cycle
	require.NoError(t, consumer.Start(ctx))
	require.NoError(t, consumer.Shutdown(ctx))

	// Second cycle — Start should create new channels and work
	require.NoError(t, consumer.Start(ctx))

	// Push event to verify second cycle is functional
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "cycle2", ResourceType: "test"})

	require.Eventually(t, func() bool {
		return len(router.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	events := router.getEvents()
	require.Len(t, events, 1)
	assert.Equal(t, "cycle2", events[0].Action)
}

// --- Dead-letter for events without a valid service (AIN-347 AC-9) ---

// expireRecorder wraps MockRedisClient to record Expire calls and fail LPUSH to one key.
type expireRecorder struct {
	*pkgredis.MockRedisClient
	mu          sync.Mutex
	expires     map[string]time.Duration
	failPushKey string
	expireErr   error
	deadlines   map[string]time.Duration // per command: time left on the context when it ran
	pushDelay   time.Duration            // how long each LPUSH takes
	// expireFinds counts down EXPIRE calls that find the key already expired: the list
	// is deleted (its old TTL ran out right after the push) and EXPIRE returns false.
	expireFinds int
	pushes      map[string]int // successful LPUSH calls per key
}

func newExpireRecorder() *expireRecorder {
	return &expireRecorder{MockRedisClient: pkgredis.NewMockRedisClient(), expires: map[string]time.Duration{}, deadlines: map[string]time.Duration{}, pushes: map[string]int{}}
}

func (r *expireRecorder) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	r.mu.Lock()
	r.recordDeadline("EXPIRE", ctx)
	expireErr := r.expireErr
	expired := r.expireFinds > 0
	if expired {
		r.expireFinds--
	}
	r.mu.Unlock()
	if expireErr != nil {
		return false, expireErr
	}
	if expired {
		_, _ = r.MockRedisClient.Del(ctx, key)
		return false, nil
	}
	ok, err := r.MockRedisClient.Expire(ctx, key, ttl)
	if ok {
		r.mu.Lock()
		r.expires[key] = ttl // only a TTL that was actually set
		r.mu.Unlock()
	}
	return ok, err
}

func (r *expireRecorder) LPush(ctx context.Context, key string, values ...interface{}) (int64, error) {
	r.mu.Lock()
	fail := key == r.failPushKey
	r.recordDeadline("LPUSH "+key, ctx)
	delay := r.pushDelay
	r.mu.Unlock()
	time.Sleep(delay)
	if fail {
		return 0, errRedis
	}
	if err := ctx.Err(); err != nil { // a real client fails a command on a canceled context
		return 0, err
	}
	n, err := r.MockRedisClient.LPush(ctx, key, values...)
	if err == nil {
		r.mu.Lock()
		r.pushes[key]++
		r.mu.Unlock()
	}
	return n, err
}

func (r *expireRecorder) pushCount(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pushes[key]
}

// recordDeadline notes the time left on ctx (-1 = no deadline). Caller holds r.mu.
func (r *expireRecorder) recordDeadline(cmd string, ctx context.Context) {
	left := time.Duration(-1)
	if d, ok := ctx.Deadline(); ok {
		left = time.Until(d)
	}
	r.deadlines[cmd] = left
}

func (r *expireRecorder) deadlineFor(cmd string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deadlines[cmd]
}

func (r *expireRecorder) expireFor(key string) (time.Duration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ttl, ok := r.expires[key]
	return ttl, ok
}

// pushRaw queues a FinalAuditEvent with exactly the given metadata (nil = no metadata key).
func pushRaw(t *testing.T, client *pkgredis.MockRedisClient, key string, metadata map[string]interface{}) (uuid.UUID, string) {
	t.Helper()
	event := FinalAuditEvent{AuditEvent: AuditEvent{ID: uuid.New(), Action: "test.action", ContextData: metadata}}
	data, err := json.Marshal(event)
	require.NoError(t, err)
	_, err = client.LPush(context.Background(), key, string(data))
	require.NoError(t, err)
	return event.ID, string(data)
}

func TestRedisQueueConsumer_InvalidService_MovedToDeadLetter(t *testing.T) {
	client := newExpireRecorder()
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	const missing, notString = "metadata.service is missing", "metadata.service is not a string"
	rule := func(err error) string { return "metadata.service: " + err.Error() }
	bad := []struct {
		metadata map[string]interface{}
		reason   string
	}{
		{nil, missing}, // no metadata at all
		{map[string]interface{}{"other": "x"}, missing},
		{map[string]interface{}{"service": 42.0}, notString},
		{map[string]interface{}{"service": nil}, notString}, // JSON null
		{map[string]interface{}{"service": ""}, rule(ErrServiceNameRequired)},
		{map[string]interface{}{"service": " \t "}, rule(ErrServiceNameRequired)},
		{map[string]interface{}{"service": strings.Repeat("é", 101)}, rule(ErrServiceNameTooLong)},
		{map[string]interface{}{"service": "email\nservice"}, rule(ErrServiceNameControlChars)},      // a control character (AC-18)
		{map[string]interface{}{"service": "email\u200bservice"}, rule(ErrServiceNameControlChars)},  // a format character (AC-18)
		{map[string]interface{}{"service": "audit-service"}, rule(ErrServiceNameReserved)},           // the reserved name (AC-18)
		{map[string]interface{}{"service": "\ufeffemail-service"}, rule(ErrServiceNameControlChars)}, // a BOM (Cf, AC-18)
		{map[string]interface{}{"service": "Audit-Service"}, rule(ErrServiceNameReserved)},
		{map[string]interface{}{"service": " audit-service"}, rule(ErrServiceNameReserved)}, // leading space (AC-15, AC-18)          // another case (AC-15, AC-18)
		{map[string]interface{}{"service": "audit-service "}, rule(ErrServiceNameReserved)}, // with a space (AC-15, AC-18)
	}
	var badIDs []uuid.UUID
	var badPayloads []string
	for _, tc := range bad {
		id, raw := pushRaw(t, client.MockRedisClient, "test:queue", tc.metadata)
		badIDs = append(badIDs, id)
		badPayloads = append(badPayloads, raw)
	}
	good := map[uuid.UUID]string{}
	for _, service := range []string{
		strings.Repeat("é", 100), // the limit counts characters
		" email-service ",        // valid, delivered as is, never trimmed
	} {
		id, _ := pushRaw(t, client.MockRedisClient, "test:queue", map[string]interface{}{"service": service})
		good[id] = service
	}

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool {
		return len(router.getEvents()) == len(good) && len(client.GetListData(DefaultFallbackDeadLetterKey)) == len(bad)
	}, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	routed := router.getEvents()
	require.Len(t, routed, len(good), "the valid events are still delivered")
	for _, ev := range routed {
		assert.Equal(t, good[ev.ID], ev.ContextData["service"], "delivered unchanged")
	}

	assert.ElementsMatch(t, badPayloads, client.GetListData(DefaultFallbackDeadLetterKey),
		"each invalid event is moved as it was queued")
	logs := logBuf.String()
	for i, id := range badIDs {
		// slog's text handler quotes a value with spaces as strconv.Quote does.
		want := `level=ERROR msg="redis queue consumer: invalid service, event moved to dead-letter list" event_id=` +
			id.String() + " reason=" + strconv.Quote(bad[i].reason)
		assert.Contains(t, logs, want, "event %d logs its id and why", i)
	}

	ttl, ok := client.expireFor(DefaultFallbackDeadLetterKey)
	require.True(t, ok, "the dead-letter list gets a TTL")
	assert.Equal(t, 7*24*time.Hour, ttl)
}

func TestRedisQueueConsumer_DeadLetterTTLDisabled_NoExpire(t *testing.T) {
	client := newExpireRecorder()
	router := &mockAuditLogger{}
	cfg := defaultTestConfig()
	cfg.DeadLetterTTL = -1
	consumer := NewRedisQueueConsumer(cfg, client, router, bufTestLogger(nil))

	pushRaw(t, client.MockRedisClient, "test:queue", nil)
	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool {
		return len(client.GetListData(DefaultFallbackDeadLetterKey)) == 1
	}, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	_, ok := client.expireFor(DefaultFallbackDeadLetterKey)
	assert.False(t, ok)
}

func TestRedisQueueConsumer_DeadLetterPushFails_LogsAndContinues(t *testing.T) {
	client := newExpireRecorder()
	client.failPushKey = DefaultFallbackDeadLetterKey
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	badID, _ := pushRaw(t, client.MockRedisClient, "test:queue", map[string]interface{}{"service": ""})
	goodID, _ := pushRaw(t, client.MockRedisClient, "test:queue", map[string]interface{}{"service": "auth-service"})

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool { return len(router.getEvents()) == 1 }, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	assert.Equal(t, goodID, router.getEvents()[0].ID)
	assert.Empty(t, client.GetListData(DefaultFallbackDeadLetterKey))
	logs := logBuf.String()
	assert.Regexp(t, `level=ERROR msg="redis queue consumer: invalid service, dead-letter push failed, event dropped" event_id=`+badID.String(), logs)
	assert.Contains(t, logs, "event_id="+badID.String())
	assert.Contains(t, logs, errRedis.Error())
}

func TestRedisQueueConsumer_DeadLetterConfigDefaults(t *testing.T) {
	cfg := DefaultRedisQueueConsumerConfig()
	assert.Equal(t, "audit:fallback:deadletter", cfg.DeadLetterKey)
	assert.Equal(t, 7*24*time.Hour, cfg.DeadLetterTTL)

	// A config without them (struct literal) gets the same defaults.
	c := NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: "q"}, pkgredis.NewMockRedisClient(), &mockAuditLogger{}, bufTestLogger(nil))
	assert.Equal(t, "audit:fallback:deadletter", c.deadLetterKey)
	assert.Equal(t, 7*24*time.Hour, c.deadLetterTTL)
}

func TestRedisQueueConsumer_DeadLetterKeySameAsQueue_Invalid(t *testing.T) {
	cfg := RedisQueueConsumerConfig{QueueKey: "q", DeadLetterKey: "q"}
	assert.EqualError(t, cfg.Validate(), "redis queue consumer: dead-letter key must differ from the queue key")
}

func TestRedisQueueConsumer_DeadLetterExpireFails_WarnsAndContinues(t *testing.T) {
	client := newExpireRecorder()
	client.expireErr = errors.New("READONLY")
	router := &mockAuditLogger{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(logBuf))

	badID, badRaw := pushRaw(t, client.MockRedisClient, "test:queue", nil)
	goodID, _ := pushRaw(t, client.MockRedisClient, "test:queue", map[string]interface{}{"service": "auth-service"})

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool { return len(router.getEvents()) == 1 }, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	assert.Equal(t, goodID, router.getEvents()[0].ID)
	assert.Equal(t, []string{badRaw}, client.GetListData(DefaultFallbackDeadLetterKey), "the event stays dead-lettered")
	logs := logBuf.String()
	assert.Regexp(t, `level=WARN msg="redis queue consumer: failed to set dead-letter TTL" error=READONLY`, logs)
	assert.Regexp(t, `level=ERROR msg="redis queue consumer: invalid service, event moved to dead-letter list" event_id=`+badID.String(), logs,
		"a failed TTL command doesn't undo the move")
	assert.NotContains(t, logs, "event dropped")
	assert.Equal(t, 1, client.pushCount(DefaultFallbackDeadLetterKey), "an EXPIRE error is not retried as a lost list")
}

func TestRedisQueueConsumer_QueueKeyIsDefaultDeadLetterKey_Invalid(t *testing.T) {
	cfg := RedisQueueConsumerConfig{QueueKey: DefaultFallbackDeadLetterKey}
	assert.EqualError(t, cfg.Validate(), "redis queue consumer: dead-letter key must differ from the queue key")
	assert.Panics(t, func() {
		NewRedisQueueConsumer(cfg, pkgredis.NewMockRedisClient(), &mockAuditLogger{}, bufTestLogger(nil))
	})
}

func TestRedisQueueConsumer_DeadLetterSurvivesCanceledContext(t *testing.T) {
	client := newExpireRecorder()
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, &mockAuditLogger{}, bufTestLogger(nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	consumer.deadLetter(ctx, "raw", uuid.New().String(), "metadata.service is missing")

	assert.Equal(t, []string{"raw"}, client.GetListData(DefaultFallbackDeadLetterKey),
		"an event already popped is still dead-lettered when the run context is canceled")
}

func TestRedisQueueConsumer_DeadLetterCommandsHaveOwnDeadline(t *testing.T) {
	client := newExpireRecorder()
	client.pushDelay = 1500 * time.Millisecond // a slow push must not eat EXPIRE's budget
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, &mockAuditLogger{}, bufTestLogger(nil))

	consumer.deadLetter(context.Background(), "raw", uuid.New().String(), "metadata.service is missing")

	for _, cmd := range []string{"LPUSH " + DefaultFallbackDeadLetterKey, "EXPIRE"} {
		left := client.deadlineFor(cmd)
		assert.Greater(t, left, deadLetterWriteTimeout-time.Second, "%s gets a fresh deadline", cmd)
		assert.LessOrEqual(t, left, deadLetterWriteTimeout, "%s is bounded", cmd)
	}
}

func TestRedisQueueConsumer_DrainOne_EventAtSizeLimit_Routed(t *testing.T) {
	event := FinalAuditEvent{AuditEvent: AuditEvent{ID: uuid.New(), Action: "a", ContextData: map[string]interface{}{"service": "auth-service", "blob": ""}}}
	data, err := json.Marshal(event)
	require.NoError(t, err)
	event.ContextData["blob"] = strings.Repeat("x", 1<<20+1<<10-len(data))
	data, err = json.Marshal(event)
	require.NoError(t, err)
	require.Len(t, data, 1<<20+1<<10)

	client := pkgredis.NewMockRedisClient()
	_, err = client.LPush(context.Background(), "test:queue", string(data))
	require.NoError(t, err)
	router := &mockAuditLogger{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, router, bufTestLogger(nil))

	require.NoError(t, consumer.drainOne(context.Background()))
	require.Len(t, router.getEvents(), 1, "an event of exactly the limit is read")
}

func TestNewRedisQueueConsumer_WarnsOnlyWhenDeadLetterTTLDisabled(t *testing.T) {
	const warning = `level=WARN msg="redis queue consumer: DeadLetterTTL disabled — PII may persist indefinitely in Redis"`

	disabled := &syncBuffer{}
	cfg := defaultTestConfig()
	cfg.DeadLetterTTL = -1
	NewRedisQueueConsumer(cfg, pkgredis.NewMockRedisClient(), &mockAuditLogger{}, bufTestLogger(disabled))
	assert.Contains(t, disabled.String(), warning, "a negative TTL warns that PII may persist")

	enabled := &syncBuffer{}
	NewRedisQueueConsumer(defaultTestConfig(), pkgredis.NewMockRedisClient(), &mockAuditLogger{}, bufTestLogger(enabled))
	assert.NotContains(t, enabled.String(), warning, "the default 7-day TTL doesn't warn")
}

func TestRedisQueueConsumer_DeadLetterListExpiresAfterPush_PushedAgain(t *testing.T) {
	client := newExpireRecorder()
	client.expireFinds = 1 // the list's old TTL runs out between LPUSH and EXPIRE
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, &mockAuditLogger{}, bufTestLogger(logBuf))
	id := uuid.New().String()

	consumer.deadLetter(context.Background(), "raw", id, "metadata.service is missing")

	assert.Equal(t, []string{"raw"}, client.GetListData(DefaultFallbackDeadLetterKey),
		"an event lost with the expired list is pushed again")
	assert.Equal(t, 2, client.pushCount(DefaultFallbackDeadLetterKey), "pushed once more, not more")
	ttl, ok := client.expireFor(DefaultFallbackDeadLetterKey)
	require.True(t, ok, "the second EXPIRE set the new list's TTL")
	assert.Equal(t, 7*24*time.Hour, ttl, "the new list gets its TTL")
	assert.Equal(t, 1, strings.Count(logBuf.String(), "event moved to dead-letter list"), "logged once, after the TTL is set")
}

func TestRedisQueueConsumer_DeadLetterListKeepsExpiring_LoggedAsDropped(t *testing.T) {
	client := newExpireRecorder()
	client.expireFinds = 100 // never stays
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, &mockAuditLogger{}, bufTestLogger(logBuf))
	id := uuid.New().String()

	consumer.deadLetter(context.Background(), "raw", id, "metadata.service is missing")

	assert.Equal(t, 2, client.pushCount(DefaultFallbackDeadLetterKey), "two attempts, then it stops")
	assert.Equal(t, 98, client.expireFinds, "one EXPIRE per attempt")
	_, ok := client.expireFor(DefaultFallbackDeadLetterKey)
	assert.False(t, ok, "no TTL was ever set")
	logs := logBuf.String()
	assert.NotContains(t, logs, "event moved to dead-letter list", "never claims a move that didn't hold")
	assert.Regexp(t, `level=ERROR msg="redis queue consumer: invalid service, dead-letter list expired before its TTL was set, event dropped" event_id=`+id+`.* attempts=2`, logs)
}

func TestRedisQueueConsumer_CustomDeadLetterKeyAndTTL_Used(t *testing.T) {
	client := newExpireRecorder()
	cfg := defaultTestConfig()
	cfg.DeadLetterKey = "custom:deadletter"
	cfg.DeadLetterTTL = time.Hour
	consumer := NewRedisQueueConsumer(cfg, client, &mockAuditLogger{}, bufTestLogger(nil))
	_, raw := pushRaw(t, client.MockRedisClient, "test:queue", nil)

	require.NoError(t, consumer.drainOne(context.Background()))

	assert.Equal(t, []string{raw}, client.GetListData("custom:deadletter"))
	assert.Empty(t, client.GetListData(DefaultFallbackDeadLetterKey), "the default key is not used")
	ttl, ok := client.expireFor("custom:deadletter")
	require.True(t, ok)
	assert.Equal(t, time.Hour, ttl)
}
