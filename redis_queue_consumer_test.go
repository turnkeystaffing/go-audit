package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// fakeStore is an EventStore: like the audit service's, it skips events it already has and can
// refuse events by their action.
type fakeStore struct {
	mu     sync.Mutex
	events []*AuditEvent
	calls  int
	err    error           // while set, Store fails and stores nothing
	refuse map[string]bool // actions of events that can never be stored
	most   int             // when set, a call with more events fails
	again  int             // how many events it was sent that it already had
	onCall func()          // runs at the start of each Store; set it before the consumer starts
}

func (s *fakeStore) Store(_ context.Context, events []*AuditEvent) (refused []int, err error) {
	if s.onCall != nil {
		s.onCall() // may wait, so not under the lock
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	if s.most > 0 && len(events) > s.most {
		return nil, context.DeadlineExceeded
	}
	for i, event := range events {
		if s.refuse[event.Action] {
			refused = append(refused, i)
			continue
		}
		if slices.ContainsFunc(s.events, func(e *AuditEvent) bool { return e.ID == event.ID }) {
			s.again++
			continue
		}
		s.events = append(s.events, event)
	}
	slices.Reverse(refused)                 // the interface promises no order
	return append(refused, refused...), nil // nor that each comes once
}

func (s *fakeStore) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *fakeStore) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *fakeStore) getEvents() []*AuditEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func (s *fakeStore) actions() []string {
	var actions []string
	for _, event := range s.getEvents() {
		actions = append(actions, event.Action)
	}
	return actions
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

// drainBatch reads and handles one batch, from the oldest entry on.
func drainBatch(t *testing.T, c *RedisQueueConsumer) {
	t.Helper()
	_, err := c.storeBatch(context.Background(), newQueueState())
	require.NoError(t, err)
}

// drainAll reads and handles the whole queue once, batch by batch.
func drainAll(t *testing.T, c *RedisQueueConsumer) {
	t.Helper()
	queue := newQueueState()
	for more := true; more; {
		var err error
		more, err = c.storeBatch(context.Background(), queue)
		require.NoError(t, err)
	}
}

func defaultTestConfig() RedisQueueConsumerConfig {
	return RedisQueueConsumerConfig{
		QueueKey:     "test:queue",
		PollInterval: 50 * time.Millisecond,
	}
}

func pushEvent(t *testing.T, client pkgredis.RedisClient, key string, event *AuditEvent) {
	t.Helper()
	finalEvent := FinalAuditEvent{
		AuditEvent: *event,
		EnrichedAt: time.Now(),
	}
	finalEvent.ID = uuid.New()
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
		NewRedisQueueConsumer(defaultTestConfig(), nil, &fakeStore{}, bufTestLogger(nil))
	})
}

func TestNewRedisQueueConsumer_NilStore_Panics(t *testing.T) {
	assert.PanicsWithValue(t, "NewRedisQueueConsumer: store cannot be nil", func() {
		NewRedisQueueConsumer(defaultTestConfig(), newListRedis(), nil, bufTestLogger(nil))
	})
}

func TestNewRedisQueueConsumer_NilLogger_Panics(t *testing.T) {
	assert.PanicsWithValue(t, "NewRedisQueueConsumer: log cannot be nil", func() {
		NewRedisQueueConsumer(defaultTestConfig(), newListRedis(), &fakeStore{}, nil)
	})
}

func TestRedisQueueConsumer_StartShutdown_HappyPath(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	err = consumer.Shutdown(ctx)
	require.NoError(t, err)
}

func TestRedisQueueConsumer_DoubleStart_ReturnsError(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)
	defer consumer.Shutdown(ctx) //nolint:errcheck

	err = consumer.Start(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "already running")
}

func TestRedisQueueConsumer_DoubleShutdown_Idempotent(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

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
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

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
		return len(store.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	events := store.getEvents()
	require.Len(t, events, 1)
	assert.Equal(t, "test.action", events[0].Action)
	assert.Equal(t, "test.resource", events[0].ResourceType)
}

func TestRedisQueueConsumer_DrainOne_MalformedJSON(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logBuf))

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

	// No events stored — malformed was skipped
	assert.Empty(t, store.getEvents())
	// Error was logged
	assert.Contains(t, logBuf.String(), "entry removed")
}

func TestRedisQueueConsumer_ContextCancellation(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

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

func TestRedisQueueConsumer_PanicRecovery(t *testing.T) {
	client := newListRedis()
	logBuf := &syncBuffer{}

	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, panicStore{}, bufTestLogger(logBuf))

	event := &AuditEvent{Action: "panic.trigger", ResourceType: "test"}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	err := consumer.Start(ctx)
	require.NoError(t, err)

	// Wait specifically for the panic log — not just any log content, since
	// Start() itself writes to the buffer.
	require.Eventually(t, func() bool {
		return strings.Contains(logBuf.String(), "goroutine panicked")
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	assert.Contains(t, logBuf.String(), "goroutine panicked")
	assert.Contains(t, logBuf.String(), "stack")
}

type panicStore struct{}

func (panicStore) Store(context.Context, []*AuditEvent) ([]int, error) {
	panic("intentional panic in store")
}

func TestRedisQueueConsumer_ConfigValidation(t *testing.T) {
	cfg := RedisQueueConsumerConfig{PollInterval: -1}
	err := cfg.Validate()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "must not be negative")
}

func TestRedisQueueConsumer_ConfigDefaults(t *testing.T) {
	cfg := DefaultRedisQueueConsumerConfig()
	assert.Equal(t, "audit:fallback:queue", cfg.QueueKey)
	assert.Equal(t, 2*time.Second, cfg.PollInterval)

	// Validate should pass on default config
	require.NoError(t, cfg.Validate())
}

func TestRedisQueueConsumer_MultipleEvents_FIFO(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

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
		return len(store.getEvents()) >= 3
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	events := store.getEvents()
	require.Len(t, events, 3)
	// oldest first: A first, then B, then C
	assert.Equal(t, "A", events[0].Action)
	assert.Equal(t, "B", events[1].Action)
	assert.Equal(t, "C", events[2].Action)
}

func TestRedisQueueConsumer_ShutdownWithoutStart(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

	// Shutdown without Start should be a no-op (idempotent)
	err := consumer.Shutdown(context.Background())
	assert.NoError(t, err)
}

func TestRedisQueueConsumer_InvalidConfig_Panics(t *testing.T) {
	assert.Panics(t, func() {
		NewRedisQueueConsumer(
			RedisQueueConsumerConfig{PollInterval: -1},
			newListRedis(),
			&fakeStore{},
			bufTestLogger(nil),
		)
	})
}

func TestRedisQueueConsumer_DrainOne_ValidJSONWrongStructure(t *testing.T) {
	// Valid JSON but wrong structure (array instead of object) — json.Unmarshal
	// into a struct returns an error, so this is treated as malformed and skipped.
	client := newListRedis()
	store := &fakeStore{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logBuf))

	// Push valid JSON that can't unmarshal into FinalAuditEvent
	_, err := client.LPush(context.Background(), "test:queue", `["not","an","object"]`)
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	require.Eventually(t, func() bool {
		return len(client.GetListData("test:queue")) == 0
	}, 2*time.Second, 10*time.Millisecond)

	consumer.Shutdown(ctx) //nolint:errcheck

	// Array-into-struct unmarshal error → logged and skipped, no event stored
	assert.Empty(t, store.getEvents(), "wrong-structure JSON should be skipped")
	assert.Contains(t, logBuf.String(), "entry removed")
}

func TestRedisQueueConsumer_GoroutineActuallyRuns(t *testing.T) {
	// Verify that after Start(), the goroutine is executing by observing
	// it drain an event within a bounded time.
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

	event := &AuditEvent{Action: "goroutine.proof", ResourceType: "test"}
	pushEvent(t, client, "test:queue", event)

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))

	// If goroutine wasn't running, this would timeout
	require.Eventually(t, func() bool {
		return len(store.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond, "goroutine must be running to drain event")

	consumer.Shutdown(ctx) //nolint:errcheck

	events := store.getEvents()
	require.Len(t, events, 1)
	assert.Equal(t, "goroutine.proof", events[0].Action)
}

func TestRedisQueueConsumer_ContextDeadlineExceeded(t *testing.T) {
	// Verify context.DeadlineExceeded is handled without spurious WARN log
	client := newListRedis()
	store := &fakeStore{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logBuf))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	require.NoError(t, consumer.Start(ctx))

	// Wait for deadline to expire and consumer to exit
	require.Eventually(t, func() bool {
		return consumer.Shutdown(context.Background()) == nil
	}, 2*time.Second, 10*time.Millisecond)

	// Should NOT contain backoff warning — deadline is handled cleanly
	assert.NotContains(t, logBuf.String(), "backing off")
}

func TestRedisQueueConsumer_StartShutdownStart_Cycle(t *testing.T) {
	// Verify consumer cannot be restarted after Shutdown — running flag
	// is cleared by Shutdown, but channels are closed. A new Start must
	// create fresh channels.
	client := newListRedis()
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

	ctx := context.Background()

	// First cycle
	require.NoError(t, consumer.Start(ctx))
	require.NoError(t, consumer.Shutdown(ctx))

	// Second cycle — Start should create new channels and work
	require.NoError(t, consumer.Start(ctx))

	// Push event to verify second cycle is functional
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "cycle2", ResourceType: "test"})

	require.Eventually(t, func() bool {
		return len(store.getEvents()) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	events := store.getEvents()
	require.Len(t, events, 1)
	assert.Equal(t, "cycle2", events[0].Action)
}

// pushRaw queues a FinalAuditEvent with exactly the given metadata (nil = no metadata key).
func pushRaw(t *testing.T, client pkgredis.RedisClient, key string, metadata map[string]interface{}) (uuid.UUID, string) {
	t.Helper()
	event := FinalAuditEvent{AuditEvent: AuditEvent{ID: uuid.New(), Action: "test.action", ContextData: metadata}}
	data, err := json.Marshal(event)
	require.NoError(t, err)
	_, err = client.LPush(context.Background(), key, string(data))
	require.NoError(t, err)
	return event.ID, string(data)
}

func TestRedisQueueConsumer_InvalidService_MovedToDeadLetter(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	logBuf := &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logBuf))

	const missing, notString = "metadata.service is missing", "metadata.service is not a string"
	rule := func(err error) string { return "metadata.service: " + err.Error() }
	type badEvent struct {
		metadata map[string]interface{}
		reason   string
	}
	bad := []badEvent{
		{nil, missing}, // no metadata at all
		{map[string]interface{}{"other": "x"}, missing},
		{map[string]interface{}{"service": 42.0}, notString},
		{map[string]interface{}{"service": nil}, notString}, // JSON null
	}
	// Every name the producers refuse is dead-lettered too, with the same rule (AC-15, AC-18).
	for _, tc := range rejectedServiceNames {
		bad = append(bad, badEvent{map[string]interface{}{"service": tc.service}, rule(tc.err)})
	}
	var badIDs []uuid.UUID
	var badPayloads []string
	for _, tc := range bad {
		id, raw := pushRaw(t, client, "test:queue", tc.metadata)
		badIDs = append(badIDs, id)
		badPayloads = append(badPayloads, raw)
	}
	good := map[uuid.UUID]string{}
	for _, service := range []string{
		strings.Repeat("a", 100), // the limit
		"my.service_1",
	} {
		id, _ := pushRaw(t, client, "test:queue", map[string]interface{}{"service": service})
		good[id] = service
	}

	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool {
		return len(store.getEvents()) == len(good) && len(client.GetListData(DefaultFallbackDeadLetterKey)) == len(bad)
	}, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	routed := store.getEvents()
	require.Len(t, routed, len(good), "the valid events are still delivered")
	for _, ev := range routed {
		assert.Equal(t, good[ev.ID], ev.ContextData["service"], "delivered unchanged")
	}

	assert.ElementsMatch(t, badPayloads, client.GetListData(DefaultFallbackDeadLetterKey),
		"each invalid event is moved as it was queued")
	logs := logBuf.String()
	for i, id := range badIDs {
		// slog's text handler quotes a value with spaces as strconv.Quote does.
		want := `level=ERROR msg="redis queue consumer: event moved to dead-letter list" event_id=` +
			id.String() + " reason=" + strconv.Quote(bad[i].reason)
		assert.Contains(t, logs, want, "event %d logs its id and why", i)
	}

	ttl, ok := client.ttlOf(DefaultFallbackDeadLetterKey)
	require.True(t, ok, "the dead-letter list gets a TTL")
	assert.Equal(t, 7*24*time.Hour, ttl)
}

func TestRedisQueueConsumer_DeadLetterTTLDisabled_NoExpire(t *testing.T) {
	client := newListRedis()
	store := &fakeStore{}
	cfg := defaultTestConfig()
	cfg.DeadLetterTTL = -1
	consumer := NewRedisQueueConsumer(cfg, client, store, bufTestLogger(nil))

	pushRaw(t, client, "test:queue", nil)
	ctx := context.Background()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool {
		return len(client.GetListData(DefaultFallbackDeadLetterKey)) == 1
	}, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	_, ok := client.ttlOf(DefaultFallbackDeadLetterKey)
	assert.False(t, ok)
}

func TestRedisQueueConsumer_DeadLetterConfigDefaults(t *testing.T) {
	cfg := DefaultRedisQueueConsumerConfig()
	assert.Equal(t, "audit:fallback:deadletter", cfg.DeadLetterKey)
	assert.Equal(t, 7*24*time.Hour, cfg.DeadLetterTTL)

	// A config without them (struct literal) gets the same defaults.
	c := NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: "q"}, newListRedis(), &fakeStore{}, bufTestLogger(nil))
	assert.Equal(t, "audit:fallback:deadletter", c.deadLetterKey)
	assert.Equal(t, 7*24*time.Hour, c.deadLetterTTL)
}

func TestRedisQueueConsumer_DeadLetterKeySameAsQueue_Invalid(t *testing.T) {
	cfg := RedisQueueConsumerConfig{QueueKey: "q", DeadLetterKey: "q"}
	assert.EqualError(t, cfg.Validate(), "redis queue consumer: dead-letter key must differ from the queue key")
}

func TestRedisQueueConsumer_QueueKeyIsDefaultDeadLetterKey_Invalid(t *testing.T) {
	cfg := RedisQueueConsumerConfig{QueueKey: DefaultFallbackDeadLetterKey}
	assert.EqualError(t, cfg.Validate(), "redis queue consumer: dead-letter key must differ from the queue key")
	assert.Panics(t, func() {
		NewRedisQueueConsumer(cfg, newListRedis(), &fakeStore{}, bufTestLogger(nil))
	})
}

func TestRedisQueueConsumer_DrainOne_EventAtSizeLimit_Stored(t *testing.T) {
	event := FinalAuditEvent{AuditEvent: AuditEvent{ID: uuid.New(), Action: "a", ContextData: map[string]interface{}{"service": "auth-service", "blob": ""}}}
	data, err := json.Marshal(event)
	require.NoError(t, err)
	event.ContextData["blob"] = strings.Repeat("x", 1<<20+1<<10-len(data))
	data, err = json.Marshal(event)
	require.NoError(t, err)
	require.Len(t, data, 1<<20+1<<10)

	client := newListRedis()
	_, err = client.LPush(context.Background(), "test:queue", string(data))
	require.NoError(t, err)
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))

	drainBatch(t, consumer)
	require.Len(t, store.getEvents(), 1, "an event of exactly the limit is read")
}

func TestNewRedisQueueConsumer_WarnsOnlyWhenDeadLetterTTLDisabled(t *testing.T) {
	const warning = `level=WARN msg="redis queue consumer: DeadLetterTTL disabled — PII may persist indefinitely in Redis"`

	disabled := &syncBuffer{}
	cfg := defaultTestConfig()
	cfg.DeadLetterTTL = -1
	NewRedisQueueConsumer(cfg, newListRedis(), &fakeStore{}, bufTestLogger(disabled))
	assert.Contains(t, disabled.String(), warning, "a negative TTL warns that PII may persist")

	enabled := &syncBuffer{}
	NewRedisQueueConsumer(defaultTestConfig(), newListRedis(), &fakeStore{}, bufTestLogger(enabled))
	assert.NotContains(t, enabled.String(), warning, "the default 7-day TTL doesn't warn")
}

func TestRedisQueueConsumer_CustomDeadLetterKeyAndTTL_Used(t *testing.T) {
	client := newListRedis()
	cfg := defaultTestConfig()
	cfg.DeadLetterKey = "custom:deadletter"
	cfg.DeadLetterTTL = time.Hour
	consumer := NewRedisQueueConsumer(cfg, client, &fakeStore{}, bufTestLogger(nil))
	_, raw := pushRaw(t, client, "test:queue", nil)

	drainBatch(t, consumer)

	assert.Equal(t, []string{raw}, client.GetListData("custom:deadletter"))
	assert.Empty(t, client.GetListData(DefaultFallbackDeadLetterKey), "the default key is not used")
	ttl, ok := client.ttlOf("custom:deadletter")
	require.True(t, ok)
	assert.Equal(t, time.Hour, ttl)
}

// --- An event leaves the queue only after it is stored (AIN-352) ---

// AC-1: while the store fails, the events stay in the queue and an error is logged; once it works
// they are stored and leave the queue, without a restart.
func TestRedisQueueConsumer_StoreFails_EventsStayUntilStored(t *testing.T) {
	for name, storeErr := range map[string]error{
		"database down":            errors.New("connection refused"),
		"database doesn't answer":  context.DeadlineExceeded, // the store's own time limit
		"store canceled its write": context.Canceled,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, store, logs := newListRedis(), &fakeStore{err: storeErr}, &syncBuffer{}
				for _, action := range []string{"A", "B", "C"} {
					pushEvent(t, client, "test:queue", &AuditEvent{Action: action})
				}
				consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs))
				require.NoError(t, consumer.Start(t.Context()))
				defer func() { require.NoError(t, consumer.Shutdown(context.Background())) }()

				time.Sleep(time.Minute)
				assert.Len(t, client.GetListData("test:queue"), 3, "nothing leaves the queue")
				assert.Regexp(t, `level=ERROR msg="redis queue consumer: batch failed, its events stay in the queue, backing off" error=".*`+storeErr.Error(), logs.String())
				assert.LessOrEqual(t, store.callCount(), 6, "1, 2, 4, 8, 16, then every 30 seconds")

				store.setErr(nil)
				time.Sleep(31 * time.Second)
				assert.Equal(t, []string{"A", "B", "C"}, store.actions(), "stored once, oldest first")
				assert.Empty(t, client.GetListData("test:queue"))
			})
		})
	}
}

// AC-2: the events are still in the queue while they are stored, so a crash there loses none, and a
// new consumer stores and removes them.
func TestRedisQueueConsumer_StoppedBetweenStoringAndRemoving_NothingLost(t *testing.T) {
	client, store := newListRedis(), &fakeStore{}
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "A"})
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "B"})
	client.failScript(removeScript, errRedis) // the consumer never gets to it

	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil)))
	require.Equal(t, []string{"A", "B"}, store.actions())
	require.Len(t, client.GetListData("test:queue"), 2, "stored, not yet removed")

	client.failScript(removeScript, nil)
	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil)))
	assert.Equal(t, []string{"A", "B"}, store.actions(), "stored once")
	assert.Empty(t, client.GetListData("test:queue"))
}

// AC-4: entries another instance removed, or a producer added, in the meantime don't make the
// consumer remove the wrong ones.
func TestRedisQueueConsumer_QueueChangesWhileStoring_OnlyStoredEventsRemoved(t *testing.T) {
	client, store := newListRedis(), &fakeStore{}
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "A"})
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "B"})
	oldest := client.GetListData("test:queue")[1]
	store.onCall = func() {
		client.mu.Lock()
		client.removeOldest("test:queue", oldest)
		client.push("test:queue", "added meanwhile")
		client.mu.Unlock()
	}

	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil)))

	assert.Equal(t, []string{"added meanwhile"}, client.GetListData("test:queue"))
}

// A batch is at most 100 events, and fewer when they are large, but never none.
func TestRedisQueueConsumer_BatchLimits(t *testing.T) {
	batchSizes := func(count, blob int) []int {
		client, store := newListRedis(), &fakeStore{}
		for range count {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a", ContextData: map[string]interface{}{"blob": strings.Repeat("x", blob)}})
		}
		consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil))
		var sizes []int
		for stored := 0; stored < count; stored = len(store.getEvents()) {
			drainBatch(t, consumer)
			sizes = append(sizes, len(store.getEvents())-stored)
		}
		return sizes
	}
	assert.Equal(t, []int{100, 100, 50}, batchSizes(250, 0))
	assert.Equal(t, []int{4, 1}, batchSizes(5, 900<<10), "4 MiB hold four events of 900 KiB")
}

// AC-3: an event the store refuses is moved to the dead-letter list like one without a valid
// service, and the others are stored.
func TestRedisQueueConsumer_RefusedEvent_MovedToDeadLetter(t *testing.T) {
	client, store, logs := newListRedis(), &fakeStore{refuse: map[string]bool{"bad": true}}, &syncBuffer{}
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "A"})
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "bad"})
	noServiceID, noService := pushRaw(t, client, "test:queue", nil)
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "B"})
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "bad"})
	queued := client.GetListData("test:queue")
	bad := []string{queued[0], queued[3]}
	var badEvents [2]AuditEvent
	for i := range bad {
		require.NoError(t, json.Unmarshal([]byte(bad[i]), &badEvents[i]))
	}

	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs)))

	assert.Equal(t, []string{"A", "B"}, store.actions())
	assert.Empty(t, client.GetListData("test:queue"))
	assert.ElementsMatch(t, []string{bad[0], bad[1], noService}, client.GetListData(DefaultFallbackDeadLetterKey), "moved whole")
	for id, reason := range map[string]string{
		badEvents[0].ID.String(): "refused by the store",
		badEvents[1].ID.String(): "refused by the store",
		noServiceID.String():     "metadata.service is missing",
	} {
		assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: event moved to dead-letter list" event_id=`+id+` reason="`+reason+`"`)
	}
}

// AC-5: an unreadable and an oversized entry are removed with an error, and the event behind them
// is stored. The size is written out, so raising the limit (1 MiB plus 1 KiB for the service
// stamp) fails here.
func TestRedisQueueConsumer_UnreadableEntries_RemovedAndLogged(t *testing.T) {
	client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
	_, err := client.LPush(context.Background(), "test:queue", "{broken", strings.Repeat("x", 1<<20+1<<10+1))
	require.NoError(t, err)
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "valid"})

	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs))
	drainAll(t, consumer)

	assert.Equal(t, []string{"valid"}, store.actions())
	assert.Empty(t, client.GetListData("test:queue"))
	assert.Empty(t, client.GetListData(DefaultFallbackDeadLetterKey))
	assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: unreadable entry removed" reason="not an event: invalid JSON at byte 2" raw_length=7`)
	assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: unreadable entry removed" reason="over the size limit of 1049600 bytes" raw_length=1049601`)
}

// A Redis that can't be read is retried with a growing wait, and an empty queue is read again
// after the poll interval, without an error.
func TestRedisQueueConsumer_WaitsBetweenReads(t *testing.T) {
	for name, tc := range map[string]struct {
		readErr error
		reads   int // in the first 10 seconds
		logged  bool
	}{
		"empty queue":  {nil, 6, false}, // every 2 seconds, from 0 on
		"Redis failed": {errRedis, 4, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, logs := newListRedis(), &syncBuffer{}
				client.failScript(readOldestScript, tc.readErr)
				consumer := NewRedisQueueConsumer(DefaultRedisQueueConsumerConfig(), client, &fakeStore{}, bufTestLogger(logs))
				require.NoError(t, consumer.Start(t.Context()))
				defer func() { require.NoError(t, consumer.Shutdown(context.Background())) }()

				time.Sleep(10*time.Second + time.Millisecond)
				assert.Equal(t, tc.reads, client.evalCount(readOldestScript))
				assert.Equal(t, tc.logged, strings.Contains(logs.String(), "level=ERROR"))
			})
		})
	}
}

// startConsumer starts a consumer that is stopped with the test.
func startConsumer(t *testing.T, client pkgredis.RedisClient, store EventStore, logs *syncBuffer) {
	t.Helper()
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs))
	require.NoError(t, consumer.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, consumer.Shutdown(context.Background())) })
}

// AC-6: stored events that can't be removed don't stop the ones behind them, also new ones, and
// leave the queue within 30 seconds once removing works, without a restart.
func TestRedisQueueConsumer_RemoveFails_EventsBehindStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		for range 250 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, logs)

		time.Sleep(time.Second)
		assert.Len(t, store.getEvents(), 250, "all stored at once, not one batch per retry")
		assert.Equal(t, 3, store.callCount(), "each batch is stored once before the retry")
		assert.Len(t, client.GetListData("test:queue"), 250)
		assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: stored events could not be removed from the queue" events=100 error="redis: connection refused"`)

		pushEvent(t, client, "test:queue", &AuditEvent{Action: "new"})
		time.Sleep(time.Second)
		assert.Len(t, store.getEvents(), 251, "a new event doesn't wait for the retry")

		before := client.evalCount(removeScript)
		time.Sleep(30 * time.Second)
		assert.Greater(t, client.evalCount(removeScript), before, "tried again within 30 seconds")
		assert.LessOrEqual(t, client.evalCount(removeScript), before+12, "but not all the time")
		assert.Equal(t, 4, store.callCount(), "events that are stored aren't sent to the store again")

		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
		assert.Len(t, store.getEvents(), 251, "each stored once")
		assert.NotContains(t, logs.String(), "unreadable entry", "there were none")
	})
}

// AC-3: when the move to the dead-letter list fails, the event stays in the queue, the events in
// its batch and behind it are stored and leave the queue, and it is moved once, when that works.
func TestRedisQueueConsumer_MoveFails_EventsBehindStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{refuse: map[string]bool{"bad": true}}, &syncBuffer{}
		noServiceID, noService := pushRaw(t, client, "test:queue", nil)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "bad"})
		bad := client.GetListData("test:queue")[0]
		for range 150 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(deadLetterScript, errRedis)
		startConsumer(t, client, store, logs)

		time.Sleep(2 * time.Minute)
		assert.Len(t, store.getEvents(), 150)
		assert.Equal(t, []string{bad, noService}, client.GetListData("test:queue"), "only these stay")
		assert.Empty(t, client.GetListData(DefaultFallbackDeadLetterKey))
		assert.Equal(t, 1, strings.Count(logs.String(), "event could not be moved to dead-letter list, or the answer was lost: trying again\" event_id="+noServiceID.String()), "a retry logs one line for all")
		assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: entries still can't leave the queue" entries=2 error="redis: connection refused"`)
		assert.NotContains(t, logs.String(), "stored events could not be removed", "those were removed")
		assert.Zero(t, client.evalCount(removeOversizedScript), "there was no such entry")
		assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: event could not be moved to dead-letter list, or the answer was lost: trying again" event_id=`+noServiceID.String()+` reason="metadata.service is missing" dead_letter_key=audit:fallback:deadletter error="redis: connection refused"`)

		client.failScript(deadLetterScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
		assert.ElementsMatch(t, []string{bad, noService}, client.GetListData(DefaultFallbackDeadLetterKey), "each once")
	})
}

// AC-5 and AC-6: an unreadable entry that can't be removed doesn't stop the events behind it, and
// is reported as removed only once it is.
func TestRedisQueueConsumer_RemoveFails_UnreadableEntryStays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		_, err := client.LPush(context.Background(), "test:queue", "{broken")
		require.NoError(t, err)
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, logs)

		time.Sleep(time.Second)
		assert.Zero(t, store.callCount(), "there is nothing to store")
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "valid"})
		time.Sleep(time.Second)
		assert.Equal(t, []string{"valid"}, store.actions())
		assert.NotContains(t, logs.String(), "unreadable entry removed")
		assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: unreadable entry could not be removed, it stays in the queue" reason="not an event: invalid JSON at byte 2" raw_length=7 error="redis: connection refused"`)

		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
		assert.Equal(t, 1, strings.Count(logs.String(), "unreadable entry removed"))
	})
}

// An error is logged only for entries that couldn't leave the queue: a retry that works logs none.
func TestRedisQueueConsumer_RetryWorks_NoErrorLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, logs := newListRedis(), &syncBuffer{}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, &fakeStore{}, logs)
		time.Sleep(time.Second)
		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		require.Empty(t, client.GetListData("test:queue"))
		assert.Equal(t, 1, strings.Count(logs.String(), "level=ERROR"), "the first failure")

		_, err := client.LPush(context.Background(), "test:queue", "{broken")
		require.NoError(t, err)
		client.failScript(removeScript, errRedis)
		time.Sleep(time.Second)
		assert.Equal(t, 1, strings.Count(logs.String(), "stored events could not be removed"), "an unreadable entry is not a stored event")
	})
}

// AC-6: when removing works again but some of the oldest entries still can't be moved, the others
// don't wait for one retry per batch.
func TestRedisQueueConsumer_RemoveWorksAgain_WholeQueueLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		pushRaw(t, client, "test:queue", nil)
		for range 1000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(deadLetterScript, errRedis)
		client.failScript(removeScript, errRedis)
		cfg := defaultTestConfig()
		cfg.PollInterval = time.Hour // the retry doesn't wait for it
		logs := &syncBuffer{}
		consumer := NewRedisQueueConsumer(cfg, client, store, bufTestLogger(logs))
		require.NoError(t, consumer.Start(context.Background()))
		defer func() { require.NoError(t, consumer.Shutdown(context.Background())) }()
		time.Sleep(5 * time.Second)
		require.Len(t, client.GetListData("test:queue"), 1001)

		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Len(t, client.GetListData("test:queue"), 1, "only the event that can't be moved")
		assert.Equal(t, 1, strings.Count(logs.String(), "event could not be moved"), "it isn't read again")
	})
}

// AC-6: with a store so slow that a pass over the queue takes a minute, every batch that can't be
// removed is still tried again within 30 seconds, and all events and a later one are stored.
func TestRedisQueueConsumer_RemoveFailsAndStoreSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{onCall: func() { time.Sleep(2 * time.Second) }}, &syncBuffer{}
		for range 3000 { // 30 batches: a minute
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, logs)

		time.Sleep(30 * time.Second)
		assert.Contains(t, logs.String(), "entries still can't leave the queue", "tried again before all are stored")
		time.Sleep(15 * time.Second)
		stored := len(store.getEvents())
		require.Greater(t, stored, 2000)
		require.Less(t, stored, 3000)
		client.failScript(removeScript, nil)
		time.Sleep(14 * time.Second) // one batch and one retry
		assert.LessOrEqual(t, len(client.GetListData("test:queue")), 3000-stored, "all that were stored have left")

		pushEvent(t, client, "test:queue", &AuditEvent{Action: "late"})
		time.Sleep(20 * time.Second)
		assert.Len(t, store.getEvents(), 3001)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-6: when Redis removes entries but its answer is lost, no event behind them is passed over,
// also while other entries stay in the queue and new events keep coming.
func TestRedisQueueConsumer_RemoveAnswerLost_NoEventPassedOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 100 {
			pushRaw(t, client, "test:queue", nil) // can't be moved
		}
		client.failScript(deadLetterScript, errRedis)
		client.loseAnswer(removeScript, errRedis)
		for range 100 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		client.loseAnswer(removeScript, nil)
		for range 60 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
			time.Sleep(500 * time.Millisecond)
		}
		assert.Len(t, store.getEvents(), 160)
		assert.Len(t, client.GetListData("test:queue"), 100, "only the ones that can't be moved")
	})
}

// The same when the entries behind the ones that were passed over can never be moved: the consumer
// starts again from the oldest all the same.
func TestRedisQueueConsumer_RemoveAnswerLost_StartsAgainFromTheOldest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for _, action := range []string{"first", "passed over"} {
			for range 100 {
				pushEvent(t, client, "test:queue", &AuditEvent{Action: action})
			}
		}
		for range 100 {
			pushRaw(t, client, "test:queue", nil) // can't be moved
		}
		client.failScript(deadLetterScript, errRedis)
		client.loseAnswer(removeScript, errRedis)
		cfg := defaultTestConfig()
		cfg.PollInterval = time.Hour // it doesn't wait for this either
		consumer := NewRedisQueueConsumer(cfg, client, store, bufTestLogger(nil))
		require.NoError(t, consumer.Start(context.Background()))
		defer func() { require.NoError(t, consumer.Shutdown(context.Background())) }()
		time.Sleep(time.Second)
		require.Len(t, store.getEvents(), 100)
		client.loseAnswer(removeScript, nil)

		time.Sleep(30 * time.Second)
		assert.Len(t, store.getEvents(), 200)
		assert.Len(t, client.GetListData("test:queue"), 100)
	})
}

// AC-3 and AC-6: however large the events that can't leave the queue are together, the ones behind
// them are stored.
func TestRedisQueueConsumer_ManyLargeEntriesStuck_EventsBehindStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 100 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a", ContextData: map[string]interface{}{"blob": strings.Repeat("x", 1<<20)}})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		assert.Len(t, store.getEvents(), 100)

		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-6: another instance removes some of the entries that can't be removed here. The events behind
// them are stored all the same, also those that moved up to the place of a removed one.
func TestRedisQueueConsumer_OthersRemoveStuckEntries_NoEventPassedOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 100 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		require.Len(t, store.getEvents(), 100)

		client.mu.Lock()
		client.lists["test:queue"] = client.lists["test:queue"][:40] // the 60 oldest are gone
		client.mu.Unlock()
		for range 60 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
		}
		time.Sleep(30 * time.Second)
		assert.Len(t, store.getEvents(), 160, "removing still fails")
		assert.Equal(t, 2, store.callCount(), "the ones that are stored aren't sent to the store again")
	})
}

// AC-6: stored events leave the queue also while the database is down and new events wait for it.
func TestRedisQueueConsumer_StoreFailsLater_StuckEntriesStillLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 150 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		require.Len(t, store.getEvents(), 150)

		store.setErr(errRedis)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "new"})
		time.Sleep(3 * time.Minute) // the longest backoff
		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Len(t, client.GetListData("test:queue"), 1, "only the new event")

		store.setErr(nil)
		time.Sleep(31 * time.Second)
		assert.Len(t, store.getEvents(), 151)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-6: the same for stored events behind new ones that wait for the database. They get there when an
// answer is lost: A had left, so B was passed over and C was stored.
func TestRedisQueueConsumer_StoreFails_StuckEntriesBehindNewOnesLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newListRedis()
		calls := 0
		store := &fakeStore{onCall: func() {
			if calls++; calls == 2 { // C
				client.loseAnswer(removeScript, nil)
				client.failScript(removeScript, errRedis)
			}
		}}
		for _, action := range []string{"A", "B", "C"} {
			for range 100 {
				pushEvent(t, client, "test:queue", &AuditEvent{Action: action})
			}
		}
		client.loseAnswer(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		require.Len(t, store.getEvents(), 200)
		require.NotContains(t, store.actions(), "B")

		store.setErr(errRedis)
		time.Sleep(25 * time.Second) // two more tries fail
		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Len(t, client.GetListData("test:queue"), 100, "C has left")
		time.Sleep(10 * time.Minute)
		assert.LessOrEqual(t, store.callCount(), 30, "the wait between two tries grows as ever")

		store.setErr(nil)
		time.Sleep(31 * time.Second)
		assert.Len(t, store.getEvents(), 300)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-6: with a Redis that can only send one event in time, the events behind the ones that can't be
// removed are stored too.
func TestRedisQueueConsumer_SlowReads_EventsBehindStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 5 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.reads = 1
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(10 * time.Minute)
		assert.Len(t, store.getEvents(), 5)
	})
}

// AC-6: when trying all the entries that can't be removed again takes longer than the retry interval, the
// events behind them are still reached.
func TestRedisQueueConsumer_LongRetry_ReachesNewEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 3000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.delay = 400 * time.Millisecond
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(10 * time.Minute)
		assert.Len(t, store.getEvents(), 3000)
	})
}

// The places in the queue: an entry that stays moves only the cursor that read it, and one that is gone
// moves up every place behind it.
func TestQueueState_Places(t *testing.T) {
	places := func(q *queueState) []int { return []int{q.next, q.retry, q.reach, q.end, q.found} }
	at := func(next, retry, reach, end, found int) *queueState {
		return &queueState{next: next, retry: retry, reach: reach, end: end, found: found}
	}
	q := at(5, 3, 9, 7, 3)
	q.goBehind(&q.retry, &queueEntry{})
	assert.Equal(t, []int{5, 4, 9, 7, 3}, places(q))
	q.goBehind(&q.retry, &queueEntry{gone: true})
	assert.Equal(t, []int{4, 4, 8, 6, 3}, places(q))
	q = at(2, 6, 9, 7, 5)
	q.goBehind(&q.next, &queueEntry{gone: true})
	assert.Equal(t, []int{2, 5, 8, 6, 4}, places(q))

	// After a pass the stuck entries reach as far as the last one it found, or farther when more have
	// got stuck behind its end.
	q = at(2, 7, 7, 7, 5)
	q.endPass()
	assert.Equal(t, 5, q.reach)
	q = at(2, 7, 9, 7, 5)
	q.endPass()
	assert.Equal(t, 9, q.reach)
}

// A pass ends without a read when all that was left of it has been stored and removed meanwhile, and
// what got stuck behind its end stays known.
func TestRedisQueueConsumer_RestOfThePassGone_StuckEntriesStayKnown(t *testing.T) {
	client, logs := newListRedis(), &syncBuffer{}
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(logs))
	q := newQueueState()
	q.passing, q.pass, q.next, q.reach, q.failed, q.failure = true, 1, 5, 5, 3, errRedis
	q.remember(&queueEntry{reason: "behind the end"})
	consumer.retryBatch(context.Background(), q)
	assert.Zero(t, client.evalCount(readOldestScript))
	assert.Contains(t, logs.String(), `entries still can't leave the queue" entries=3 error="redis: connection refused"`)
	assert.False(t, q.passing)
	assert.Len(t, q.stuck, 1)
	assert.Equal(t, 5, q.next)
	assert.Equal(t, 5, q.reach)
}

// The consumer forgets an entry that has left the queue, whoever removed it.
func TestRedisQueueConsumer_ForgetsEntriesThatLeft(t *testing.T) {
	client := newListRedis()
	for range 150 {
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
	}
	consumer, queue := NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(nil)), newQueueState()
	retryAll := func() {
		for again := true; again; again = queue.passing {
			consumer.retryBatch(context.Background(), queue)
		}
	}
	client.failScript(removeScript, errRedis)
	for range 2 {
		_, err := consumer.storeBatch(context.Background(), queue)
		require.NoError(t, err)
	}
	require.Len(t, queue.stuck, 150)

	client.lists["test:queue"] = client.lists["test:queue"][:50] // another instance
	retryAll()
	retryAll() // a pass can miss an entry, so one is forgotten after two
	assert.Len(t, queue.stuck, 50)

	client.lists["test:queue"] = nil // all the others too
	retryAll()
	assert.Empty(t, queue.stuck, "at once: an empty queue hides nothing")
	assert.Zero(t, queue.next)
	assert.Zero(t, queue.reach)
}

// New events don't wait until all the entries that can't be removed have had another try.
func TestRedisQueueConsumer_SlowRetries_NewEventsStoredInBetween(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 6000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		require.Len(t, store.getEvents(), 6000)
		client.mu.Lock()
		client.delay = 400 * time.Millisecond // 48 seconds for all
		client.mu.Unlock()
		time.Sleep(15 * time.Second)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "new"})
		time.Sleep(10 * time.Second)
		assert.Len(t, store.getEvents(), 6001)
	})
}

// After Redis was slow and removing failed, the queue is stored in large batches again.
func TestRedisQueueConsumer_RecoversFromSlowRedis(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{onCall: func() { time.Sleep(10 * time.Millisecond) }}
		client.delay, client.reads = 5*time.Millisecond, 1
		client.failScript(removeScript, errRedis)
		for range 5000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		startConsumer(t, client, store, nil)
		time.Sleep(5 * time.Minute)
		client.mu.Lock()
		client.reads = 0
		client.mu.Unlock()
		client.failScript(removeScript, nil)
		calls := store.callCount()
		time.Sleep(35 * time.Second)
		assert.Len(t, store.getEvents(), 5000)
		assert.Empty(t, client.GetListData("test:queue"))
		assert.Less(t, store.callCount()-calls, 100)
	})
}

// AC-1: a database error is logged and the database tried again, also when entries the consumer
// remembers are gone and new ones keep coming.
func TestRedisQueueConsumer_StoreFailsInABusyQueue_TriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		for range 100 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, logs)
		time.Sleep(time.Second)
		store.setErr(errRedis)
		client.mu.Lock()
		client.lists["test:queue"] = nil // another instance
		client.delay = 2 * time.Millisecond
		client.mu.Unlock()
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
		for range 30_000 {
			pushRaw(t, client, "test:queue", nil)
			time.Sleep(time.Millisecond)
		}
		assert.Contains(t, logs.String(), "its events stay in the queue")
		store.setErr(nil)
		time.Sleep(31 * time.Second)
		assert.Contains(t, store.actions(), "b")
	})
}

// AC-3, AC-5 and AC-6: a removal or a move that gets no answer doesn't keep an oversized entry in the
// queue, nor the other way round. Only the refused events wait for the removals of their batch.
func TestRedisQueueConsumer_OneCommandHangs_OversizedAndOthersIndependent(t *testing.T) {
	for script, stays := range map[string]int{removeOversizedScript: 1, deadLetterScript: 2, removeScript: 4} {
		t.Logf("%d stay", stays)
		synctest.Test(t, func(t *testing.T) {
			client := newListRedis()
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "valid"})
			pushRaw(t, client, "test:queue", nil)
			_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1))
			require.NoError(t, err)
			pushRaw(t, client, "test:queue", nil)
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "valid"})
			client.hang(script, true)
			startConsumer(t, client, &fakeStore{}, nil)
			time.Sleep(time.Minute)
			assert.Len(t, client.GetListData("test:queue"), stays)
		})
	}
}

// AC-6: a read that fails now and then doesn't keep the entries behind it waiting for their next try.
func TestRedisQueueConsumer_SomeReadsFail_StuckEntriesTriedInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		for range 5000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, logs)
		time.Sleep(time.Second)
		client.mu.Lock()
		client.nth = 10
		client.mu.Unlock()
		time.Sleep(5 * time.Minute)
		assert.GreaterOrEqual(t, strings.Count(logs.String(), "entries still can't leave the queue"), 10, "all of them, every 30 seconds")
		assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: entries that can't leave the queue could not be read" error="read queue: redis: connection refused"`)
	})
}

// While Redis can't be read at all, the wait between two tries grows, also with stuck entries.
func TestRedisQueueConsumer_AllReadsFail_BacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newListRedis()
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, &fakeStore{}, nil)
		time.Sleep(time.Second)
		client.failScript(readOldestScript, errRedis)
		before := client.evalCount(readOldestScript)
		time.Sleep(time.Minute)
		assert.LessOrEqual(t, client.evalCount(readOldestScript)-before, 16, "1, 2, 4, 8, 10 seconds for stuck entries, up to 30 for new ones")
		assert.Zero(t, client.evalCount(deadLetterScript), "nothing was refused, so nothing is sent")
	})
}

// A batch of refused events only sends no removal.
func TestRedisQueueConsumer_OnlyRefusedEvents_NoRemovalSent(t *testing.T) {
	client := newListRedis()
	pushRaw(t, client, "test:queue", nil)
	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(nil)))
	assert.Empty(t, client.GetListData("test:queue"))
	assert.Zero(t, client.evalCount(removeScript))
}

// AC-6: events that were passed over are stored, and the oldest stuck entries tried again, also when
// more entries get stuck as fast as others are tried.
func TestRedisQueueConsumer_EntriesKeepGettingStuck_PassedOverEventsStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		for _, action := range []string{"A", "B"} {
			for range 100 {
				pushEvent(t, client, "test:queue", &AuditEvent{Action: action})
			}
		}
		for range 200 {
			pushRaw(t, client, "test:queue", nil)
		}
		client.loseAnswer(removeScript, errRedis)
		client.hang(deadLetterScript, true)
		startConsumer(t, client, store, logs)
		time.Sleep(time.Second)
		client.loseAnswer(removeScript, nil)
		require.NotContains(t, store.actions(), "B")
		for range 60 { // as many as are stored in a turn
			for range 100 {
				pushRaw(t, client, "test:queue", nil)
			}
			time.Sleep(5 * time.Second)
		}
		assert.Len(t, store.getEvents(), 200)
		assert.GreaterOrEqual(t, strings.Count(logs.String(), "entries still can't leave the queue"), 2)
	})
}

// AC-6: when the answer to a removal is lost in the middle of a try, the entries behind it are still
// known, so they leave also while the database is down.
func TestRedisQueueConsumer_RetryAnswerLost_StuckEntriesStillKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 101 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		store.setErr(errRedis)
		client.failScript(removeScript, nil)
		client.loseAnswer(removeScript, errRedis)
		time.Sleep(10 * time.Second)
		require.Len(t, client.GetListData("test:queue"), 1)
		client.loseAnswer(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
		assert.Equal(t, 2, store.callCount(), "none was sent to the store again")
	})
}

// An event that is stored but can't be removed isn't sent to the store again, also when the events
// before it were passed over and are stored later.
func TestRedisQueueConsumer_PassedOverEventsStored_OthersNotSentAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		calls := 0
		store.onCall = func() {
			if calls++; calls == 2 {
				client.loseAnswer(removeScript, nil)
				client.failScript(removeScript, errRedis)
			}
		}
		for range 300 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.loseAnswer(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Minute)
		assert.Len(t, store.getEvents(), 300)
		assert.Zero(t, store.again)
	})
}

// The wait after a store error grows also while there are entries that can't be removed.
func TestRedisQueueConsumer_StoreFailsWithStuckEntries_BacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		store.setErr(errRedis)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
		time.Sleep(5 * time.Minute)
		assert.LessOrEqual(t, store.callCount(), 1+5+10, "after 1, 2, 4, 8, 16, then every 30 seconds")
	})
}

// New events get half of the time when it takes long to try all the stuck entries again.
func TestRedisQueueConsumer_ManyStuckEntries_BurstStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 5500 {
			pushRaw(t, client, "test:queue", nil)
		}
		client.delay = 2 * time.Millisecond // 11 seconds for all
		client.failScript(deadLetterScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Minute)
		for range 4000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		time.Sleep(30 * time.Second)
		assert.Len(t, store.getEvents(), 4000)
	})
}

// A batch that takes too long to remove is tried in smaller ones.
func TestRedisQueueConsumer_RemovalTooSlow_SmallerBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 200 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a", ContextData: map[string]interface{}{"blob": strings.Repeat("x", 40<<10)}})
		}
		client.sends = 1 << 20
		startConsumer(t, client, store, nil)
		time.Sleep(5 * time.Minute)
		assert.Len(t, store.getEvents(), 200)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-6: however many refused events can't be moved, each is tried again at least every 30 seconds.
func TestRedisQueueConsumer_ManyRefusedEventsStuck_TriedInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, logs := newListRedis(), &syncBuffer{}
		for range 10_000 {
			pushRaw(t, client, "test:queue", nil)
		}
		client.delay = 10 * time.Millisecond
		client.failScript(deadLetterScript, errRedis)
		startConsumer(t, client, &fakeStore{}, logs)
		time.Sleep(30 * time.Second)
		for range 10 {
			before := strings.Count(logs.String(), "entries still can't leave the queue\" entries=10000")
			time.Sleep(20 * time.Second) // so the gap between two tries is under 30, wherever they fall
			assert.Greater(t, strings.Count(logs.String(), "entries still can't leave the queue\" entries=10000"), before)
		}
	})
}

// The same for refused events that take too long to move together, also small ones on a very slow
// connection.
func TestRedisQueueConsumer_MoveTooSlow_SmallerBatches(t *testing.T) {
	for _, tc := range []struct{ events, size, sends int }{{60, 40 << 10, 1 << 20}, {2, 100 << 10, 150 << 10}} {
		synctest.Test(t, func(t *testing.T) {
			client, store := newListRedis(), &fakeStore{refuse: map[string]bool{"bad": true}}
			for range tc.events {
				pushEvent(t, client, "test:queue", &AuditEvent{Action: "bad", ContextData: map[string]interface{}{"blob": strings.Repeat("x", tc.size)}})
			}
			client.sends = tc.sends
			startConsumer(t, client, store, nil)
			time.Sleep(5 * time.Minute)
			assert.Empty(t, client.GetListData("test:queue"))
			assert.Len(t, client.GetListData(DefaultFallbackDeadLetterKey), tc.events)
		})
	}
}

// Large events that only leave one by one do so also while smaller ones keep coming and leave together.
func TestRedisQueueConsumer_RemovalTooSlow_SteadyTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newListRedis()
		push := func(n, size int) {
			for range n {
				pushEvent(t, client, "test:queue", &AuditEvent{Action: "a", ContextData: map[string]interface{}{"blob": strings.Repeat("x", size<<10)}})
			}
		}
		push(2, 400)
		client.sends = 700 << 10
		startConsumer(t, client, &fakeStore{}, nil)
		for range 120 {
			push(60, 13)
			time.Sleep(5 * time.Second)
		}
		for _, entry := range client.GetListData("test:queue") {
			assert.Less(t, len(entry), 100<<10)
		}
	})
}

// What another consumer has taken off the queue is forgotten once the queue is empty, also when a new
// event came before the next try.
func TestRedisQueueConsumer_OthersEmptyTheQueue_Forgotten(t *testing.T) {
	client := newListRedis()
	consumer, q := NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(nil)), newQueueState()
	store := func() {
		_, err := consumer.storeBatch(context.Background(), q)
		require.NoError(t, err)
	}
	for range 50 {
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
	}
	client.failScript(removeScript, errRedis)
	store()
	require.Len(t, q.stuck, 50)
	client.lists["test:queue"] = nil
	client.failScript(removeScript, nil)
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
	for again := true; again; again = q.passing {
		consumer.retryBatch(context.Background(), q)
	}
	store()
	store() // finds nothing more
	assert.Empty(t, q.stuck)
}

// A batch that took too long to remove doesn't grow again before it was removed: the events that can
// leave one by one do, whatever the sizes of the others.
func TestRedisQueueConsumer_RemovalTooSlow_UnevenSizes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newListRedis()
		for _, size := range []int{400, 400, 900, 900} {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a", ContextData: map[string]interface{}{"blob": strings.Repeat("x", size<<10)}})
		}
		client.sends = 700 << 10
		startConsumer(t, client, &fakeStore{}, nil)
		time.Sleep(5 * time.Minute)
		assert.Len(t, client.GetListData("test:queue"), 2, "only the ones that can't be sent")
	})
}

// AC-6: after a few lost answers, entries that get stuck later are tried again as soon as ever.
func TestRedisQueueConsumer_StuckAfterLostAnswers_TriedInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		calls := 0
		store.onCall = func() {
			if calls++; calls == 4 {
				client.loseAnswer(removeScript, nil)
			}
		}
		for range 1000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.delay = time.Millisecond
		client.loseAnswer(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(10 * time.Minute)
		require.Len(t, store.getEvents(), 1000)
		require.Empty(t, client.GetListData("test:queue"))

		client.failScript(removeScript, errRedis)
		for range 50 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
		}
		time.Sleep(time.Second)
		client.failScript(removeScript, nil)
		time.Sleep(11 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-5: two oversized entries that differ only in length are two entries: each has its log line.
func TestRedisQueueConsumer_RemoveFails_EachOversizedEntryLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, logs := newListRedis(), &syncBuffer{}
		for i := range 2 {
			_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1+i))
			require.NoError(t, err)
		}
		client.failScript(removeOversizedScript, errRedis)
		startConsumer(t, client, &fakeStore{}, logs)
		time.Sleep(5 * time.Second)
		assert.Equal(t, 2, strings.Count(logs.String(), "unreadable entry could not be removed"))
	})
}

// idStore is an EventStore for very many events.
type idStore struct{ ids map[uuid.UUID]bool }

func (s idStore) Store(_ context.Context, events []*AuditEvent) ([]int, error) {
	time.Sleep(20 * time.Millisecond)
	for _, event := range events {
		s.ids[event.ID] = true
	}
	return nil, nil
}

// AC-6: events behind more than 100,000 that can't be removed are stored too.
func TestRedisQueueConsumer_VeryManyStuckEntries_NewEventStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), idStore{map[uuid.UUID]bool{}}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		template := client.lists["test:queue"][0]
		var event FinalAuditEvent
		require.NoError(t, json.Unmarshal([]byte(template), &event))
		entries := make([]string, 100_500)
		for i := range entries {
			entries[i] = strings.Replace(template, event.ID.String(), uuid.New().String(), 1)
		}
		client.lists["test:queue"] = entries
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Minute)
		require.Len(t, store.ids, 100_500)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "new"})
		time.Sleep(30 * time.Second)
		assert.Len(t, store.ids, 100_501)
	})
}

// AC-5: when the Redis client sends the removal of an oversized entry again after a lost answer, the
// next oversized entry isn't removed in its place, unread and without an error.
func TestRedisQueueConsumer_OversizedRemovalSentTwice_EachLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, logs := newListRedis(), &syncBuffer{}
		for i := range 2 {
			_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1+i))
			require.NoError(t, err)
		}
		client.twice[removeOversizedScript] = true
		startConsumer(t, client, &fakeStore{}, logs)
		time.Sleep(time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
		for i := range 2 {
			assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: unreadable entry had already left the queue" reason="over the size limit of 1049600 bytes" raw_length=`+strconv.Itoa(maxQueuedEventSize+1+i))
		}
	})
}

// However many events have to be moved, a Redis that doesn't answer holds a batch up for 5 seconds.
func TestRedisQueueConsumer_MovesHang_BatchEndsInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newListRedis()
		for range 100 {
			pushRaw(t, client, "test:queue", nil)
		}
		client.hang(deadLetterScript, true)
		start := time.Now()
		drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(nil)))
		assert.Equal(t, 5*time.Second, time.Since(start))
	})
}

// AC-6: a Redis that doesn't answer is tried at least every 30 seconds, and everything leaves the
// queue once it answers.
func TestRedisQueueConsumer_RedisHangs_TriedEvery30Seconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 250 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1))
		require.NoError(t, err)
		client.hang("", true)
		time.Sleep(5 * time.Minute)
		client.hang("", false)
		assert.LessOrEqual(t, client.longestGap(), 30*time.Second)
		client.failScript(removeScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
		assert.Len(t, store.getEvents(), 250)
		assert.Equal(t, 3, store.callCount(), "each stored once")
	})
}

// AC-3 and AC-6: a command that fails doesn't stop the others of its batch.
func TestRedisQueueConsumer_OneCommandFails_OthersRun(t *testing.T) {
	for script, want := range map[string]struct{ stay, moved int }{
		removeScript:     {1, 2},
		deadLetterScript: {2, 0},
	} {
		client := newListRedis()
		store := &fakeStore{refuse: map[string]bool{"bad": true}}
		for _, action := range []string{"bad", "valid", "bad"} {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: action})
		}
		_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1))
		require.NoError(t, err)
		client.failScript(script, errRedis)
		drainAll(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(nil)))

		assert.Len(t, client.GetListData("test:queue"), want.stay)
		assert.Len(t, client.GetListData(DefaultFallbackDeadLetterKey), want.moved)
		assert.Equal(t, []string{"valid"}, store.actions())
	}
}

// AC-5: of several oversized entries in a row, each is logged when it is removed.
func TestRedisQueueConsumer_OversizedEntriesInARow_EachLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "first"})
		for i := range 3 {
			_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1+i))
			require.NoError(t, err)
		}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "last"})
		startConsumer(t, client, store, logs)
		time.Sleep(time.Second)

		assert.Equal(t, []string{"first", "last"}, store.actions())
		assert.Empty(t, client.GetListData("test:queue"))
		for i := range 3 {
			assert.Equal(t, 1, strings.Count(logs.String(), "raw_length="+strconv.Itoa(maxQueuedEventSize+1+i)))
		}
	})
}

// AC-5: an empty entry is an unreadable one like any other, also when a whole batch of them comes
// before a valid event.
func TestRedisQueueConsumer_EmptyEntries_Removed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		for range 100 {
			_, err := client.LPush(context.Background(), "test:queue", "")
			require.NoError(t, err)
		}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "valid"})
		client.delay = time.Millisecond // a loop without a wait ends the test instead of hanging it
		startConsumer(t, client, store, logs)
		time.Sleep(time.Second)
		assert.Equal(t, []string{"valid"}, store.actions())
		assert.Empty(t, client.GetListData("test:queue"))
		assert.Equal(t, 100, strings.Count(logs.String(), "unreadable entry removed\" reason=\"not an event: invalid JSON at byte 0\" raw_length=0"))
	})
}

// AC-5: an oversized entry that can't be removed stays, and the event behind it is stored.
func TestRedisQueueConsumer_RemoveFails_OversizedEntryStays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store, logs := newListRedis(), &fakeStore{}, &syncBuffer{}
		_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1))
		require.NoError(t, err)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "valid"})
		client.delay = time.Millisecond
		client.failScript(removeOversizedScript, errRedis)
		startConsumer(t, client, store, logs)
		time.Sleep(time.Second)
		assert.Equal(t, []string{"valid"}, store.actions())
		assert.Len(t, client.GetListData("test:queue"), 1)
		assert.Equal(t, 1, strings.Count(logs.String(), "unreadable entry could not be removed"))

		client.failScript(removeOversizedScript, nil)
		time.Sleep(30 * time.Second)
		assert.Empty(t, client.GetListData("test:queue"))
	})
}

// AC-5: only the oversized entry that was read is removed, so none disappears without an error when
// the answer is lost. The next one is in reach, because the event before them has left.
func TestRedisQueueConsumer_OversizedAnswerLost_NextOneStays(t *testing.T) {
	client := newListRedis()
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "first"})
	for range 2 {
		_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1))
		require.NoError(t, err)
	}
	client.loseAnswer(removeOversizedScript, errRedis)
	consumer := NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(nil))
	drainBatch(t, consumer) // the event before them
	drainBatch(t, consumer)
	assert.Len(t, client.GetListData("test:queue"), 1)
}

// AC-5: the error is logged also when an unreadable entry has already left: another consumer removed
// it, or the Redis client sent the command again after the answer was lost.
func TestRedisQueueConsumer_UnreadableEntryAlreadyRemoved(t *testing.T) {
	client, logs := newListRedis(), &syncBuffer{}
	_, err := client.LPush(context.Background(), "test:queue", "{gone", "{broken!")
	require.NoError(t, err)
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
	store := &fakeStore{onCall: func() {
		client.mu.Lock()
		client.removeOldest("test:queue", "{gone")
		client.mu.Unlock()
	}}
	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs)))
	assert.Empty(t, client.GetListData("test:queue"))
	assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: unreadable entry had already left the queue" reason="not an event: invalid JSON at byte 2" raw_length=5`)
	assert.Contains(t, logs.String(), `level=ERROR msg="redis queue consumer: unreadable entry removed" reason="not an event: invalid JSON at byte 2" raw_length=8`)
}

// A batch the store can't write in time is tried again with fewer events.
func TestRedisQueueConsumer_StoreTooSlowForAFullBatch_SmallerBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{most: 30}
		for range 100 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		startConsumer(t, client, store, nil)
		time.Sleep(time.Minute)
		assert.Len(t, store.getEvents(), 100)
	})
}

// After an error a batch is half as large, but never empty. It grows back slowly, so a store that is
// too slow for full batches doesn't fail every second time, and up to the maximum.
func TestRedisQueueConsumer_BatchSizeAfterErrors(t *testing.T) {
	assert.Equal(t, []int{50, 1, 1}, []int{fewer(100), fewer(2), fewer(1)})
	assert.Equal(t, []int{2, 3, 51, 100, 100}, []int{more(1), more(2), more(40), more(90), more(100)})
}

// The smallest batch is one event, also behind events that are stored but can't be removed.
func TestRedisQueueConsumer_StoreTakesOneEvent_StillStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 300 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(removeScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(time.Second)
		require.Len(t, store.getEvents(), 300)

		store.mu.Lock()
		store.most = 1
		store.mu.Unlock()
		for range 100 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
		}
		time.Sleep(10 * time.Minute)
		assert.Len(t, store.getEvents(), 400)
	})
}

// After an outage a full queue is stored in large batches again, within 60 seconds.
func TestRedisQueueConsumer_FullQueueAfterAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{err: errRedis}
		for range 3000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		startConsumer(t, client, store, nil)
		time.Sleep(10 * time.Minute)
		calls := store.callCount()
		store.setErr(nil)
		time.Sleep(31 * time.Second)
		assert.Len(t, store.getEvents(), 3000)
		assert.Less(t, store.callCount()-calls, 60, "30 full batches and the small ones before them")
	})
}

// Only an empty queue is waited for: after a quiet time, a burst is stored batch after batch.
func TestRedisQueueConsumer_BurstAfterAnEmptyQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		consumer := NewRedisQueueConsumer(DefaultRedisQueueConsumerConfig(), client, store, bufTestLogger(nil))
		require.NoError(t, consumer.Start(context.Background()))
		defer func() { require.NoError(t, consumer.Shutdown(context.Background())) }()
		time.Sleep(time.Second)
		for range 1000 {
			pushEvent(t, client, DefaultFallbackQueueKey, &AuditEvent{Action: "a"})
		}
		time.Sleep(2 * time.Second) // one poll interval
		assert.Len(t, store.getEvents(), 1000)
	})
}

// After Redis was down, a full queue is read in large batches again.
func TestRedisQueueConsumer_FullQueueAfterARedisOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{}
		for range 3000 {
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		}
		client.failScript(readOldestScript, errRedis)
		startConsumer(t, client, store, nil)
		time.Sleep(10 * time.Minute)
		client.failScript(readOldestScript, nil)
		time.Sleep(31 * time.Second)
		assert.Len(t, store.getEvents(), 3000)
		assert.Less(t, store.callCount(), 60)
	})
}

// The wait before an empty queue is read again is the configured one, also when it is long.
func TestRedisQueueConsumer_LongPollInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, cfg := newListRedis(), defaultTestConfig()
		cfg.PollInterval = time.Minute
		consumer := NewRedisQueueConsumer(cfg, client, &fakeStore{}, bufTestLogger(nil))
		require.NoError(t, consumer.Start(context.Background()))
		defer func() { require.NoError(t, consumer.Shutdown(context.Background())) }()
		time.Sleep(59 * time.Second)
		assert.Equal(t, 1, client.evalCount(readOldestScript))
	})
}

// After an outage has ended, the next failure waits one second again.
func TestRedisQueueConsumer_BackoffResets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, store := newListRedis(), &fakeStore{err: errRedis}
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
		startConsumer(t, client, store, nil)
		time.Sleep(2 * time.Minute)
		store.setErr(nil)
		time.Sleep(time.Minute)
		require.Len(t, store.getEvents(), 1)

		store.setErr(errRedis)
		pushEvent(t, client, "test:queue", &AuditEvent{Action: "b"})
		time.Sleep(500 * time.Millisecond)
		store.setErr(nil)
		time.Sleep(time.Second)
		assert.Len(t, store.getEvents(), 2)
	})
}

// Stopping cuts every wait short: for new events, after an error and before a retry.
func TestRedisQueueConsumer_StopInterruptsEveryWait(t *testing.T) {
	for name, prepare := range map[string]func(*listRedis, *fakeStore){
		"new events": func(*listRedis, *fakeStore) {},
		"backoff":    func(_ *listRedis, s *fakeStore) { s.err = errRedis },
		"retry":      func(c *listRedis, _ *fakeStore) { c.failScript(removeScript, errRedis) },
	} {
		for _, byContext := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					client, store := newListRedis(), &fakeStore{}
					prepare(client, store)
					pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
					cfg := defaultTestConfig()
					cfg.PollInterval = time.Hour
					consumer := NewRedisQueueConsumer(cfg, client, store, bufTestLogger(nil))
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					require.NoError(t, consumer.Start(ctx))
					time.Sleep(5500 * time.Millisecond) // in the middle of a wait
					start := time.Now()
					if byContext {
						cancel()
						<-consumer.doneCh
					} else {
						require.NoError(t, consumer.Shutdown(context.Background()))
					}
					assert.Zero(t, time.Since(start))
				})
			})
		}
	}
}

// No Redis command can hold the consumer up for more than 5 seconds.
func TestRedisQueueConsumer_CommandsHaveADeadline(t *testing.T) {
	client := newListRedis()
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "a"})
	pushRaw(t, client, "test:queue", nil)
	_, err := client.LPush(context.Background(), "test:queue", strings.Repeat("x", maxQueuedEventSize+1))
	require.NoError(t, err)
	drainAll(t, NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(nil)))
	require.Empty(t, client.GetListData("test:queue"))
	for _, script := range []string{readOldestScript, removeScript, removeOversizedScript, deadLetterScript} {
		assert.Positive(t, client.limit[script])
		assert.LessOrEqual(t, client.limit[script], 5*time.Second)
	}
}

// A refused event another consumer has moved meanwhile isn't reported as moved again, but as refused.
func TestRedisQueueConsumer_RefusedEventAlreadyMoved(t *testing.T) {
	client, logs := newListRedis(), &syncBuffer{}
	store := &fakeStore{refuse: map[string]bool{"bad": true}, onCall: func() {
		client.mu.Lock()
		client.lists["test:queue"] = nil
		client.mu.Unlock()
	}}
	pushEvent(t, client, "test:queue", &AuditEvent{Action: "bad"})
	drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs)))
	assert.Empty(t, client.GetListData(DefaultFallbackDeadLetterKey))
	assert.NotContains(t, logs.String(), "event moved")
	assert.Regexp(t, `level=ERROR msg="redis queue consumer: refused event had already left the queue" event_id=\S+ reason="refused by the store"`, logs.String())
}

// The log says why an entry isn't an event, never what is in it: that may be personal data.
func TestRedisQueueConsumer_UnreadableEntry_ContentNotLogged(t *testing.T) {
	for entry, reason := range map[string]string{
		`{"created_at":"jane.doe@example.com"}`: "not an event: a field has an invalid value",
		`{"id":"jane.doe@example.com"}`:         "not an event: a field has an invalid value",
		`{"action":["jane.doe@example.com"]}`:   "not an event: wrong type at byte",
		`jane.doe@example.com`:                  "not an event: invalid JSON at byte 1",
	} {
		client, logs := newListRedis(), &syncBuffer{}
		_, err := client.LPush(context.Background(), "test:queue", entry)
		require.NoError(t, err)
		drainBatch(t, NewRedisQueueConsumer(defaultTestConfig(), client, &fakeStore{}, bufTestLogger(logs)))
		assert.Contains(t, logs.String(), reason)
		assert.NotContains(t, logs.String(), "jane")
		assert.Empty(t, client.GetListData("test:queue"))
	}
}

// Events that are stored while the consumer is stopped still leave the queue, and stopping isn't
// logged as an error.
func TestRedisQueueConsumer_ContextEndsWhileStoring(t *testing.T) {
	for name, storeErr := range map[string]error{"stored": nil, "not stored": context.Canceled} {
		t.Run(name, func(t *testing.T) {
			client, logs := newListRedis(), &syncBuffer{}
			ctx, cancel := context.WithCancel(context.Background())
			store := &fakeStore{err: storeErr, onCall: cancel, refuse: map[string]bool{"bad": true}}
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "A"})
			pushEvent(t, client, "test:queue", &AuditEvent{Action: "bad"})
			consumer := NewRedisQueueConsumer(defaultTestConfig(), client, store, bufTestLogger(logs))
			require.NoError(t, consumer.Start(ctx))
			<-consumer.doneCh

			if storeErr != nil {
				assert.Len(t, client.GetListData("test:queue"), 2)
				assert.NotContains(t, logs.String(), "level=ERROR")
				return
			}
			assert.Empty(t, client.GetListData("test:queue"))
			assert.Len(t, client.GetListData(DefaultFallbackDeadLetterKey), 1)
		})
	}
}
