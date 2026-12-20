package audit

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// prefixOnlyRedis is a RedisClient without an unprefixed view (go-redis Unprefixable), like
// a service's own wrapper or fake.
type prefixOnlyRedis struct{ pkgredis.RedisClient }

// stdoutLogger logs to stdout, as the repo's tests do (no log files).
func stdoutLogger() *slog.Logger { return slog.New(slog.NewTextHandler(os.Stdout, nil)) }

// AIN-347 AC-21 (fail fast, decided 2026-12-21): a client without an unprefixed view would
// put the shared fallback keys under its own prefix, where no other service reads them, so
// the writer refuses it and the consumer panics, naming the problem.
func TestSharedKeys_ClientWithoutViewRefused(t *testing.T) {
	client := prefixOnlyRedis{pkgredis.NewMockRedisClient()}

	_, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), client, stdoutLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no unprefixed view")

	assert.PanicsWithValue(t,
		"NewRedisQueueConsumer: redis client offers no unprefixed view (go-redis Unprefixable), so the shared fallback keys can't be stored as configured: implement Unprefixed (a client without a prefix returns itself)",
		func() {
			NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: DefaultFallbackQueueKey, BRPOPTimeout: time.Millisecond},
				client, &mockAuditLogger{}, stdoutLogger())
		})

	cfg := testProducerRouterConfig(t)
	cfg.RedisQueue.Client = client
	_, err = NewProducerRouter(cfg, stdoutLogger())
	require.Error(t, err, "a producer with such a queue client does not start")
	assert.Contains(t, err.Error(), "no unprefixed view")
}

// go-redis's own clients have a view and are accepted; a wrapper that implements Unprefixed
// itself is accepted too.
func TestSharedKeys_ClientWithViewAccepted(t *testing.T) {
	for name, client := range map[string]pkgredis.RedisClient{
		"mock":                pkgredis.NewMockRedisClient(),
		"noop":                pkgredis.NewNoopClient(),
		"wrapper with a view": &expireRecorder{MockRedisClient: pkgredis.NewMockRedisClient()},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), client, stdoutLogger())
			require.NoError(t, err)
			NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: DefaultFallbackQueueKey, BRPOPTimeout: time.Millisecond},
				client, &mockAuditLogger{}, stdoutLogger())
		})
	}
}

// A queue client that stores nothing (go-redis's noop client, also what a lazy client
// falls back to when Redis is unreachable) must not count as a successful write: the
// router would then report the event delivered and never try the file tier.
func TestRedisQueueWriter_WriteBatch_NothingStoredIsAnError(t *testing.T) {
	w, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), pkgredis.NewNoopClient(), stdoutLogger())
	require.NoError(t, err)

	err = w.WriteBatch(context.Background(), []FinalAuditEvent{createTestFinalEvent(), createTestFinalEvent()})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not stored")
}

// RedisQueueWriterConfig.Client is the writer's client whichever constructor gets the
// config: NewRedisQueueWriter uses it over its argument, as NewProducerRouter does.
func TestNewRedisQueueWriter_ConfigClientWins(t *testing.T) {
	argument := pkgredis.NewMockRedisClient()
	dedicated := pkgredis.NewMockRedisClient()
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	cfg.Client = dedicated

	w, err := NewRedisQueueWriter(cfg, argument, stdoutLogger())
	require.NoError(t, err)
	require.NoError(t, w.WriteBatch(context.Background(), []FinalAuditEvent{createTestFinalEvent()}))

	ctx := context.Background()
	n, _ := dedicated.LLen(ctx, DefaultFallbackQueueKey)
	assert.Equal(t, int64(1), n, "written through the config's client")
	n, _ = argument.LLen(ctx, DefaultFallbackQueueKey)
	assert.Zero(t, n)

	_, err = NewRedisQueueWriter(cfg, nil, stdoutLogger())
	require.NoError(t, err, "the config's client is enough without an argument")

	cfg.Client = nil
	assert.Panics(t, func() { _, _ = NewRedisQueueWriter(cfg, nil, stdoutLogger()) }, "no client at all")
}

// An empty QueueKey means the default, as the config documents, not the literal key "".
func TestNewRedisQueueConsumer_EmptyQueueKeyDefaults(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	ctx := context.Background()
	_, err := client.LPush(ctx, DefaultFallbackQueueKey, "not-json")
	require.NoError(t, err)

	c := NewRedisQueueConsumer(RedisQueueConsumerConfig{BRPOPTimeout: time.Millisecond}, client, &mockAuditLogger{}, stdoutLogger())
	require.NoError(t, c.Start(ctx))
	require.Eventually(t, func() bool {
		n, _ := client.LLen(ctx, DefaultFallbackQueueKey)
		return n == 0
	}, 2*time.Second, 10*time.Millisecond, "the consumer reads audit:fallback:queue")
	require.NoError(t, c.Shutdown(ctx))
}

// shortPushClient answers LPUSH with a list length below the number of values pushed, which
// real Redis never does: nothing can be counted as stored.
type shortPushClient struct{ *pkgredis.MockRedisClient }

func (c *shortPushClient) LPush(context.Context, string, ...interface{}) (int64, error) {
	return 1, nil
}
func (c *shortPushClient) Unprefixed() pkgredis.RedisClient { return c }

// A short positive LPUSH reply is "not stored" too, and the writer's health reports it for
// the health cache's 30 seconds, as Ping alone (green on the noop client) can't see it.
func TestRedisQueueWriter_WriteBatch_ShortReplyIsAnErrorAndUnhealthy(t *testing.T) {
	ctx := context.Background()
	for name, client := range map[string]pkgredis.RedisClient{
		"short reply": &shortPushClient{pkgredis.NewMockRedisClient()},
		"noop":        pkgredis.NewNoopClient(),
	} {
		t.Run(name, func(t *testing.T) {
			w, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), client, stdoutLogger())
			require.NoError(t, err)
			require.NoError(t, w.Health(ctx), "healthy before the write")

			writeErr := w.WriteBatch(ctx, []FinalAuditEvent{createTestFinalEvent(), createTestFinalEvent()})
			require.Error(t, writeErr)
			assert.Contains(t, writeErr.Error(), "not stored")

			healthErr := w.Health(ctx)
			require.Error(t, healthErr, "unhealthy after a write that stored nothing")
			assert.Contains(t, healthErr.Error(), "not stored")
		})
	}
}

// An empty QueueKey is the default key, also in Validate: a dead-letter key equal to the
// default queue key is refused there, before the constructor would panic on it.
func TestRedisQueueConsumerConfig_Validate_EmptyQueueKeyIsTheDefault(t *testing.T) {
	cfg := RedisQueueConsumerConfig{DeadLetterKey: DefaultFallbackQueueKey}
	require.Error(t, cfg.Validate())

	cfg = RedisQueueConsumerConfig{QueueKey: DefaultFallbackDeadLetterKey}
	require.Error(t, cfg.Validate(), "an empty dead-letter key is the default too")

	cfg = RedisQueueConsumerConfig{}
	require.NoError(t, cfg.Validate())
}

// The view check does not connect a lazy client: building the writer, the consumer and the
// producer router on one leaves its factory uncalled (it must not call GetPrefix or any
// command), so CLI commands that never log pay no Redis connection.
func TestSharedKeys_LazyClientNotConnectedAtStartup(t *testing.T) {
	var calls atomic.Int32
	lazy := pkgredis.NewLazyFallbackClient(func() (pkgredis.RedisClient, error) {
		calls.Add(1)
		return nil, errors.New("must not connect")
	}, nil)

	_, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), lazy, stdoutLogger())
	require.NoError(t, err)
	NewRedisQueueConsumer(RedisQueueConsumerConfig{BRPOPTimeout: time.Millisecond}, lazy, &mockAuditLogger{}, stdoutLogger())
	cfg := testProducerRouterConfig(t)
	cfg.RedisQueue.Client = lazy
	_, err = NewProducerRouter(cfg, stdoutLogger())
	require.NoError(t, err)

	assert.Zero(t, calls.Load(), "no connection at startup")
}
