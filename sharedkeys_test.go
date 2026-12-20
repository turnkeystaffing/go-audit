package audit

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// prefixOnlyRedis is a RedisClient without an unprefixed view (go-redis Unprefixable), like
// a service's own wrapper or fake.
type prefixOnlyRedis struct{ pkgredis.RedisClient }

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(os.Stdout, nil)) }

// AIN-347 AC-21 (fail fast, decided 2026-12-21): a client without an unprefixed view would
// put the shared fallback keys under its own prefix, where no other service reads them, so
// the writer refuses it and the consumer panics, naming the problem.
func TestSharedKeys_ClientWithoutViewRefused(t *testing.T) {
	client := prefixOnlyRedis{pkgredis.NewMockRedisClient()}

	_, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), client, discardLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no unprefixed view")

	assert.PanicsWithValue(t,
		"NewRedisQueueConsumer: redis client offers no unprefixed view (go-redis Unprefixable): the shared fallback keys would get its prefix",
		func() {
			NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: DefaultFallbackQueueKey, BRPOPTimeout: time.Millisecond},
				client, &mockAuditLogger{}, discardLogger())
		})

	cfg := testProducerRouterConfig(t)
	cfg.RedisQueue.Client = client
	_, err = NewProducerRouter(cfg, discardLogger())
	require.Error(t, err, "a producer with such a queue client does not start")
	assert.Contains(t, err.Error(), "no unprefixed view")
}

// go-redis's own clients have a view and are accepted; a wrapper that implements Unprefixed
// itself is accepted too.
func TestSharedKeys_ClientWithViewAccepted(t *testing.T) {
	for name, client := range map[string]pkgredis.RedisClient{
		"mock": pkgredis.NewMockRedisClient(),
		"noop": pkgredis.NewNoopClient(),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), client, discardLogger())
			require.NoError(t, err)
			NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: DefaultFallbackQueueKey, BRPOPTimeout: time.Millisecond},
				client, &mockAuditLogger{}, discardLogger())
		})
	}
}

// A queue client that stores nothing (go-redis's noop client, also what a lazy client
// falls back to when Redis is unreachable) must not count as a successful write: the
// router would then report the event delivered and never try the file tier.
func TestRedisQueueWriter_WriteBatch_NothingStoredIsAnError(t *testing.T) {
	w, err := NewRedisQueueWriter(withTestService(DefaultRedisQueueWriterConfig()), pkgredis.NewNoopClient(), discardLogger())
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

	w, err := NewRedisQueueWriter(cfg, argument, discardLogger())
	require.NoError(t, err)
	require.NoError(t, w.WriteBatch(context.Background(), []FinalAuditEvent{createTestFinalEvent()}))

	ctx := context.Background()
	n, _ := dedicated.LLen(ctx, DefaultFallbackQueueKey)
	assert.Equal(t, int64(1), n, "written through the config's client")
	n, _ = argument.LLen(ctx, DefaultFallbackQueueKey)
	assert.Zero(t, n)

	cfg.Client = nil
	assert.Panics(t, func() { _, _ = NewRedisQueueWriter(cfg, nil, discardLogger()) }, "no client at all")
}

// An empty QueueKey means the default, as the config documents, not the literal key "".
func TestNewRedisQueueConsumer_EmptyQueueKeyDefaults(t *testing.T) {
	client := pkgredis.NewMockRedisClient()
	ctx := context.Background()
	_, err := client.LPush(ctx, DefaultFallbackQueueKey, "not-json")
	require.NoError(t, err)

	c := NewRedisQueueConsumer(RedisQueueConsumerConfig{BRPOPTimeout: time.Millisecond}, client, &mockAuditLogger{}, discardLogger())
	require.NoError(t, c.Start(ctx))
	require.Eventually(t, func() bool {
		n, _ := client.LLen(ctx, DefaultFallbackQueueKey)
		return n == 0
	}, 2*time.Second, 10*time.Millisecond, "the consumer reads audit:fallback:queue")
	require.NoError(t, c.Shutdown(ctx))
}
