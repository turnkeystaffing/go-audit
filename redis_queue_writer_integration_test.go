//go:build integration

package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// setupRedisWriter creates a RedisQueueWriter backed by a real Redis testcontainer, on a
// PrefixedClient like a service's, writing to a literal queue key unique to the test.
func setupRedisWriter(t *testing.T) (*RedisQueueWriter, sharedKeyRedis) {
	t.Helper()
	k := newSharedKeyRedis(t, 0)
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	cfg.QueueKey = k.queue
	w, err := NewRedisQueueWriter(cfg, k.client, log)
	require.NoError(t, err)
	return w, k
}

func TestRedisQueueWriter_Integration_RoundTrip(t *testing.T) {
	w, k := setupRedisWriter(t)
	ctx := context.Background()

	// Create events with known data
	events := make([]FinalAuditEvent, 3)
	for i := range events {
		events[i] = createTestFinalEvent()
		events[i].ContextData["seq"] = float64(i)
	}

	// Push via WriteBatch
	err := w.WriteBatch(ctx, events)
	require.NoError(t, err)

	// AIN-347 AC-21: the queue key is stored exactly as configured, without the client's
	// prefix, so every service and the audit service meet on it.
	queueLen, err := k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(3), queueLen, "3 events in queue")
	k.requireNotPrefixed(t, k.queue)
	ttl, err := k.raw.TTL(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, 6*24*time.Hour, "the queue TTL is set on the same key")

	for i := 0; i < 3; i++ {
		raw, err := k.raw.RPop(ctx, k.queue).Result()
		require.NoError(t, err)

		var decoded FinalAuditEvent
		require.NoError(t, json.Unmarshal([]byte(raw), &decoded))

		// LPUSH prepends; RPOP pops from tail → FIFO: first event out first
		assert.Equal(t, events[i].ID, decoded.ID, "event %d round-trip ID", i)
		assert.Equal(t, events[i].Action, decoded.Action, "event %d action", i)
		assert.Equal(t, events[i].Outcome, decoded.Outcome, "event %d outcome", i)
		assert.Equal(t, float64(i), decoded.ContextData["seq"], "event %d seq", i)
		assert.NotNil(t, decoded.UserID, "event %d user ID preserved", i)
		assert.Equal(t, events[i].UserID.String(), decoded.UserID.String(), "event %d user ID value", i)
	}
}

func TestRedisQueueWriter_Integration_LargeEventBatch(t *testing.T) {
	w, k := setupRedisWriter(t)
	ctx := context.Background()

	const batchSize = 100
	events := make([]FinalAuditEvent, batchSize)
	for i := range events {
		events[i] = createTestFinalEvent()
		events[i].ContextData["idx"] = float64(i)
	}

	err := w.WriteBatch(ctx, events)
	require.NoError(t, err)

	queueLen, err := k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(batchSize), queueLen, "all 100 events in queue")

	for i := 0; i < batchSize; i++ {
		raw, err := k.raw.RPop(ctx, k.queue).Result()
		require.NoError(t, err, "RPOP event %d", i)

		var decoded FinalAuditEvent
		require.NoError(t, json.Unmarshal([]byte(raw), &decoded))
		assert.Equal(t, float64(i), decoded.ContextData["idx"], "event %d order preserved", i)
	}

	// Queue should be empty
	queueLen, err = k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), queueLen, "queue drained")
}

func TestRedisQueueWriter_Integration_Health(t *testing.T) {
	w, _ := setupRedisWriter(t)

	err := w.Health(context.Background())
	require.NoError(t, err, "health check against real Redis should pass")
}

// losesPushAnswers passes commands on to Redis and its answers back, until a push goes through:
// Redis runs it, but no answer arrives from then on.
func losesPushAnswers(t *testing.T, redisAddr string) (addr string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	var silent atomic.Bool
	forward := func(to, from net.Conn, each func(data []byte) (pass bool)) {
		defer to.Close()
		buf := make([]byte, 64*1024)
		for {
			n, err := from.Read(buf)
			if err != nil {
				return
			}
			if each(buf[:n]) {
				_, _ = to.Write(buf[:n])
			}
		}
	}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return // the test is over
			}
			server, err := net.Dial("tcp", redisAddr)
			if err != nil {
				_ = client.Close()
				return
			}
			go forward(server, client, func(data []byte) bool {
				if command := bytes.ToLower(data); bytes.Contains(command, []byte("lpush")) {
					silent.Store(true)
				}
				return true
			})
			go forward(client, server, func([]byte) bool { return !silent.Load() })
		}
	}()
	return listener.Addr().String()
}

// AIN-356 AC-11: a push Redis stores although its answer never arrives still has the queue's
// expiry, so the personal data in it doesn't stay for longer than configured.
func TestRedisQueueWriter_Integration_AnswerLost_ExpirySet(t *testing.T) {
	ctx := context.Background()
	k := newSharedKeyRedis(t, 0)
	addr := losesPushAnswers(t, k.raw.Options().Addr)
	client := goredis.NewClient(&goredis.Options{Addr: addr, ReadTimeout: 200 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	cfg.QueueKey = k.queue
	w, err := NewRedisQueueWriter(cfg, pkgredis.NewPrefixedClient(client, "test:"), testLogger())
	require.NoError(t, err)

	require.Error(t, w.WriteBatch(ctx, []FinalAuditEvent{createTestFinalEvent()}), "the router goes on to the file")
	require.Eventually(t, func() bool { return k.raw.LLen(ctx, k.queue).Val() == 1 }, 5*time.Second, 10*time.Millisecond, "Redis stored it")
	assert.Greater(t, k.raw.TTL(ctx, k.queue).Val(), 6*24*time.Hour)
}

// Each push starts the expiry again; a writer without a QueueTTL leaves it as it is.
func TestRedisQueueWriter_Integration_EachPushRenewsTheExpiry(t *testing.T) {
	ctx := context.Background()
	w, k := setupRedisWriter(t)
	event := []FinalAuditEvent{createTestFinalEvent()}
	require.NoError(t, w.WriteBatch(ctx, event))
	require.NoError(t, k.raw.Expire(ctx, k.queue, time.Hour).Err())
	require.NoError(t, w.WriteBatch(ctx, event))
	assert.Greater(t, k.raw.TTL(ctx, k.queue).Val(), 6*24*time.Hour, "renewed")

	require.NoError(t, k.raw.Expire(ctx, k.queue, time.Hour).Err())
	w.queueTTL = -1
	require.NoError(t, w.WriteBatch(ctx, event))
	assert.InDelta(t, time.Hour, k.raw.TTL(ctx, k.queue).Val(), float64(time.Minute), "left as it is")
	assert.Equal(t, int64(3), k.raw.LLen(ctx, k.queue).Val())
}

// A Redis user who may not set an expiry stores nothing: the events hold personal data, and the
// router writes them to the file.
func TestRedisQueueWriter_Integration_ExpiryNotAllowed_NothingStored(t *testing.T) {
	ctx := context.Background()
	k := newSharedKeyRedis(t, 0)
	require.NoError(t, k.raw.Do(ctx, "ACL", "SETUSER", "noexpiry", "on", ">secret", "~*", "+llen", "+lpush", "+eval", "+ping", "+hello", "+select", "+client").Err())
	t.Cleanup(func() { k.raw.Do(ctx, "ACL", "DELUSER", "noexpiry") })
	client := goredis.NewClient(&goredis.Options{Addr: k.raw.Options().Addr, Username: "noexpiry", Password: "secret"})
	t.Cleanup(func() { _ = client.Close() })
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	cfg.QueueKey = k.queue
	w, err := NewRedisQueueWriter(cfg, pkgredis.NewPrefixedClient(client, "test:"), testLogger())
	require.NoError(t, err)

	require.ErrorContains(t, w.WriteBatch(ctx, []FinalAuditEvent{createTestFinalEvent()}), "expire")
	assert.Zero(t, k.raw.LLen(ctx, k.queue).Val())
	require.NoError(t, k.raw.LPush(ctx, k.queue, "an event without an expiry").Err())
	require.ErrorContains(t, w.WriteBatch(ctx, []FinalAuditEvent{createTestFinalEvent()}), "expire")
	assert.Equal(t, int64(1), k.raw.LLen(ctx, k.queue).Val(), "nothing added")
}

// A push that is refused leaves the expiry of the events already in the shared queue alone.
func TestRedisQueueWriter_Integration_PushNotAllowed_ExpiryKept(t *testing.T) {
	ctx := context.Background()
	k := newSharedKeyRedis(t, 0)
	require.NoError(t, k.raw.LPush(ctx, k.queue, "another producer's event").Err())
	require.NoError(t, k.raw.Expire(ctx, k.queue, time.Hour).Err())
	require.NoError(t, k.raw.Do(ctx, "ACL", "SETUSER", "nopush", "on", ">secret", "~*", "+llen", "+expire", "+eval", "+ping", "+hello", "+select", "+client").Err())
	t.Cleanup(func() { k.raw.Do(ctx, "ACL", "DELUSER", "nopush") })
	client := goredis.NewClient(&goredis.Options{Addr: k.raw.Options().Addr, Username: "nopush", Password: "secret"})
	t.Cleanup(func() { _ = client.Close() })
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	cfg.QueueKey, cfg.QueueTTL = k.queue, time.Second
	w, err := NewRedisQueueWriter(cfg, pkgredis.NewPrefixedClient(client, "test:"), testLogger())
	require.NoError(t, err)

	require.ErrorContains(t, w.WriteBatch(ctx, []FinalAuditEvent{createTestFinalEvent()}), "lpush")
	assert.InDelta(t, time.Hour, k.raw.TTL(ctx, k.queue).Val(), float64(time.Minute))
}
