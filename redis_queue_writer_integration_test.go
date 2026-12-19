//go:build integration

package audit

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
