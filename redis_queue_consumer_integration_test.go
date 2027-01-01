//go:build integration

package audit

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupRedisConsumer creates a RedisQueueConsumer backed by a real Redis testcontainer, on
// a PrefixedClient like the audit service's, reading literal keys unique to the test.
// Returns the consumer (not started), the Redis setup, and the store.
func setupRedisConsumer(t *testing.T) (*RedisQueueConsumer, sharedKeyRedis, *fakeStore) {
	t.Helper()
	k := newSharedKeyRedis(t, 0)
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	store := &fakeStore{}
	consumer := NewRedisQueueConsumer(RedisQueueConsumerConfig{
		QueueKey:      k.queue,
		DeadLetterKey: k.dead,
		PollInterval:  200 * time.Millisecond, // fast for tests
	}, k.client, store, log)
	return consumer, k, store
}

// newTestQueueWriter is a producer's writer on the same literal queue key as k's consumer.
func newTestQueueWriter(t *testing.T, k sharedKeyRedis) *RedisQueueWriter {
	t.Helper()
	cfg := withTestService(DefaultRedisQueueWriterConfig())
	cfg.QueueKey = k.queue
	writer, err := NewRedisQueueWriter(cfg, k.client, slog.New(slog.NewTextHandler(os.Stdout, nil)))
	require.NoError(t, err)
	return writer
}

// TestRedisQueueConsumer_Integration_EndToEnd verifies producer → Redis → consumer → store
// with a real Redis testcontainer.
func TestRedisQueueConsumer_Integration_EndToEnd(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()

	// Push events via RedisQueueWriter (producer side)
	writer := newTestQueueWriter(t, k)

	events := make([]FinalAuditEvent, 5)
	for i := range events {
		events[i] = createTestFinalEvent()
		events[i].ContextData["seq"] = float64(i)
	}

	require.NoError(t, writer.WriteBatch(ctx, events))

	// Verify events are in Redis
	queueLen, err := k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(5), queueLen)

	// Start consumer — it should store all events
	require.NoError(t, consumer.Start(ctx))

	require.Eventually(t, func() bool {
		return len(store.getEvents()) >= 5
	}, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify all events stored
	stored := store.getEvents()
	require.Len(t, stored, 5)

	// Verify queue is empty
	queueLen, err = k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), queueLen)
}

// TestRedisQueueConsumer_Integration_FIFO verifies events are stored oldest first.
func TestRedisQueueConsumer_Integration_FIFO(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()

	// Push events with sequential actions: "event-0", "event-1", ... "event-9"
	writer := newTestQueueWriter(t, k)

	const count = 10
	events := make([]FinalAuditEvent, count)
	for i := range events {
		events[i] = createTestFinalEvent()
		events[i].Action = "event-" + uuid.New().String()[:8]
		events[i].ContextData["order"] = float64(i)
	}

	require.NoError(t, writer.WriteBatch(ctx, events))

	// Start consumer
	require.NoError(t, consumer.Start(ctx))

	require.Eventually(t, func() bool {
		return len(store.getEvents()) >= count
	}, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify the order
	stored := store.getEvents()
	require.Len(t, stored, count)
	for i, ev := range stored {
		assert.Equal(t, events[i].ID, ev.ID, "event %d ID matches", i)
		assert.Equal(t, events[i].Action, ev.Action, "event %d action matches", i)
	}
}

// TestRedisQueueConsumer_Integration_MalformedEvent verifies malformed entries
// are removed and valid entries are still stored.
func TestRedisQueueConsumer_Integration_MalformedEvent(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()

	// Push a valid event via writer
	writer := newTestQueueWriter(t, k)

	validEvent := createTestFinalEvent()
	require.NoError(t, writer.WriteBatch(ctx, []FinalAuditEvent{validEvent}))

	// Push malformed JSON directly
	_, err := k.raw.LPush(ctx, k.queue, "not-valid-json{{{").Result()
	require.NoError(t, err)

	// Start consumer — should remove malformed and store valid
	require.NoError(t, consumer.Start(ctx))

	require.Eventually(t, func() bool {
		return len(store.getEvents()) >= 1
	}, 5*time.Second, 50*time.Millisecond)

	// Give it a moment to confirm no more events arrive
	time.Sleep(300 * time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	stored := store.getEvents()
	require.Len(t, stored, 1)
	assert.Equal(t, validEvent.ID, stored[0].ID)

	// Queue should be empty (malformed removed, valid stored)
	queueLen, err := k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), queueLen)
}

// TestRedisQueueConsumer_Integration_GracefulShutdown verifies the consumer
// exits cleanly within a bounded time after Shutdown() is called.
func TestRedisQueueConsumer_Integration_GracefulShutdown(t *testing.T) {
	consumer, _, _ := setupRedisConsumer(t)
	ctx := context.Background()

	require.NoError(t, consumer.Start(ctx))

	// Let it read the empty queue a few times
	time.Sleep(500 * time.Millisecond)

	start := time.Now()
	err := consumer.Shutdown(ctx)
	elapsed := time.Since(start)

	require.NoError(t, err)
	// Shutdown should complete well before the margin
	assert.Less(t, elapsed, 2*time.Second, "shutdown should be bounded")
}

// TestRedisQueueConsumer_Integration_ProducerConsumerRoundTrip exercises the full
// RedisQueueWriter → Redis → RedisQueueConsumer pipeline including field preservation.
func TestRedisQueueConsumer_Integration_ProducerConsumerRoundTrip(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()

	// Build a detailed event with all fields populated
	writer := newTestQueueWriter(t, k)

	original := createTestFinalEvent()
	original.Action = "user.login"
	original.ResourceType = "session"
	original.Outcome = OutcomeSuccess
	original.ContextData["browser"] = "chrome"

	require.NoError(t, writer.WriteBatch(ctx, []FinalAuditEvent{original}))

	// Start consumer
	require.NoError(t, consumer.Start(ctx))

	require.Eventually(t, func() bool {
		return len(store.getEvents()) >= 1
	}, 5*time.Second, 50*time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	stored := store.getEvents()
	require.Len(t, stored, 1)

	// Verify field preservation through Redis round-trip
	ev := stored[0]
	assert.Equal(t, original.ID, ev.ID)
	assert.Equal(t, original.UserID.String(), ev.UserID.String())
	assert.Equal(t, "user.login", ev.Action)
	assert.Equal(t, "session", ev.ResourceType)
	assert.Equal(t, OutcomeSuccess, ev.Outcome)
	assert.Equal(t, "chrome", ev.ContextData["browser"])
	assert.Equal(t, original.IPAddress, ev.IPAddress)
	assert.Equal(t, original.UserAgent, ev.UserAgent)

	// Verify the consumer passes AuditEvent (not FinalAuditEvent) to the store
	// by checking the event is not wrapped
	raw, _ := json.Marshal(ev)
	var check map[string]interface{}
	require.NoError(t, json.Unmarshal(raw, &check))
	_, hasEnrichedAt := check["enriched_at"]
	assert.False(t, hasEnrichedAt, "the store receives AuditEvent, not FinalAuditEvent")
}

// TestRedisQueueConsumer_Integration_InvalidServiceDeadLettered verifies AIN-347 AC-9, AC-15 and
// AC-18 on a real Redis: eight queued events (no metadata.service, a 101-character service, the
// reserved name and other spellings of it, a control or format character, upper case) are moved
// to audit:fallback:deadletter (with a TTL), and the valid event among them is still delivered.
func TestRedisQueueConsumer_Integration_InvalidServiceDeadLettered(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()

	queueRaw := func(metadata map[string]interface{}) string {
		data, err := json.Marshal(FinalAuditEvent{AuditEvent: AuditEvent{ID: uuid.New(), Action: "a", ContextData: metadata}})
		require.NoError(t, err)
		_, err = k.raw.LPush(ctx, k.queue, string(data)).Result()
		require.NoError(t, err)
		return string(data)
	}
	noService := queueRaw(map[string]interface{}{"k": "v"})

	valid := createTestFinalEvent()
	require.NoError(t, newTestQueueWriter(t, k).WriteBatch(ctx, []FinalAuditEvent{valid}))

	tooLong := queueRaw(map[string]interface{}{"service": strings.Repeat("s", 101)})
	reserved := queueRaw(map[string]interface{}{"service": "audit-service"})        // AC-18
	controlChar := queueRaw(map[string]interface{}{"service": "email\nservice"})    // AC-18
	formatChar := queueRaw(map[string]interface{}{"service": "email\u200bservice"}) // AC-18
	reservedCase := queueRaw(map[string]interface{}{"service": "AUDIT-SERVICE"})    // AC-15, AC-18
	reservedPadded := queueRaw(map[string]interface{}{"service": "audit-service "}) // AC-15, AC-18
	upperCase := queueRaw(map[string]interface{}{"service": "Email-Service"})       // AC-18

	// The writer's push went to the literal queue key, not under the client's prefix (the
	// other entries are pushed raw, so only the writer's push could have been prefixed).
	k.requireNotPrefixed(t, k.queue)

	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool {
		n, lenErr := k.raw.LLen(ctx, k.dead).Result()
		return lenErr == nil && n == 8 && len(store.getEvents()) == 1
	}, 5*time.Second, 50*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	stored := store.getEvents()
	require.Len(t, stored, 1)
	assert.Equal(t, valid.ID, stored[0].ID)
	assert.Equal(t, testServiceName, stored[0].ContextData["service"])

	// AIN-347 AC-21: the dead-letter list, its TTL and the queue are stored exactly as
	// configured, though the consumer's client has its own prefix.
	deadLettered, err := k.raw.LRange(ctx, k.dead, 0, -1).Result()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{noService, tooLong, reserved, controlChar, formatChar, reservedCase, reservedPadded, upperCase}, deadLettered)
	k.requireNotPrefixed(t, k.dead)

	ttl, err := k.raw.TTL(ctx, k.dead).Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, 6*24*time.Hour, "the dead-letter list expires after about 7 days")

	queueLen, err := k.raw.LLen(ctx, k.queue).Result()
	require.NoError(t, err)
	assert.Zero(t, queueLen)
}

// oldestFirst returns the entries of a list as the consumer reads them.
func (k sharedKeyRedis) oldestFirst(t *testing.T, key string) []string {
	t.Helper()
	entries, err := k.raw.LRange(context.Background(), key, 0, -1).Result()
	require.NoError(t, err)
	slices.Reverse(entries)
	return entries
}

// The scripts on a real Redis: what they return and what they leave in the lists.
func TestRedisQueueConsumer_Integration_ReadAndRemoveScripts(t *testing.T) {
	k := newSharedKeyRedis(t, 0)
	ctx := context.Background()
	read := func(skip, count, maxBytes, maxSize int) []interface{} {
		reply, err := k.raw.Eval(ctx, readOldestScript, []string{k.queue}, skip, count, maxBytes, maxSize).Result()
		require.NoError(t, err)
		return reply.([]interface{})
	}
	run := func(script string, args ...interface{}) []interface{} {
		reply, err := k.raw.Eval(ctx, script, []string{k.queue}, args...).Result()
		require.NoError(t, err)
		return reply.([]interface{})
	}
	assert.Empty(t, read(0, 10, 100, 10), "no queue")
	require.NoError(t, k.raw.LPush(ctx, k.queue, "a", "b", "c", "a", "large", "d").Err())

	assert.Equal(t, []interface{}{"a", "b", "c"}, read(0, 3, 100, 10), "oldest first")
	assert.Equal(t, []interface{}{"c", "a", "large", "d"}, read(2, 10, 100, 10), "behind the two oldest")
	assert.Equal(t, []interface{}{"a", "b"}, read(0, 10, 2, 1), "up to the size")
	assert.Equal(t, []interface{}{"a"}, read(3, 10, 100, 4), "an entry over the limit ends the batch")
	assert.Equal(t, []interface{}{[]interface{}{int64(5), oversizedHash("large")}}, read(4, 10, 100, 4), "and is a batch of its own, as its length and hash")
	assert.Equal(t, []interface{}{"a", "large", "d"}, read(3, 10, 100, 5), "an entry of exactly the limit is not over it")
	assert.Empty(t, read(6, 10, 100, 10), "behind the end")
	assert.Equal(t, []string{"a", "b", "c", "a", "large", "d"}, k.oldestFirst(t, k.queue), "reading removes nothing")

	assert.Equal(t, []interface{}{int64(0), int64(2)}, run(removeScript, 3, "a", "gone", "c", "d"), "d is not among the three oldest")
	assert.Equal(t, []string{"b", "a", "large", "d"}, k.oldestFirst(t, k.queue), "one entry for each value, the oldest")

	removeOversized := func(depth int, entry string) int {
		removed, err := k.raw.Eval(ctx, removeOversizedScript, []string{k.queue}, depth, len(entry), oversizedHash(entry)).Int()
		require.NoError(t, err)
		return removed
	}
	assert.Zero(t, removeOversized(2, "large"), "not among the two oldest")
	assert.Equal(t, 1, removeOversized(3, "large"))
	require.NoError(t, k.raw.LPush(ctx, k.queue, "other").Err())
	assert.Zero(t, removeOversized(9, "large"), "a second time it removes nothing else of that size")
	assert.Equal(t, []string{"b", "a", "d", "other"}, k.oldestFirst(t, k.queue))

	// The hash tells large entries apart by both their ends.
	require.NoError(t, k.raw.Del(ctx, k.queue).Err())
	large := strings.Repeat("s", 100<<10) + strings.Repeat("e", 100<<10)
	otherEnd, otherStart := large[:len(large)-1]+"x", "x"+large[1:]
	require.NoError(t, k.raw.LPush(ctx, k.queue, otherEnd, otherStart, large).Err())
	assert.Equal(t, []interface{}{[]interface{}{int64(len(large)), oversizedHash(large)}}, read(2, 1, 100, 4))
	assert.Equal(t, 1, removeOversized(3, large))
	assert.Equal(t, []string{otherEnd, otherStart}, k.oldestFirst(t, k.queue))
}

// AC-3: a move that fails leaves the entry in the queue and never puts it in the dead-letter list
// twice, whichever command of the script fails.
func TestRedisQueueConsumer_Integration_DeadLetterScript(t *testing.T) {
	ctx := context.Background()
	// limited is a client of a Redis user who may not run one of the script's commands.
	limited := func(t *testing.T, k sharedKeyRedis, denied ...string) *redis.Client {
		user := "limited-" + uuid.New().String()[:8]
		require.NoError(t, k.raw.Do(ctx, "ACL", "SETUSER", user, "on", "nopass", "~*", "+@all").Err())
		for _, command := range denied {
			require.NoError(t, k.raw.Do(ctx, "ACL", "SETUSER", user, "-"+command).Err())
		}
		client := redis.NewClient(&redis.Options{Addr: sharedRedisAddr, Username: user, Password: "any"})
		t.Cleanup(func() { _ = client.Close(); k.raw.Do(ctx, "ACL", "DELUSER", user) })
		return client
	}
	// move runs the script; it answers which of the entries it has moved.
	move := func(client redis.Scripter, k sharedKeyRedis, depth, ttl int, entries ...interface{}) *redis.Cmd {
		return client.Eval(ctx, deadLetterScript, []string{k.queue, k.dead}, append([]interface{}{depth, ttl}, entries...)...)
	}
	for _, denied := range []string{"expire", "lpush", "lrem", "lpos"} {
		t.Run(denied+" fails", func(t *testing.T) {
			k := newSharedKeyRedis(t, 0)
			require.NoError(t, k.raw.LPush(ctx, k.queue, "first", "bad", "last").Err())
			client := limited(t, k, denied)
			for range 2 {
				require.Error(t, move(client, k, 9, 60, "bad").Err())
				assert.Equal(t, []string{"first", "bad", "last"}, k.oldestFirst(t, k.queue), "the entry stays")
				assert.Empty(t, k.oldestFirst(t, k.dead), "and nothing is half done")
			}
			moved, err := move(k.raw, k, 9, 60, "bad").Slice()
			require.NoError(t, err)
			assert.Equal(t, []interface{}{int64(0)}, moved, "it works again")
			assert.Equal(t, []string{"first", "last"}, k.oldestFirst(t, k.queue))
			assert.Equal(t, []string{"bad"}, k.oldestFirst(t, k.dead), "once")
			assert.Equal(t, time.Minute, k.raw.TTL(ctx, k.dead).Val().Round(time.Second))
		})
	}

	t.Run("already moved by another instance", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		require.NoError(t, k.raw.LPush(ctx, k.queue, "other").Err())
		require.NoError(t, k.raw.LPush(ctx, k.dead, "bad").Err())
		require.NoError(t, k.raw.Expire(ctx, k.dead, 30*time.Second).Err())
		moved, err := move(k.raw, k, 9, 60, "bad").Slice()
		require.NoError(t, err)
		assert.Empty(t, moved)
		assert.Equal(t, []string{"bad"}, k.oldestFirst(t, k.dead))
		assert.LessOrEqual(t, k.raw.TTL(ctx, k.dead).Val(), 30*time.Second, "nothing was moved, so the TTL stays")
	})

	for _, denied := range []string{"lpush", "lrem"} {
		t.Run(denied+" fails: other entries still expire on time", func(t *testing.T) {
			k := newSharedKeyRedis(t, 0)
			require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
			require.NoError(t, k.raw.LPush(ctx, k.dead, "older").Err())
			client := limited(t, k, denied)
			require.Error(t, move(client, k, 9, 60, "bad").Err())
			require.NoError(t, k.raw.Expire(ctx, k.dead, 30*time.Second).Err())
			require.Error(t, move(client, k, 9, 60, "bad").Err())
			assert.LessOrEqual(t, k.raw.TTL(ctx, k.dead).Val(), 30*time.Second, "a failed retry doesn't renew the TTL")
		})
	}

	t.Run("expire fails: a list with entries gets none without an expiry", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
		require.NoError(t, k.raw.LPush(ctx, k.dead, "older").Err())
		require.Error(t, move(limited(t, k, "expire"), k, 9, 60, "bad").Err())
		assert.Equal(t, []string{"older"}, k.oldestFirst(t, k.dead))
		assert.Equal(t, []string{"bad"}, k.oldestFirst(t, k.queue), "the entry stays")
	})

	t.Run("expire and lrem fail: nothing is stored without an expiry", func(t *testing.T) {
		for name, older := range map[string][]interface{}{"new list": nil, "list without an expiry": {"older"}} {
			t.Run(name, func(t *testing.T) {
				k := newSharedKeyRedis(t, 0)
				require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
				if older != nil {
					require.NoError(t, k.raw.LPush(ctx, k.dead, older...).Err())
				}
				require.Error(t, move(limited(t, k, "expire", "lrem"), k, 9, 60, "bad").Err())
				assert.NotContains(t, k.oldestFirst(t, k.dead), "bad")
			})
		}
	})

	t.Run("without a TTL, no expire permission is needed", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
		require.NoError(t, move(limited(t, k, "expire"), k, 9, 0, "bad").Err())
		assert.Equal(t, []string{"bad"}, k.oldestFirst(t, k.dead))
	})

	t.Run("found in a long dead-letter list", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		newer := make([]interface{}, 5_000)
		for i := range newer {
			newer[i] = i
		}
		require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
		require.NoError(t, k.raw.LPush(ctx, k.dead, "bad").Err())
		require.NoError(t, k.raw.LPush(ctx, k.dead, newer...).Err())
		require.NoError(t, move(k.raw, k, 9, 60, "bad").Err())
		assert.Equal(t, int64(5_001), k.raw.LLen(ctx, k.dead).Val(), "not added twice")
		assert.Zero(t, k.raw.LLen(ctx, k.queue).Val())
	})

	t.Run("the oldest entry, and not beyond the depth", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		require.NoError(t, k.raw.LPush(ctx, k.queue, "bad", "other", "bad", "deep").Err())
		moved := func(depth int, entries ...interface{}) []interface{} {
			reply, err := move(k.raw, k, depth, 60, entries...).Slice()
			require.NoError(t, err)
			return reply
		}
		assert.Empty(t, moved(3, "deep"))
		assert.Equal(t, []interface{}{int64(0)}, moved(3, "bad"))
		assert.Equal(t, []string{"other", "bad", "deep"}, k.oldestFirst(t, k.queue))
		assert.Equal(t, []interface{}{int64(0)}, moved(2, "bad"), "the same event again only leaves the queue")
		assert.Equal(t, []string{"other", "deep"}, k.oldestFirst(t, k.queue))
		assert.Equal(t, []string{"bad"}, k.oldestFirst(t, k.dead))

		assert.Equal(t, []interface{}{int64(0), int64(2)}, moved(2, "other", "gone", "deep"), "several at once")
		assert.Empty(t, k.oldestFirst(t, k.queue))
		assert.Equal(t, []string{"bad", "other", "deep"}, k.oldestFirst(t, k.dead), "oldest first")
	})

	t.Run("a repeat in a list without an expiry gives it one", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
		require.NoError(t, k.raw.LPush(ctx, k.dead, "bad").Err())
		require.NoError(t, move(k.raw, k, 9, 60, "bad").Err())
		assert.Equal(t, []string{"bad"}, k.oldestFirst(t, k.dead))
		assert.Equal(t, time.Minute, k.raw.TTL(ctx, k.dead).Val().Round(time.Second))
	})

	t.Run("no TTL", func(t *testing.T) {
		k := newSharedKeyRedis(t, 0)
		require.NoError(t, k.raw.LPush(ctx, k.queue, "bad").Err())
		require.NoError(t, move(k.raw, k, 9, 0, "bad").Err())
		assert.Equal(t, time.Duration(-1), k.raw.TTL(ctx, k.dead).Val(), "no expiry")
	})
}

// AC-3 and AC-5: between valid events, a refused one is moved, and an unreadable and an oversized
// entry are removed.
func TestRedisQueueConsumer_Integration_BadEntriesBetweenValidOnes(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	store.refuse = map[string]bool{"refused": true}
	ctx := context.Background()
	writer := newTestQueueWriter(t, k)
	events := make([]FinalAuditEvent, 3)
	for i, action := range []string{"first", "refused", "last"} {
		events[i] = createTestFinalEvent()
		events[i].Action = action
	}
	require.NoError(t, writer.WriteBatch(ctx, events[:2]))
	require.NoError(t, k.raw.LPush(ctx, k.queue, "{broken", strings.Repeat("x", maxQueuedEventSize+1)).Err())
	require.NoError(t, writer.WriteBatch(ctx, events[2:]))
	refused := k.oldestFirst(t, k.queue)[1]

	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool { return len(k.oldestFirst(t, k.queue)) == 0 }, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))

	assert.Equal(t, []string{"first", "last"}, store.actions())
	assert.Equal(t, []string{refused}, k.oldestFirst(t, k.dead))
}

// AC-4: two consumers on one queue, while producers add events: each event is stored once.
func TestRedisQueueConsumer_Integration_TwoConsumers(t *testing.T) {
	first, k, store := setupRedisConsumer(t)
	second := NewRedisQueueConsumer(RedisQueueConsumerConfig{QueueKey: k.queue, DeadLetterKey: k.dead, PollInterval: 10 * time.Millisecond},
		k.client, store, slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx := context.Background()
	require.NoError(t, first.Start(ctx))
	require.NoError(t, second.Start(ctx))

	writer := newTestQueueWriter(t, k)
	var want, got []uuid.UUID
	for range 50 {
		batch := make([]FinalAuditEvent, 20)
		for i := range batch {
			batch[i] = createTestFinalEvent()
			want = append(want, batch[i].ID)
		}
		require.NoError(t, writer.WriteBatch(ctx, batch))
	}
	require.Eventually(t, func() bool { return len(k.oldestFirst(t, k.queue)) == 0 }, 10*time.Second, 20*time.Millisecond)
	require.NoError(t, first.Shutdown(ctx))
	require.NoError(t, second.Shutdown(ctx))

	for _, event := range store.getEvents() {
		got = append(got, event.ID)
	}
	assert.ElementsMatch(t, want, got)
	assert.Empty(t, k.oldestFirst(t, k.dead))
}

// AC-5: an entry far over the limit, larger than a whole batch, is removed without being sent, and
// the event behind it is stored.
func TestRedisQueueConsumer_Integration_HugeEntry(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()
	require.NoError(t, k.raw.LPush(ctx, k.queue, strings.Repeat("x", 20<<20)).Err())
	valid := createTestFinalEvent()
	require.NoError(t, newTestQueueWriter(t, k).WriteBatch(ctx, []FinalAuditEvent{valid}))

	reply, err := consumer.readOldest(ctx, 0, maxBatchEvents)
	require.NoError(t, err)
	assert.Equal(t, []interface{}{[]interface{}{int64(20 << 20), oversizedHash(strings.Repeat("x", 20<<20))}}, reply, "only its length and hash are sent")

	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool { return k.raw.LLen(ctx, k.queue).Val() == 0 }, 10*time.Second, 50*time.Millisecond)
	require.NoError(t, consumer.Shutdown(ctx))
	require.Len(t, store.getEvents(), 1)
	assert.Equal(t, valid.ID, store.getEvents()[0].ID)
}

// A full queue of 10,000 events is stored within 60 seconds. This is the consumer's share: the
// audit service measures it with its database.
func TestRedisQueueConsumer_Integration_FullQueue(t *testing.T) {
	consumer, k, store := setupRedisConsumer(t)
	ctx := context.Background()
	writer := newTestQueueWriter(t, k)
	for range 100 {
		batch := make([]FinalAuditEvent, 100)
		for i := range batch {
			batch[i] = createTestFinalEvent()
		}
		require.NoError(t, writer.WriteBatch(ctx, batch))
	}
	start := time.Now()
	require.NoError(t, consumer.Start(ctx))
	require.Eventually(t, func() bool { return k.raw.LLen(ctx, k.queue).Val() == 0 }, time.Minute, 20*time.Millisecond)
	t.Logf("10,000 events in %s", time.Since(start))
	require.NoError(t, consumer.Shutdown(ctx))
	assert.Len(t, store.getEvents(), 10_000)
}
