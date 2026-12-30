package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/turnkeystaffing/go-redis"
)

// DefaultFallbackDeadLetterKey is the default Redis List key where RedisQueueConsumer
// moves queued events that can never be stored.
const DefaultFallbackDeadLetterKey = "audit:fallback:deadletter"

// maxQueuedEventSize is the largest queued event the consumer reads: FileReplayer's line
// limit (maxReplayLineSize, 1 MiB), which was the consumer's limit before producers stamped
// metadata.service, plus 1 KiB for that stamp (at most MaxServiceNameLength characters,
// none of which JSON escapes, plus the key: about 115 bytes). An event the consumer
// accepted unstamped is still accepted stamped.
const maxQueuedEventSize = maxReplayLineSize + 1<<10

// A batch is at most maxBatchEvents events, and fewer when they are large: the store has to write
// it in limited time.
const (
	maxBatchEvents = 100
	maxBatchBytes  = 4 << 20
)

// queueCommandTimeout bounds each read of the queue, and together all the commands that take the
// entries of one batch, or of one retry, off it.
const queueCommandTimeout = 5 * time.Second

// retryLeftInterval is how long entries that couldn't leave the queue wait for the next try. With
// the batch that may run in between, they are tried at least every 30 seconds.
const retryLeftInterval = 10 * time.Second

// maxLeftBytes bounds the memory for entries that couldn't leave the queue. With more, the consumer
// reads no new events until some of them have left.
const maxLeftBytes = 64 << 20

// readOldestScript returns the oldest entries of the queue KEYS[1], oldest first, and leaves them in
// it. ARGV: how many of the oldest to skip, how many to return, how many bytes they may have
// together, and the size limit of one entry. An entry over that limit is returned as its length and
// ends the batch: sending it could take longer than the client waits, on every try.
const readOldestScript = `local entries, size = {}, 0
for i = 1, tonumber(ARGV[2]) do
  local entry = redis.call('LINDEX', KEYS[1], -(ARGV[1] + i))
  if not entry then break end
  if #entry > tonumber(ARGV[4]) then
    entries[i] = #entry
    break
  end
  size = size + #entry
  if size > tonumber(ARGV[3]) then break end
  entries[i] = entry
end
return entries`

// The scripts that take entries off the queue get a depth: the entries are among that many of the
// oldest. New events are added at the other end, so an entry never gets further away, and one that
// another consumer has removed is not searched in the whole queue.

// removeScript removes entries from the queue KEYS[1] by value, one for each value, the oldest first.
// ARGV[1] is the depth, the rest are the entries. It returns the number removed.
const removeScript = `local n = 0
for i = 2, #ARGV do
  if redis.call('LPOS', KEYS[1], ARGV[i], 'RANK', -1, 'MAXLEN', ARGV[1]) then
    n = n + redis.call('LREM', KEYS[1], -1, ARGV[i])
  end
end
return n`

// removeOversizedScript removes the entries over the size limit ARGV[2] from the queue KEYS[1], down
// to the depth ARGV[1]. It returns the number removed.
const removeOversizedScript = `local n, i = 0, 1
for _ = 1, tonumber(ARGV[1]) do
  local entry = redis.call('LINDEX', KEYS[1], -i)
  if not entry then break end
  if #entry > tonumber(ARGV[2]) then
    n = n + redis.call('LREM', KEYS[1], -1, entry)
  else
    i = i + 1
  end
end
return n`

// deadLetterScript moves the entry ARGV[2] from the queue KEYS[1] to the dead-letter list KEYS[2]
// and gives that list the TTL of ARGV[3] seconds (0 = leave it as it is). ARGV[1] is the depth. It
// returns 1, or 0 when the entry is no longer in the queue. Redis doesn't undo a script that fails
// halfway, so the entry leaves the queue last: a failure never loses it, and one that is already in
// the dead-letter list isn't added again and doesn't renew the TTL. For a Redis user who may not run
// EXPIRE, a new list fails before anything is stored in it: EXPIRE on an empty list does nothing else.
const deadLetterScript = `if not redis.call('LPOS', KEYS[1], ARGV[2], 'RANK', -1, 'MAXLEN', ARGV[1]) then return 0 end
if not redis.call('LPOS', KEYS[2], ARGV[2]) then
  local ttl = tonumber(ARGV[3])
  if ttl > 0 and redis.call('LLEN', KEYS[2]) == 0 then redis.call('EXPIRE', KEYS[2], ttl) end
  redis.call('LPUSH', KEYS[2], ARGV[2])
  if ttl > 0 then redis.call('EXPIRE', KEYS[2], ttl) end
end
return redis.call('LREM', KEYS[1], -1, ARGV[2])`

// EventStore stores queued events for RedisQueueConsumer.
type EventStore interface {
	// Store stores the events and returns the indexes of those that can never be stored, and logs
	// why. Every other event is stored when it returns without an error; after an error the consumer
	// waits and sends them again, in smaller batches.
	//
	// The events come as a producer queued them, with only metadata.service checked: Store has to
	// refuse the ones that aren't valid (AuditEvent.Validate). The same event can come again at any
	// time, also twice in one call or from another consumer at the same moment: Store must keep it
	// once. A call should take a few seconds at most: it delays Shutdown, and the next try for
	// entries that couldn't leave the queue.
	Store(ctx context.Context, events []*AuditEvent) (refused []int, err error)
}

// RedisQueueConsumerConfig configures the RedisQueueConsumer.
type RedisQueueConsumerConfig struct {
	QueueKey     string        // Redis list key, stored exactly as given, never under the client's prefix (default and empty: "audit:fallback:queue")
	PollInterval time.Duration // wait before an empty queue is read again (default: 2s; 0 = default)
	// DeadLetterKey is the Redis list that receives events that can never be stored: those without
	// a valid metadata.service and those the EventStore refuses. It is stored exactly as given,
	// never under the client's prefix (default: "audit:fallback:deadletter"; empty = default).
	DeadLetterKey string
	// DeadLetterTTL is set on the whole dead-letter list with each event moved there (default: 7
	// days; 0 = default; negative = no expiry, not recommended). It limits how long dead-lettered
	// events (which may hold PII) stay only while no new event arrives: every move resets
	// it, and the list has no size cap, so a steady trickle keeps old entries. A negative value
	// sets no expiry but doesn't clear one already on the list, which still expires at its old
	// deadline.
	DeadLetterTTL time.Duration
}

// defaultPollInterval is the default RedisQueueConsumerConfig.PollInterval.
const defaultPollInterval = 2 * time.Second

// DefaultRedisQueueConsumerConfig returns a config with sensible defaults.
func DefaultRedisQueueConsumerConfig() RedisQueueConsumerConfig {
	return RedisQueueConsumerConfig{
		QueueKey:      DefaultFallbackQueueKey,
		PollInterval:  defaultPollInterval,
		DeadLetterKey: DefaultFallbackDeadLetterKey,
		DeadLetterTTL: defaultPIIRetentionTTL,
	}
}

// Validate checks the config for invalid values. It rejects invalid states, not missing
// ones: an empty QueueKey or DeadLetterKey means its default (NewRedisQueueConsumer applies
// them), and is checked as that default.
func (c *RedisQueueConsumerConfig) Validate() error {
	if c.PollInterval < 0 {
		return fmt.Errorf("redis queue consumer: poll interval must not be negative")
	}
	queueKey, deadLetterKey := c.keys()
	if deadLetterKey == queueKey {
		return fmt.Errorf("redis queue consumer: dead-letter key must differ from the queue key")
	}
	return nil
}

// keys returns the queue and dead-letter keys, an empty one replaced by its default.
func (c *RedisQueueConsumerConfig) keys() (queueKey, deadLetterKey string) {
	queueKey, deadLetterKey = c.QueueKey, c.DeadLetterKey
	if queueKey == "" {
		queueKey = DefaultFallbackQueueKey
	}
	if deadLetterKey == "" {
		deadLetterKey = DefaultFallbackDeadLetterKey
	}
	return queueKey, deadLetterKey
}

// RedisQueueConsumer is a background goroutine that stores the events of the Redis fallback queue
// (written by RedisQueueWriter) in an EventStore. An event leaves the queue only after it is stored,
// or in the dead-letter list if it can never be. A crash in between leaves it in the queue, and it is
// stored again, so several consumers can read the same queue. It needs Redis 6.0.6 or later, both
// lists on one node (no Redis Cluster), and a user with EVAL, LINDEX, LLEN, LREM, LPOS, LPUSH and
// EXPIRE.
// It is a lifecycle component (Start/Shutdown), NOT an AuditWriter.
type RedisQueueConsumer struct {
	redisClient   redis.RedisClient
	store         EventStore
	queueKey      string
	pollInterval  time.Duration
	deadLetterKey string
	deadLetterTTL time.Duration
	log           *slog.Logger

	stopCh  chan struct{}
	doneCh  chan struct{}
	running atomic.Bool
}

// NewRedisQueueConsumer creates a new queue consumer. Panics on nil dependencies and on a
// client without an unprefixed view (fail-fast): the queue and dead-letter keys are read and
// written exactly as configured, through the client's view (go-redis v0.3.0+), so they are
// the same for every service whatever its prefix (see sharedKeysClient).
func NewRedisQueueConsumer(cfg RedisQueueConsumerConfig, redisClient redis.RedisClient, store EventStore, log *slog.Logger) *RedisQueueConsumer {
	if redisClient == nil {
		panic("NewRedisQueueConsumer: redisClient cannot be nil")
	}
	if store == nil {
		panic("NewRedisQueueConsumer: store cannot be nil")
	}
	if log == nil {
		panic("NewRedisQueueConsumer: log cannot be nil")
	}

	cfg.QueueKey, cfg.DeadLetterKey = cfg.keys()
	if cfg.PollInterval == 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.DeadLetterTTL == 0 {
		cfg.DeadLetterTTL = defaultPIIRetentionTTL
	}
	if err := cfg.Validate(); err != nil {
		panic(fmt.Sprintf("NewRedisQueueConsumer: %v", err))
	}
	if cfg.DeadLetterTTL < 0 {
		log.Warn("redis queue consumer: DeadLetterTTL disabled — PII may persist indefinitely in Redis",
			"dead_letter_key", cfg.DeadLetterKey)
	}
	queueClient, err := sharedKeysClient(redisClient)
	if err != nil {
		panic(fmt.Sprintf("NewRedisQueueConsumer: %v", err))
	}

	return &RedisQueueConsumer{
		redisClient:   queueClient,
		store:         store,
		queueKey:      cfg.QueueKey,
		pollInterval:  cfg.PollInterval,
		deadLetterKey: cfg.DeadLetterKey,
		deadLetterTTL: cfg.DeadLetterTTL,
		log:           log,
	}
}

// Start launches the consumer goroutine. Returns error if already running.
func (c *RedisQueueConsumer) Start(ctx context.Context) error {
	if !c.running.CompareAndSwap(false, true) {
		return fmt.Errorf("redis queue consumer: already running")
	}

	c.stopCh = make(chan struct{})
	c.doneCh = make(chan struct{})

	go c.runLoop(ctx)

	c.log.Info("redis queue consumer started",
		"queue_key", c.queueKey,
		"poll_interval", c.pollInterval)

	return nil
}

// runLoop is the background goroutine that stores the queue's events, batch by batch. Entries that
// can't be removed or moved stay at the old end of the queue: the loop remembers them, goes on behind
// them, and tries every retryLeftInterval to take them off. After a failed read or store it waits
// instead: the next batch would fail too.
func (c *RedisQueueConsumer) runLoop(ctx context.Context) {
	defer close(c.doneCh)
	defer func() {
		if recovered := recover(); recovered != nil {
			c.log.Error("redis queue consumer: goroutine panicked",
				"panic", recovered,
				"stack", string(debug.Stack()))
		}
	}()

	var (
		consecutiveErrors int
		left              []queueEntry // stored or refused, but still in the queue
		readAt, retryAt   time.Time    // when to read the next batch, and to try left again
	)
	for {
		select {
		case <-c.stopCh:
			c.log.Info("redis queue consumer: stop signal received")
			return
		case <-ctx.Done():
			c.log.Info("redis queue consumer: context canceled")
			return
		default:
		}

		if len(left) > 0 && !time.Now().Before(retryAt) {
			left = c.retryLeft(ctx, left)
			retryAt = time.Now().Add(retryLeftInterval)
			if len(left) == 0 {
				readAt = time.Time{} // there may be entries to read again
			}
		}
		full := totalSize(left) >= maxLeftBytes
		if !full && !time.Now().Before(readAt) {
			// A smaller batch after each error: the store may be too slow for a large one.
			read, stay, err := c.drainBatch(ctx, len(left), max(1, maxBatchEvents>>consecutiveErrors))
			if ctx.Err() != nil {
				continue // ends the loop
			}
			if len(left) == 0 {
				retryAt = time.Now().Add(retryLeftInterval)
			}
			left = append(left, stay...)
			switch {
			case err != nil:
				consecutiveErrors++
				delay := calcBackoff(time.Second, 30*time.Second, consecutiveErrors-1)
				c.log.Error("redis queue consumer: batch failed, its events stay in the queue, backing off",
					"error", err,
					"consecutive_errors", consecutiveErrors,
					"backoff", delay)
				readAt = time.Now().Add(delay)
			case read == 0:
				consecutiveErrors = 0
				readAt = time.Now().Add(c.pollInterval)
			default:
				consecutiveErrors = 0
			}
		}

		next := readAt
		if len(left) > 0 && (full || retryAt.Before(readAt)) {
			next = retryAt
		}
		c.wait(ctx, time.Until(next))
	}
}

// wait returns after d, or at once when the consumer is stopped.
func (c *RedisQueueConsumer) wait(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-c.stopCh:
	case <-ctx.Done():
	case <-timer.C:
	}
}

// queueEntry is an entry read from the queue that can leave it.
type queueEntry struct {
	raw    string // empty when it is over the size limit
	size   int
	reason string // why it can't be stored; empty when it is stored
	id     string // the event ID of one for the dead-letter list
}

func totalSize(entries []queueEntry) (n int) {
	for _, entry := range entries {
		n += len(entry.raw)
	}
	return n
}

// drainBatch stores a batch of at most limit events, the oldest behind the skipped entries, and then
// takes them off the queue. It returns the number of entries read, and those that had to stay in the
// queue because they couldn't be removed or moved. After an error nothing has left the queue.
func (c *RedisQueueConsumer) drainBatch(ctx context.Context, skip, limit int) (read int, stay []queueEntry, err error) {
	replies, err := c.readOldest(ctx, skip, limit)
	if err != nil || len(replies) == 0 {
		return 0, nil, err
	}

	var (
		events  []*AuditEvent
		stored  []queueEntry // the entries of events
		refused []queueEntry // all others
	)
	for _, reply := range replies {
		raw, ok := reply.(string)
		if !ok {
			size, _ := reply.(int64)
			refused = append(refused, queueEntry{size: int(size), reason: fmt.Sprintf("over the size limit of %d bytes", maxQueuedEventSize)})
			continue
		}
		entry := queueEntry{raw: raw, size: len(raw)}
		var event FinalAuditEvent
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			entry.reason = unreadableReason(err)
			refused = append(refused, entry)
			continue
		}
		// The audit service refuses an event without a valid service too. Its reserved name is
		// kept for review as well; such an event must not be replayed: it would be refused again.
		if reason := invalidServiceReason(event.ContextData); reason != "" {
			entry.reason, entry.id = reason, event.ID.String()
			refused = append(refused, entry)
			continue
		}
		events = append(events, &event.AuditEvent)
		stored = append(stored, entry)
	}

	if len(events) > 0 {
		indexes, err := c.store.Store(ctx, events)
		if err != nil {
			return 0, nil, err
		}
		for _, i := range indexes {
			stored[i].reason, stored[i].id = "refused by the store", events[i].ID.String()
		}
	}

	stay, _, err = c.takeOff(ctx, append(stored, refused...), skip+len(replies))
	if err != nil {
		removals := 0
		for _, entry := range stay {
			if entry.id == "" {
				removals++
				continue
			}
			c.log.Error("redis queue consumer: event could not be moved to dead-letter list, it stays in the queue",
				"event_id", entry.id,
				"reason", entry.reason,
				"dead_letter_key", c.deadLetterKey,
				"error", err)
		}
		if removals > 0 {
			c.log.Error("redis queue consumer: stored events could not be removed from the queue",
				"events", removals,
				"error", err)
		}
	}
	return len(replies), stay, nil
}

// retryLeft tries again to take off the queue what couldn't leave it, and returns what still can't.
func (c *RedisQueueConsumer) retryLeft(ctx context.Context, left []queueEntry) []queueEntry {
	stay, missing, err := c.takeOff(ctx, left, len(left))
	if err != nil {
		c.log.Error("redis queue consumer: entries still can't leave the queue",
			"entries", len(stay),
			"error", err)
	}
	if missing {
		// Some had left already: another consumer took them, or Redis did what it was told but its
		// answer was lost. So the oldest entries aren't just these, and skipping as many could pass
		// over events that were never read. Start again from the oldest.
		return nil
	}
	return stay
}

// readOldest returns the oldest entries behind the skipped ones, oldest first, and leaves them in
// the queue: a string, or the length (int64) of an entry over the size limit.
func (c *RedisQueueConsumer) readOldest(ctx context.Context, skip, limit int) ([]interface{}, error) {
	ctx, cancel := context.WithTimeout(ctx, queueCommandTimeout)
	defer cancel()
	reply, err := c.redisClient.Eval(ctx, readOldestScript, []string{c.queueKey}, skip, limit, maxBatchBytes, maxQueuedEventSize)
	if err != nil {
		return nil, fmt.Errorf("read queue: %w", err)
	}
	entries, _ := reply.([]interface{}) // the noop client answers nil: an empty queue
	return entries, nil
}

// takeOff takes entries off the queue, which are among the depth oldest: it moves those with an event
// ID to the dead-letter list and removes the others, and logs each that wasn't stored. It returns the
// ones that stay after an error, with the first error, and whether some were no longer in the queue.
// It also runs when ctx has ended: the events are stored.
func (c *RedisQueueConsumer) takeOff(ctx context.Context, entries []queueEntry, depth int) (stay []queueEntry, missing bool, err error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), queueCommandTimeout)
	defer cancel()
	// eval runs a script on some of the entries and reports whether they have left the queue.
	eval := func(batch []queueEntry, script string, keys []string, args ...interface{}) (n int64, ok bool) {
		reply, evalErr := c.redisClient.Eval(ctx, script, keys, args...)
		if evalErr != nil {
			stay = append(stay, batch...)
			if err == nil {
				err = evalErr
			}
			return 0, false
		}
		n, _ = reply.(int64)
		missing = missing || n < int64(len(batch))
		return n, true
	}

	var toRemove, oversized, dead []queueEntry
	for _, entry := range entries {
		switch {
		case entry.id != "":
			dead = append(dead, entry)
		case entry.raw == "" && entry.size > 0:
			oversized = append(oversized, entry)
		default:
			toRemove = append(toRemove, entry)
		}
	}

	queue := []string{c.queueKey}
	for len(toRemove) > 0 {
		args, size := []interface{}{depth}, 0
		for _, entry := range toRemove {
			if size += entry.size; len(args) > maxBatchEvents || size > maxBatchBytes {
				break
			}
			args = append(args, entry.raw)
		}
		batch := toRemove[:len(args)-1]
		toRemove = toRemove[len(batch):]
		if _, ok := eval(batch, removeScript, queue, args...); ok {
			c.logRemoved(batch)
		}
	}
	if len(oversized) > 0 {
		if _, ok := eval(oversized, removeOversizedScript, queue, depth, maxQueuedEventSize); ok {
			c.logRemoved(oversized)
		}
	}

	var ttl int64 // whole seconds, rounded up; 0 sets none
	if c.deadLetterTTL > 0 {
		ttl = int64(1 + (c.deadLetterTTL-1)/time.Second)
	}
	for i, entry := range dead {
		moved, ok := eval(dead[i:i+1], deadLetterScript, []string{c.queueKey, c.deadLetterKey}, depth, entry.raw, ttl)
		if !ok {
			continue
		}
		log, msg := c.log.Error, "redis queue consumer: event moved to dead-letter list"
		if moved == 0 {
			log, msg = c.log.Info, "redis queue consumer: refused event had already left the queue"
		}
		log(msg, "event_id", entry.id, "reason", entry.reason, "dead_letter_key", c.deadLetterKey)
	}
	return stay, missing, err
}

// logRemoved logs the entries that were removed without being stored.
func (c *RedisQueueConsumer) logRemoved(entries []queueEntry) {
	for _, entry := range entries {
		if entry.reason != "" {
			c.log.Error("redis queue consumer: unreadable entry removed",
				"reason", entry.reason,
				"raw_length", entry.size)
		}
	}
}

// unreadableReason says why an entry isn't an event, without its values: they may be personal data.
func unreadableReason(err error) string {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntaxErr):
		return fmt.Sprintf("not an event: invalid JSON at byte %d", syntaxErr.Offset)
	case errors.As(err, &typeErr):
		return fmt.Sprintf("not an event: wrong type at byte %d", typeErr.Offset)
	default:
		return "not an event: a field has an invalid value"
	}
}

// invalidServiceReason returns why metadata.service can't be stored, or "" when it can.
func invalidServiceReason(metadata map[string]interface{}) string {
	value, ok := metadata["service"]
	if !ok {
		return "metadata.service is missing"
	}
	service, ok := value.(string)
	if !ok {
		return "metadata.service is not a string"
	}
	if err := ValidateServiceName(service); err != nil {
		return "metadata.service: " + err.Error()
	}
	return ""
}

// Shutdown stops the consumer goroutine and waits for it to exit. Idempotent. A batch that is being
// stored is finished first: that can take the store's time plus twice queueCommandTimeout.
func (c *RedisQueueConsumer) Shutdown(ctx context.Context) error {
	if !c.running.CompareAndSwap(true, false) {
		return nil
	}

	close(c.stopCh)

	select {
	case <-c.doneCh:
	case <-ctx.Done():
		c.log.Warn("redis queue consumer: shutdown context expired")
		return ctx.Err()
	}

	c.log.Info("redis queue consumer: shutdown complete")
	return nil
}
