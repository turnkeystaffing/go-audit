package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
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
// it within its time limit, or the batch would fail on every try.
const (
	maxBatchEvents = 100
	maxBatchBytes  = 4 << 20
)

// queueCommandTimeout bounds each Redis command of the consumer; all the moves to the dead-letter
// list of one batch share one.
const queueCommandTimeout = 5 * time.Second

// retryLeftInterval is how long entries that couldn't leave the queue wait for the next try. With the
// time a batch takes, it stays under 30 seconds.
const retryLeftInterval = 20 * time.Second

// readOldestScript returns the oldest entries of the queue, oldest first, and leaves them in it.
// KEYS[1] is the queue; ARGV: how many of the oldest to skip, how many to return, and how many bytes
// they may have together. One entry is returned whatever its size.
const readOldestScript = `local entries, size = {}, 0
for i = 1, tonumber(ARGV[2]) do
  local entry = redis.call('LINDEX', KEYS[1], -(ARGV[1] + i))
  if not entry then break end
  size = size + #entry
  if i > 1 and size > tonumber(ARGV[3]) then break end
  entries[i] = entry
end
return entries`

// removeScript removes the entries in ARGV from the queue KEYS[1] by value, one for each, the oldest
// first. An entry another instance has already removed is skipped. It returns the number removed.
const removeScript = `local n = 0
for i = 1, #ARGV do n = n + redis.call('LREM', KEYS[1], -1, ARGV[i]) end
return n`

// deadLetterScript moves the entry ARGV[1] from the queue KEYS[1] to the dead-letter list KEYS[2]
// and gives that list the TTL of ARGV[2] seconds (0 = leave it as it is). It returns 1, or 0 when
// another instance has already moved the entry. Redis doesn't undo a script that fails halfway, so
// the entry leaves the queue last: a failure never loses it, and one that is already in the
// dead-letter list isn't added again. The first EXPIRE fails before anything is stored if the Redis
// user may not run it.
const deadLetterScript = `if not redis.call('LPOS', KEYS[1], ARGV[1], 'RANK', -1) then return 0 end
local moved = redis.call('LPOS', KEYS[2], ARGV[1])
local ttl = tonumber(ARGV[2])
if ttl > 0 then redis.call('EXPIRE', KEYS[2], ttl) end
if not moved then redis.call('LPUSH', KEYS[2], ARGV[1]) end
if ttl > 0 then redis.call('EXPIRE', KEYS[2], ttl) end
return redis.call('LREM', KEYS[1], -1, ARGV[1])`

// EventStore stores queued events for RedisQueueConsumer.
type EventStore interface {
	// Store stores the events and returns the indexes of those that can never be stored, and
	// logs why; every other event is stored when it returns without an error. After an error the
	// consumer sends the same events again, also those that were stored: Store must skip an event
	// it already has. It must return in limited time.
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
// stored again, so several consumers can read the same queue. The Redis user needs EVAL, LINDEX,
// LREM, LPOS, LPUSH and EXPIRE; both lists must be on one Redis node (no Redis Cluster).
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
// can't be removed or moved stay at the old end of the queue; the loop skips them, goes on behind
// them, and tries them again every retryLeftInterval. A failed read or store stops it for a while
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
		skip              int       // entries left at the old end of the queue
		retryAt           time.Time // when the oldest of them are tried again
		endReached        bool      // since they were last all tried again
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

		from, retry := skip, skip > 0 && !time.Now().Before(retryAt)
		if retry {
			from = 0
		}
		read, left, err := c.drainBatch(ctx, from)
		if ctx.Err() != nil {
			continue // ends the loop
		}
		if err != nil {
			consecutiveErrors++
			delay := calcBackoff(time.Second, 30*time.Second, consecutiveErrors-1)
			c.log.Error("redis queue consumer: batch failed, its events stay in the queue, backing off",
				"error", err,
				"consecutive_errors", consecutiveErrors,
				"backoff", delay)
			c.wait(ctx, delay)
			continue
		}
		consecutiveErrors = 0

		if read == 0 {
			endReached = true
		}
		if retry || skip == 0 {
			retryAt = time.Now().Add(retryLeftInterval)
		}
		if !retry {
			skip += left
		} else if endReached {
			// Try all of them again. Until the end was reached the loop goes on where it was: with
			// a slow store it might never get there otherwise.
			skip, endReached = left, false
		}
		if read == 0 {
			delay := c.pollInterval
			if skip > 0 {
				delay = min(delay, time.Until(retryAt))
			}
			c.wait(ctx, delay)
		}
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

// badEntry is a queue entry that can never be stored, and why. An unreadable one has no event ID.
type badEntry struct{ raw, id, reason string }

// drainBatch stores a batch of the oldest events behind the skipped ones and then removes them from
// the queue. It returns the number of entries read, and how many of them are left in the queue
// because they couldn't be removed or moved. After an error nothing has left the queue.
func (c *RedisQueueConsumer) drainBatch(ctx context.Context, skip int) (read, left int, err error) {
	entries, err := c.readOldest(ctx, skip)
	if err != nil || len(entries) == 0 {
		return 0, 0, err
	}

	var (
		events     []*AuditEvent
		done       []string // the entries of events
		unreadable []badEntry
		dead       []badEntry
	)
	for _, raw := range entries {
		// Checked before json.Unmarshal, to bound its memory.
		if len(raw) > maxQueuedEventSize {
			reason := fmt.Sprintf("over the size limit of %d bytes", maxQueuedEventSize)
			unreadable = append(unreadable, badEntry{raw: raw, reason: reason})
			continue
		}
		var event FinalAuditEvent
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			unreadable = append(unreadable, badEntry{raw: raw, reason: "not an event: " + err.Error()})
			continue
		}
		// The audit service refuses an event without a valid service too. Its reserved name is
		// kept for review as well; such an event must not be replayed: it would be refused again.
		if reason := invalidServiceReason(event.ContextData); reason != "" {
			dead = append(dead, badEntry{raw, event.ID.String(), reason})
			continue
		}
		events = append(events, &event.AuditEvent)
		done = append(done, raw)
	}

	if len(events) > 0 {
		refused, err := c.store.Store(ctx, events)
		if err != nil {
			return 0, 0, err
		}
		slices.Sort(refused)
		for _, i := range slices.Backward(refused) {
			dead = append(dead, badEntry{done[i], events[i].ID.String(), "refused by the store"})
			done = slices.Delete(done, i, i+1)
		}
	}

	left = c.remove(ctx, done, unreadable) + c.deadLetter(ctx, dead)
	return len(entries), left, nil
}

// readOldest returns the oldest entries behind the skipped ones, oldest first, and leaves them in
// the queue.
func (c *RedisQueueConsumer) readOldest(ctx context.Context, skip int) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, queueCommandTimeout)
	defer cancel()
	reply, err := c.redisClient.Eval(ctx, readOldestScript, []string{c.queueKey}, skip, maxBatchEvents, maxBatchBytes)
	if err != nil {
		return nil, fmt.Errorf("read queue: %w", err)
	}
	values, _ := reply.([]interface{}) // the noop client answers nil: an empty queue
	entries := make([]string, len(values))
	for i, value := range values {
		entries[i], _ = value.(string)
	}
	return entries, nil
}

// remove removes the entries of stored events and the unreadable ones from the queue by value, and
// logs the unreadable ones. It returns how many are left: all of them after an error. It also runs
// when ctx has ended: the events are stored.
func (c *RedisQueueConsumer) remove(ctx context.Context, stored []string, unreadable []badEntry) (left int) {
	args := make([]interface{}, 0, len(stored)+len(unreadable))
	for _, raw := range stored {
		args = append(args, raw)
	}
	for _, entry := range unreadable {
		args = append(args, entry.raw)
	}
	if len(args) == 0 {
		return 0
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), queueCommandTimeout)
	defer cancel()
	if _, err := c.redisClient.Eval(ctx, removeScript, []string{c.queueKey}, args...); err != nil {
		c.log.Error("redis queue consumer: stored events could not be removed from the queue",
			"events", len(stored),
			"unreadable_entries", len(unreadable),
			"error", err)
		return len(args)
	}
	for _, entry := range unreadable {
		c.log.Error("redis queue consumer: unreadable entry removed",
			"reason", entry.reason,
			"raw_length", len(entry.raw))
	}
	return 0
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

// deadLetter moves events to the dead-letter list and logs each at error level. It returns how many
// are left in the queue because the move failed. It also runs when ctx has ended, as remove does.
func (c *RedisQueueConsumer) deadLetter(ctx context.Context, events []badEntry) (left int) {
	var ttl int64 // whole seconds, rounded up; 0 sets none
	if c.deadLetterTTL > 0 {
		ttl = int64(1 + (c.deadLetterTTL-1)/time.Second)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), queueCommandTimeout)
	defer cancel()
	for _, event := range events {
		moved, err := c.redisClient.Eval(ctx, deadLetterScript, []string{c.queueKey, c.deadLetterKey}, event.raw, ttl)
		if err != nil {
			left++
			c.log.Error("redis queue consumer: event could not be moved to dead-letter list, it stays in the queue",
				"event_id", event.id,
				"reason", event.reason,
				"dead_letter_key", c.deadLetterKey,
				"error", err)
			continue
		}
		if moved != int64(1) {
			continue // another instance moved and logged it
		}
		c.log.Error("redis queue consumer: event moved to dead-letter list",
			"event_id", event.id,
			"reason", event.reason,
			"dead_letter_key", c.deadLetterKey)
	}
	return left
}

// Shutdown stops the consumer goroutine and waits for it to exit. Idempotent.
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
