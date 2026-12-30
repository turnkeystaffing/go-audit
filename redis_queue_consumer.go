package audit

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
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

// queueCommandTimeout is the deadline of each read of the queue, and of all the commands together that
// take the entries of one batch off it. A client without ContextTimeoutEnabled (the default) still
// waits for a command that has started until its own read timeout.
const queueCommandTimeout = 5 * time.Second

// retryInterval is how long entries that couldn't leave the queue wait before the consumer starts
// again from the oldest entry. With the batch that may run in between, they are tried at least every
// 30 seconds.
const retryInterval = 10 * time.Second

// maxStuck is how many entries that couldn't leave the queue the consumer remembers: about 10 MB. A
// queue has at most 10,000 entries by default (RedisQueueWriterConfig.MaxQueueSize).
const maxStuck = 100_000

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
// ARGV[1] is the depth, the rest are the entries. It returns which of them it removed (0 = the first).
const removeScript = `local removed = {}
for i = 2, #ARGV do
  if redis.call('LPOS', KEYS[1], ARGV[i], 'RANK', -1, 'MAXLEN', ARGV[1]) then
    redis.call('LREM', KEYS[1], -1, ARGV[i])
    removed[#removed + 1] = i - 2
  end
end
return removed`

// removeOversizedScript removes the oldest entry over the size limit ARGV[2] from the queue KEYS[1],
// searching down to the depth ARGV[1]. It returns the size of the entry, or 0 without one. A batch has
// at most one: with more removed, a lost answer could hide one that wasn't read yet.
const removeOversizedScript = `for i = 1, tonumber(ARGV[1]) do
  local entry = redis.call('LINDEX', KEYS[1], -i)
  if not entry then break end
  if #entry > tonumber(ARGV[2]) then
    redis.call('LREM', KEYS[1], -1, entry)
    return #entry
  end
end
return 0`

// deadLetterScript moves the entry ARGV[2] from the queue KEYS[1] to the dead-letter list KEYS[2]
// and gives that list the TTL of ARGV[3] seconds (0 = leave it as it is). ARGV[1] is the depth. It
// returns 1, or 0 when the entry is no longer in the queue. Redis doesn't undo a script that fails
// halfway, so the entry leaves the queue last: a failure never loses it, and one that is already in
// the dead-letter list isn't added again and doesn't renew the TTL. That list is searched down to its
// newest 100,000 entries: far more than can be added while one waits for the next try, and limited
// because Redis does nothing else meanwhile.
//
// A Redis user who may not run EXPIRE stores nothing there that would stay forever: for a new list,
// EXPIRE runs once before anything is in it, when it does nothing else than fail; from a list that has
// entries, and so its TTL, the script takes the entry out again.
const deadLetterScript = `if not redis.call('LPOS', KEYS[1], ARGV[2], 'RANK', -1, 'MAXLEN', ARGV[1]) then return 0 end
if not redis.call('LPOS', KEYS[2], ARGV[2], 'MAXLEN', 100000) then
  local ttl = tonumber(ARGV[3])
  if ttl > 0 and not redis.call('LINDEX', KEYS[2], 0) then redis.call('EXPIRE', KEYS[2], ttl) end
  redis.call('LPUSH', KEYS[2], ARGV[2])
  if ttl > 0 then
    local set = redis.pcall('EXPIRE', KEYS[2], ttl)
    if type(set) == 'table' and set.err then
      redis.call('LREM', KEYS[2], 1, ARGV[2])
      return set
    end
  end
end
return redis.call('LREM', KEYS[1], -1, ARGV[2])`

// EventStore stores queued events for RedisQueueConsumer.
type EventStore interface {
	// Store stores the events and returns the indexes of those that can never be stored, and logs
	// why. Every other event is stored when it returns without an error; after an error the consumer
	// waits and sends them again, in smaller batches.
	//
	// The events come as a producer queued them, with only metadata.service checked: Store has to
	// refuse the ones that aren't valid (AuditEvent.Validate). An event with the same ID can come
	// again at any time, also twice in one call or from another consumer at the same moment: Store
	// must keep it once. ctx has no deadline, and a call should take a few seconds at most: it delays
	// Shutdown, and the next try for entries that couldn't leave the queue.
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
// stored again, so several consumers can read the same queue. An entry that isn't an event or is over
// the size limit is deleted, with an error in the log. It needs Redis 6.0.6 or later, both lists on
// one node (no Redis Cluster), and a user with EVAL, LINDEX, LREM, LPOS, LPUSH and EXPIRE.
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
// can't be removed or moved stay at the old end of the queue: the loop goes on behind them, and starts
// again from the oldest every retryInterval. After a failed read or store it waits instead: the next
// batch would fail too. Only the entries behind it that were handled before still get their try.
func (c *RedisQueueConsumer) runLoop(ctx context.Context) {
	defer close(c.doneCh)
	defer func() {
		if recovered := recover(); recovered != nil {
			c.log.Error("redis queue consumer: goroutine panicked",
				"panic", recovered,
				"stack", string(debug.Stack()))
		}
	}()

	walk, consecutiveErrors := newQueueWalk(), 0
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

		if walk.progress && walk.storeErr == nil && walk.untilRetry() <= 0 {
			c.startAgain(walk)
		}
		err := c.drainBatch(ctx, walk)
		if ctx.Err() != nil {
			continue // ends the loop
		}
		if walk.storeErr != nil {
			if err == nil && walk.toFind > 0 {
				continue
			}
			err = errors.Join(walk.storeErr, err)
		} else if walk.progress {
			consecutiveErrors = 0
		}
		var delay time.Duration
		switch {
		case err != nil:
			consecutiveErrors++
			delay = calcBackoff(time.Second, 30*time.Second, consecutiveErrors-1)
			if walk.anyStuck {
				delay = min(delay, retryInterval)
			}
			c.log.Error("redis queue consumer: batch failed, its events stay in the queue, backing off",
				"error", err,
				"consecutive_errors", consecutiveErrors,
				"backoff", delay)
			c.startAgain(walk)
		case walk.atEnd:
			delay = min(c.pollInterval, walk.untilRetry())
		}
		c.wait(ctx, delay)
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

// startAgain makes the walk go on from the oldest entry, and logs what it couldn't take off the
// queue although it tried before.
func (c *RedisQueueConsumer) startAgain(walk *queueWalk) {
	if walk.failedAgain > 0 {
		c.log.Error("redis queue consumer: entries still can't leave the queue",
			"entries", walk.failedAgain,
			"error", walk.failure)
	}
	walk.startAgain()
}

// fingerprint identifies an entry of the queue by its value.
type fingerprint [sha256.Size]byte

// queueEntry is an entry read from the queue that can leave it.
type queueEntry struct {
	raw       string
	key       fingerprint
	oversized bool   // over the size limit: raw and key are not known
	reason    string // why it can't be stored; empty when it is stored
	id        string // the event ID of one for the dead-letter list
	again     bool   // it was handled before, but couldn't leave the queue
}

func newQueueEntry(raw string) queueEntry {
	return queueEntry{raw: raw, key: sha256.Sum256([]byte(raw))}
}

// stuckEntry is what the consumer remembers of an entry that couldn't leave the queue.
type stuckEntry struct {
	reason, id string // as in queueEntry
	walk       int    // the last walk that found it
}

// queueWalk is the consumer's way over the queue, from the oldest entry to the newest and then again
// from the oldest. It never relies on how many entries are stuck at the old end: another consumer can
// remove some at any time, and an answer from Redis can be lost. An entry passed over because of that
// is found by the next walk. What was handled before is known by its fingerprint, so it is not stored
// again; an entry that was forgotten is, and the store keeps it once.
type queueWalk struct {
	stuck    map[fingerprint]stuckEntry // stored, refused or unreadable, but still in the queue
	number   int                        // of this walk
	toFind   int                        // how many of stuck it hasn't found yet
	anyStuck bool                       // this walk or the last one had entries that couldn't leave the queue

	depth      int       // entries behind it that stayed in the queue
	stuckSince time.Time // when the first of them stayed
	atEnd      bool      // the last read found nothing more
	progress   bool      // it has reached the end or stored new events: without that it doesn't start again
	storeErr   error     // the store failed: this walk stores nothing more

	failedAgain int   // entries that couldn't leave the queue again
	failure     error // the last reason

	readLimit  int // how many entries to read at once
	slowDepth  int // where the last read failed: up to there readLimit doesn't grow
	storeLimit int // how many new events to store at once
}

func newQueueWalk() *queueWalk {
	return &queueWalk{stuck: map[fingerprint]stuckEntry{}, readLimit: maxBatchEvents, storeLimit: maxBatchEvents}
}

func (w *queueWalk) startAgain() {
	w.number++
	w.toFind = len(w.stuck)
	w.anyStuck = w.toFind > 0
	w.depth, w.atEnd, w.progress, w.storeErr = 0, false, false, nil
	w.failedAgain, w.failure = 0, nil
}

// reachEnd forgets the entries that this walk didn't find: they have left the queue.
func (w *queueWalk) reachEnd() {
	w.atEnd, w.progress, w.slowDepth = true, true, 0
	w.forgetNotFound()
}

func (w *queueWalk) forgetNotFound() {
	for key, entry := range w.stuck {
		if entry.walk != w.number {
			delete(w.stuck, key)
		}
	}
	w.toFind = 0
}

// untilRetry returns the time until the entries that stayed in the queue are to be tried again.
func (w *queueWalk) untilRetry() time.Duration {
	if w.depth == 0 {
		return math.MaxInt64 // there are none
	}
	return time.Until(w.stuckSince.Add(retryInterval))
}

// goBehind makes the walk go on behind n entries that stay in the queue.
func (w *queueWalk) goBehind(n int) {
	if w.depth == 0 {
		w.stuckSince = time.Now()
	}
	w.depth += n
}

// stay records that an entry couldn't leave the queue.
func (w *queueWalk) stay(entry queueEntry, err error) {
	w.goBehind(1)
	w.anyStuck = true
	if entry.again {
		w.failedAgain++
		w.failure = err
	}
	if entry.oversized {
		return
	}
	if len(w.stuck) >= maxStuck {
		w.forgetNotFound()
	}
	if len(w.stuck) < maxStuck {
		w.stuck[entry.key] = stuckEntry{reason: entry.reason, id: entry.id, walk: w.number}
	}
}

// left records that an entry is no longer in the queue.
func (w *queueWalk) left(entry queueEntry) { delete(w.stuck, entry.key) }

// read turns an answer of readOldest into an entry, and returns its event if that has to be stored.
func (w *queueWalk) read(reply interface{}) (queueEntry, *AuditEvent) {
	raw, ok := reply.(string)
	if !ok {
		return queueEntry{oversized: true}, nil
	}
	entry := newQueueEntry(raw)
	if known, ok := w.stuck[entry.key]; ok {
		if known.walk != w.number {
			known.walk = w.number
			w.stuck[entry.key] = known
			w.toFind--
		}
		entry.reason, entry.id, entry.again = known.reason, known.id, true
		return entry, nil
	}
	var event FinalAuditEvent
	if err := json.Unmarshal([]byte(raw), &event); err != nil {
		entry.reason = unreadableReason(err)
		return entry, nil
	}
	// The audit service refuses an event without a valid service too. Its reserved name is kept for
	// review as well; such an event must not be replayed: it would be refused again.
	if reason := invalidServiceReason(event.ContextData); reason != "" {
		entry.reason, entry.id = reason, event.ID.String()
		return entry, nil
	}
	return entry, &event.AuditEvent
}

// fewer is the next batch size after an error: the store, or the connection to Redis, may be too slow
// for a large batch.
func fewer(limit int) int { return max(1, limit/2) }

// more is the next batch size after a success. It grows slowly, so a slow store doesn't fail every
// second time, and is back at the maximum after some 20 batches.
func more(limit int) int { return min(maxBatchEvents, limit+1+limit/4) }

// drainBatch reads the next batch of the walk, stores its new events, and takes off the queue
// everything that is stored, refused or unreadable. When the store fails, or has failed in this walk,
// the new events stay in the queue. It returns the error of the read.
func (c *RedisQueueConsumer) drainBatch(ctx context.Context, walk *queueWalk) error {
	replies, err := c.readOldest(ctx, walk.depth, walk.readLimit)
	if err != nil {
		walk.readLimit, walk.slowDepth = fewer(walk.readLimit), walk.depth
		return err
	}
	if walk.depth >= walk.slowDepth {
		walk.readLimit, walk.slowDepth = more(walk.readLimit), 0
	}
	if len(replies) == 0 {
		walk.reachEnd()
		return nil
	}
	walk.atEnd = false // new entries may have come since

	var (
		events []*AuditEvent
		stored []queueEntry // the entries of events
		others []queueEntry
	)
	for _, reply := range replies {
		entry, event := walk.read(reply)
		if event == nil {
			others = append(others, entry)
			continue
		}
		if walk.storeErr == nil && len(events) == walk.storeLimit {
			break // the rest is read again
		}
		events, stored = append(events, event), append(stored, entry)
	}
	depth := walk.depth + len(stored) + len(others)

	if len(events) > 0 && !c.storeEvents(ctx, walk, events, stored) {
		walk.goBehind(len(stored))
		stored = nil
	}
	c.takeOff(ctx, walk, append(stored, others...), depth)
	return nil
}

// storeEvents stores the events and marks the entries of those that can never be stored. It returns
// false when they aren't stored.
func (c *RedisQueueConsumer) storeEvents(ctx context.Context, walk *queueWalk, events []*AuditEvent, entries []queueEntry) bool {
	if walk.storeErr != nil {
		return false
	}
	refused, err := c.store.Store(ctx, events)
	if err != nil {
		walk.storeErr, walk.storeLimit = err, fewer(walk.storeLimit)
		return false
	}
	walk.progress, walk.storeLimit = true, more(walk.storeLimit)
	for _, i := range refused {
		entries[i].reason, entries[i].id = "refused by the store", events[i].ID.String()
	}
	return true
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
// ID to the dead-letter list and removes the others. It logs each that wasn't stored, and tells the
// walk which have left and which stay after an error. It also runs when ctx has ended: the events are
// stored.
func (c *RedisQueueConsumer) takeOff(ctx context.Context, walk *queueWalk, entries []queueEntry, depth int) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), queueCommandTimeout)
	defer cancel()

	var remove, dead []queueEntry
	for _, entry := range entries {
		switch {
		case entry.oversized: // at most one: it ends the batch
			c.removeOversized(ctx, walk, entry, depth)
		case entry.id != "":
			dead = append(dead, entry)
		default:
			remove = append(remove, entry)
		}
	}
	c.removeEntries(ctx, walk, remove, depth)
	c.moveToDeadLetters(ctx, walk, dead, depth)
}

func (c *RedisQueueConsumer) removeEntries(ctx context.Context, walk *queueWalk, entries []queueEntry, depth int) {
	if len(entries) == 0 {
		return
	}
	args := []interface{}{depth}
	for _, entry := range entries {
		args = append(args, entry.raw)
	}
	reply, err := c.redisClient.Eval(ctx, removeScript, []string{c.queueKey}, args...)
	if err != nil {
		stored, unreadable := 0, 0
		for _, entry := range entries {
			walk.stay(entry, err)
			switch {
			case entry.again: // logged for the whole walk
			case entry.reason == "":
				stored++
			default:
				unreadable++
			}
		}
		if stored > 0 {
			c.log.Error("redis queue consumer: stored events could not be removed from the queue",
				"events", stored,
				"error", err)
		}
		if unreadable > 0 {
			c.logUnreadableStay(unreadable, err)
		}
		return
	}
	removed := map[int64]bool{}
	indexes, _ := reply.([]interface{})
	for _, index := range indexes {
		i, _ := index.(int64)
		removed[i] = true
	}
	for i, entry := range entries {
		walk.left(entry)
		if entry.reason != "" {
			c.logUnreadableLeft(removed[int64(i)], entry.reason, len(entry.raw))
		}
	}
}

func (c *RedisQueueConsumer) removeOversized(ctx context.Context, walk *queueWalk, entry queueEntry, depth int) {
	reply, err := c.redisClient.Eval(ctx, removeOversizedScript, []string{c.queueKey}, depth, maxQueuedEventSize)
	if err != nil {
		walk.stay(entry, err)
		c.logUnreadableStay(1, err)
		return
	}
	size, _ := reply.(int64)
	c.logUnreadableLeft(size > 0, fmt.Sprintf("over the size limit of %d bytes", maxQueuedEventSize), int(size))
}

func (c *RedisQueueConsumer) moveToDeadLetters(ctx context.Context, walk *queueWalk, entries []queueEntry, depth int) {
	var ttl int64 // whole seconds, rounded up; 0 sets none
	if c.deadLetterTTL > 0 {
		ttl = int64(1 + (c.deadLetterTTL-1)/time.Second)
	}
	for _, entry := range entries {
		attrs := []any{"event_id", entry.id, "reason", entry.reason, "dead_letter_key", c.deadLetterKey}
		moved, err := c.redisClient.Eval(ctx, deadLetterScript, []string{c.queueKey, c.deadLetterKey}, depth, entry.raw, ttl)
		switch {
		case err != nil:
			walk.stay(entry, err)
			if !entry.again {
				c.log.Error("redis queue consumer: event could not be moved to dead-letter list, it stays in the queue", append(attrs, "error", err)...)
			}
			continue
		case moved == int64(0): // by another consumer, or by this one, but the answer was lost
			c.log.Error("redis queue consumer: refused event had already left the queue", attrs...)
		default:
			c.log.Error("redis queue consumer: event moved to dead-letter list", attrs...)
		}
		walk.left(entry)
	}
}

// logUnreadableLeft logs an unreadable entry that this command removed, or that had left before:
// another consumer removed it, or this one did, but the answer was lost.
func (c *RedisQueueConsumer) logUnreadableLeft(removed bool, reason string, size int) {
	msg := "redis queue consumer: unreadable entry removed"
	if !removed {
		msg = "redis queue consumer: unreadable entry had already left the queue"
	}
	c.log.Error(msg, "reason", reason, "raw_length", size)
}

func (c *RedisQueueConsumer) logUnreadableStay(entries int, err error) {
	c.log.Error("redis queue consumer: unreadable entries could not be removed from the queue", "entries", entries, "error", err)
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
// stored is finished first: that can take the store's time plus twice queueCommandTimeout, and longer
// with a client that doesn't end a command at its deadline (see queueCommandTimeout).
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
