package audit

import (
	"context"
	"crypto/sha256"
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

// slowBatchBytes is the size from which a batch that couldn't be taken off the queue in time may just
// be too large to send, so the next try is smaller. With less, it is Redis that doesn't answer.
const slowBatchBytes = 64 << 10

// queueCommandTimeout is the deadline of each read of the queue, and of all the commands together that
// take the entries of one batch off it. A client without ContextTimeoutEnabled (the default) still
// waits for a command that has started until its own read timeout.
const queueCommandTimeout = 5 * time.Second

// Entries that couldn't leave the queue are tried again every retryInterval, or as soon as all of them
// have been tried when that takes longer. When there are new events to store too, each gets turnLength
// before the other goes on.
const (
	retryInterval = 10 * time.Second
	turnLength    = 5 * time.Second
)

// hashFunction identifies an entry that is too large to be sent, together with its length. It reads
// only both ends: hashing 512 MB could take longer than the client waits.
const hashFunction = `local function hash(entry) return redis.sha1hex(string.sub(entry, 1, 65536) .. string.sub(entry, -65536)) end
`

// readOldestScript returns the oldest entries of the queue KEYS[1], oldest first, and leaves them in
// it. ARGV: how many of the oldest to skip, how many to return, how many bytes they may have
// together, and the size limit of one entry. An entry over that limit is a batch of its own, returned
// as its length and hash: sending it could take longer than the client waits, on every try.
const readOldestScript = hashFunction + `local entries, size = {}, 0
for i = 1, tonumber(ARGV[2]) do
  local entry = redis.call('LINDEX', KEYS[1], -(ARGV[1] + i))
  if not entry then break end
  if #entry > tonumber(ARGV[4]) then
    if i == 1 then entries[1] = {#entry, hash(entry)} end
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

// removeOversizedScript removes the entry of ARGV[2] bytes with the hash ARGV[3] from the queue KEYS[1],
// down to the depth ARGV[1]. It returns 1, or 0 without such an entry: when the client sends it again
// after a lost answer, it removes nothing else than a second such entry.
const removeOversizedScript = hashFunction + `for i = tonumber(ARGV[1]), 1, -1 do
  local entry = redis.call('LINDEX', KEYS[1], -i)
  if entry and #entry == tonumber(ARGV[2]) and hash(entry) == ARGV[3] then
    return redis.call('LREM', KEYS[1], -1, entry)
  end
end
return 0`

// deadLetterScript moves entries from the queue KEYS[1] to the dead-letter list KEYS[2], the oldest
// first, and gives that list the TTL of ARGV[2] seconds (0 = leave it as it is). ARGV[1] is the depth,
// the entries follow. It returns which of them it moved (0 = the first); the others are no longer in
// the queue.
//
// Redis doesn't undo a script that fails halfway, so it first asks whether the Redis user may run all
// the commands: otherwise an entry could stay in both lists, or without an expiry. An entry that is
// already among the newest 10,000 of the dead-letter list isn't added again: a producer can queue an
// event twice when it doesn't get Redis's answer.
const deadLetterScript = `local ttl, moved = tonumber(ARGV[2]), {}
if not (redis.acl_check_cmd('LPUSH', KEYS[2], '') and redis.acl_check_cmd('LREM', KEYS[1], -1, '')
  and (ttl == 0 or redis.acl_check_cmd('EXPIRE', KEYS[2], ttl))) then
  return redis.error_reply('NOPERM no permission to run lpush, lrem or expire')
end
for i = 3, #ARGV do
  if redis.call('LPOS', KEYS[1], ARGV[i], 'RANK', -1, 'MAXLEN', ARGV[1]) then
    if not redis.call('LPOS', KEYS[2], ARGV[i], 'MAXLEN', 10000) then redis.call('LPUSH', KEYS[2], ARGV[i]) end
    redis.call('LREM', KEYS[1], -1, ARGV[i])
    moved[#moved + 1] = i - 3
  end
end
if ttl > 0 and #moved > 0 then redis.call('EXPIRE', KEYS[2], ttl) end
return moved`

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
// the size limit is deleted, with an error in the log. It needs Redis 7.0 or later, both lists on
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
// can't be removed or moved stay at the old end of the queue: the loop goes on behind them, and tries
// them again every retryInterval, also while the store fails. After a failed read or store it waits
// before it stores anything more: the next batch would fail too.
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
		queue             = newQueueState()
		consecutiveErrors int
		storeAt           time.Time // when to store the next batch
		retrying          bool      // whose turn it is when there is both to do
		turnEnds          time.Time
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

		now := time.Now()
		canStore, canRetry := !now.Before(storeAt), queue.reach > 0 && !now.Before(queue.retryAt)
		if !canStore || !canRetry {
			retrying, turnEnds = canRetry, now // the other one is next, as soon as it can
		} else if !now.Before(turnEnds) {
			retrying, turnEnds = !retrying, now.Add(turnLength)
		}
		if retrying {
			if c.retryBatch(ctx, queue) {
				storeAt = time.Time{} // it found an entry to store
			}
			continue
		}
		if canStore {
			found, err := c.storeBatch(ctx, queue)
			if ctx.Err() != nil {
				continue // ends the loop
			}
			switch {
			case err != nil:
				consecutiveErrors++
				delay := calcBackoff(time.Second, 30*time.Second, consecutiveErrors-1)
				c.log.Error("redis queue consumer: batch failed, its events stay in the queue, backing off",
					"error", err,
					"consecutive_errors", consecutiveErrors,
					"backoff", delay)
				storeAt = time.Now().Add(delay)
			case !found:
				consecutiveErrors = 0
				storeAt = time.Now().Add(c.pollInterval)
			default:
				consecutiveErrors = 0
			}
		}

		next := storeAt
		if queue.reach > 0 && queue.retryAt.Before(next) {
			next = queue.retryAt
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

// fingerprint identifies an entry of the queue by its value.
type fingerprint [sha256.Size]byte

// queueEntry is an entry read from the queue.
type queueEntry struct {
	raw    string // empty when it is over the size limit
	size   int
	hash   string // only of one over the size limit
	key    fingerprint
	reason string // why it can't be stored; empty when it is stored
	id     string // the event ID of one for the dead-letter list
	known  bool   // it was handled before, but couldn't leave the queue
	gone   bool   // it is no longer in the queue
}

// stuckEntry is what the consumer remembers of an entry that couldn't leave the queue.
type stuckEntry struct {
	reason, id string // as in queueEntry
	pass       int    // the last pass over the stuck entries that found it
}

// queueState is what the consumer knows about the queue. Two cursors go over it from the oldest entry
// to the newest: next stores new events, and retry goes over the entries that are stuck, again and
// again. Each keeps its place, so neither can hold the other up.
//
// A place is a number of older entries, and that is never certain: another consumer can remove some at
// any time, and an answer from Redis can be lost. So what is stored is known by its fingerprint, not
// by its place, and when the retry cursor finds an entry that isn't known, next goes back to it.
type queueState struct {
	stuck map[fingerprint]stuckEntry // stored, refused or unreadable, but still in the queue

	next       int // how many entries are older than the next one to store
	storeLimit int // how many to read and store at once

	retry      int // how many entries are older than the next one to try again
	retryLimit int // how many to try at once
	retryAt    time.Time
	readErrors int // how many reads of the retry cursor have failed in a row

	reach int // no stuck entry has this many older ones, or more

	// A pass is one way of the retry cursor over the stuck entries.
	passing bool
	pass    int // its number
	started time.Time
	end     int // what reach was at its start: entries that get stuck meanwhile are for the next one
	found   int // what reach is, going by the entries it has found
	failed  int // how many still couldn't leave the queue
	// slowLimit is the smallest limit after a batch that took too long. The next pass starts with it:
	// the batches behind that one may have made the limit grow again.
	slowLimit int
	failure   error // the last reason
}

func newQueueState() *queueState {
	return &queueState{stuck: map[fingerprint]stuckEntry{}, storeLimit: maxBatchEvents, retryLimit: maxBatchEvents, slowLimit: maxBatchEvents}
}

// entry turns an answer of readOldest into an entry.
func (q *queueState) entry(reply interface{}) *queueEntry {
	entry := &queueEntry{}
	if raw, ok := reply.(string); ok {
		entry.raw, entry.size, entry.key = raw, len(raw), sha256.Sum256([]byte(raw))
	} else if oversized, ok := reply.([]interface{}); ok && len(oversized) == 2 {
		size, _ := oversized[0].(int64)
		entry.size = int(size)
		entry.hash, _ = oversized[1].(string)
		entry.key = sha256.Sum256(fmt.Appendf(nil, "%d %s", size, entry.hash))
		entry.reason = fmt.Sprintf("over the size limit of %d bytes", maxQueuedEventSize)
	}
	if known, ok := q.stuck[entry.key]; ok {
		entry.known, entry.reason, entry.id = true, known.reason, known.id
	}
	return entry
}

// goBehind moves a cursor behind the entry that was read there. One that is gone moves the places
// behind it up by one instead.
func (q *queueState) goBehind(cursor *int, entry *queueEntry) {
	if !entry.gone {
		*cursor++
		return
	}
	for _, place := range []*int{&q.next, &q.retry, &q.reach, &q.end, &q.found} {
		if *place > *cursor {
			*place--
		}
	}
}

// remember keeps an entry that has been handled but couldn't leave the queue, or forgets one that has.
func (q *queueState) remember(entry *queueEntry) {
	if entry.gone {
		delete(q.stuck, entry.key)
		return
	}
	q.stuck[entry.key] = stuckEntry{reason: entry.reason, id: entry.id, pass: q.pass}
}

func (q *queueState) startPass() {
	q.passing, q.started, q.end = true, time.Now(), q.reach
	q.pass++
	q.retry, q.found, q.failed, q.failure = 0, 0, 0, nil
	q.retryLimit, q.slowLimit = min(q.retryLimit, q.slowLimit), maxBatchEvents
}

// endPass ends a pass. It forgets the entries that neither this pass nor the last one found: they have
// left the queue. One pass alone can miss an entry: when an answer was lost, it has moved up.
func (q *queueState) endPass() {
	for key, entry := range q.stuck {
		if entry.pass < q.pass-1 {
			delete(q.stuck, key)
		}
	}
	if q.reach <= q.end { // nothing got stuck meanwhile
		q.reach = max(q.found, q.next)
	}
	q.passing, q.retryAt = false, q.started.Add(retryInterval)
}

// fewer is the next batch size after an error: the store, or the connection to Redis, may be too slow
// for a large batch.
func fewer(limit int) int { return max(1, limit/2) }

// more is the next batch size after a success. It grows slowly, so a slow store doesn't fail every
// second time, and is back at the maximum after some 20 batches.
func more(limit int) int { return min(maxBatchEvents, limit+1+limit/4) }

// storeBatch reads the next batch, stores its events, and takes off the queue what is stored, refused
// or unreadable. It returns false when there was nothing to read. After an error the whole batch is
// still in the queue, and is the next one again.
func (c *RedisQueueConsumer) storeBatch(ctx context.Context, q *queueState) (found bool, err error) {
	entries, err := c.readBatch(ctx, q, q.next, maxBatchEvents, &q.storeLimit)
	if err == nil && len(entries) == 0 && q.next == 0 {
		clear(q.stuck) // the queue is empty: another consumer has taken them
	}
	if err != nil || len(entries) == 0 {
		return false, err
	}

	var (
		events  []*AuditEvent
		stored  []*queueEntry // the entries of events
		handled []*queueEntry
	)
	for _, entry := range entries {
		if entry.known {
			continue // the retry cursor takes it off
		}
		handled = append(handled, entry)
		if event := entry.parse(); event != nil {
			events, stored = append(events, event), append(stored, entry)
		}
	}
	if len(events) > 0 {
		refused, err := c.store.Store(ctx, events)
		if err != nil {
			q.storeLimit = fewer(len(entries))
			return false, err
		}
		for _, i := range refused {
			stored[i].reason, stored[i].id = "refused by the store", events[i].ID.String()
		}
	}

	c.takeOff(ctx, handled, q.next+len(entries))
	for _, entry := range handled {
		q.remember(entry)
	}
	if q.reach == 0 {
		q.retryAt = time.Now().Add(retryInterval)
	}
	for _, entry := range entries {
		q.goBehind(&q.next, entry)
	}
	q.reach = max(q.reach, q.next)
	q.storeLimit = more(q.storeLimit)
	return true, nil
}

// retryBatch tries again to take the next stuck entries off the queue. It returns true when it has found
// an entry that was passed over and has to be stored first.
func (c *RedisQueueConsumer) retryBatch(ctx context.Context, q *queueState) (passedOver bool) {
	if q.passing && q.retry >= q.end { // the rest of them has been stored and removed meanwhile
		c.endPass(q)
		return false
	}
	if !q.passing {
		q.startPass()
	}
	entries, err := c.readBatch(ctx, q, q.retry, q.end-q.retry, &q.retryLimit)
	if err != nil {
		if ctx.Err() == nil {
			c.log.Error("redis queue consumer: entries that can't leave the queue could not be read", "error", err)
		}
		q.retryAt = time.Now().Add(calcBackoff(time.Second, retryInterval, q.readErrors))
		q.readErrors++
		return false
	}
	q.readErrors = 0

	var known []*queueEntry
	for _, entry := range entries {
		if entry.known {
			known = append(known, entry)
		}
	}
	err = c.takeOff(ctx, known, q.retry+len(entries))
	switch {
	case !isTimeout(err):
		q.retryLimit = more(q.retryLimit)
	case totalSize(known) > slowBatchBytes:
		q.retryLimit = fewer(len(entries))
		q.slowLimit = min(q.slowLimit, q.retryLimit)
	}
	for _, entry := range entries {
		switch {
		case entry.known:
			q.remember(entry)
			if !entry.gone {
				q.found = q.retry + 1
				q.failed, q.failure = q.failed+1, err
			}
		case q.retry < q.next:
			q.next, passedOver = q.retry, true
		}
		q.goBehind(&q.retry, entry)
	}

	if len(entries) == 0 { // the queue is shorter than it was
		q.next, q.reach = min(q.next, q.retry), q.retry
		if q.retry == 0 {
			clear(q.stuck) // it is empty
		}
	}
	if len(entries) == 0 || q.retry >= q.end {
		c.endPass(q)
	}
	return passedOver
}

func (c *RedisQueueConsumer) endPass(q *queueState) {
	if q.failed > 0 {
		c.log.Error("redis queue consumer: entries still can't leave the queue",
			"entries", q.failed,
			"error", q.failure)
	}
	q.endPass()
}

func isTimeout(err error) bool {
	var timeout interface{ Timeout() bool } // context.DeadlineExceeded, and the client's own timeouts
	return errors.As(err, &timeout) && timeout.Timeout()
}

func totalSize(entries []*queueEntry) (n int) {
	for _, entry := range entries {
		n += entry.size
	}
	return n
}

// parse returns the event of an entry that has to be stored. For any other it returns nil and sets the
// reason, and the event ID of one for the dead-letter list.
func (e *queueEntry) parse() *AuditEvent {
	if e.hash != "" {
		return nil
	}
	var event FinalAuditEvent
	if err := json.Unmarshal([]byte(e.raw), &event); err != nil {
		e.reason = unreadableReason(err)
		return nil
	}
	// The audit service refuses an event without a valid service too. Its reserved name is kept for
	// review as well; such an event must not be replayed: it would be refused again.
	if reason := invalidServiceReason(event.ContextData); reason != "" {
		e.reason, e.id = reason, event.ID.String()
		return nil
	}
	return &event.AuditEvent
}

// readBatch reads the entries behind the skipped ones, at most count and at most limit. After an error
// it makes limit smaller for the next batch.
func (c *RedisQueueConsumer) readBatch(ctx context.Context, q *queueState, skip, count int, limit *int) ([]*queueEntry, error) {
	count = min(count, *limit)
	replies, err := c.readOldest(ctx, skip, count)
	if err != nil {
		*limit = fewer(count)
		return nil, err
	}
	entries := make([]*queueEntry, 0, len(replies))
	for _, reply := range replies {
		entries = append(entries, q.entry(reply))
	}
	return entries, nil
}

// readOldest returns the oldest entries behind the skipped ones, oldest first, and leaves them in
// the queue: a string, or the length and the hash of an entry over the size limit.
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
// ID to the dead-letter list and removes the others. It marks the ones that are gone, and returns the
// errors. It logs each entry that wasn't stored, except a known one that still can't leave. It also runs
// when ctx has ended: the events are stored.
func (c *RedisQueueConsumer) takeOff(ctx context.Context, entries []*queueEntry, depth int) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), queueCommandTimeout)
	defer cancel()

	var (
		remove, dead []*queueEntry
		err          error
	)
	for _, entry := range entries {
		switch {
		case entry.hash != "": // a batch of its own
			err = c.removeOversized(ctx, entry, depth)
		case entry.id != "":
			dead = append(dead, entry)
		default:
			remove = append(remove, entry)
		}
	}
	if len(remove) > 0 {
		err = c.removeEntries(ctx, remove, depth)
	}
	if len(dead) > 0 {
		err = errors.Join(err, c.moveToDeadLetters(ctx, dead, depth))
	}
	return err
}

// evalEntries runs a script on entries and returns which of them it has taken off the queue, by index.
// Without an error all of them are gone.
func (c *RedisQueueConsumer) evalEntries(ctx context.Context, script string, keys []string, args []interface{}, entries []*queueEntry) (taken []bool, err error) {
	for _, entry := range entries {
		args = append(args, entry.raw)
	}
	reply, err := c.redisClient.Eval(ctx, script, keys, args...)
	if err != nil {
		return nil, err
	}
	taken = make([]bool, len(entries))
	indexes, _ := reply.([]interface{}) // the noop client answers nil
	for _, index := range indexes {
		if i, ok := index.(int64); ok {
			taken[i] = true
		}
	}
	for _, entry := range entries {
		entry.gone = true
	}
	return taken, nil
}

func (c *RedisQueueConsumer) removeEntries(ctx context.Context, entries []*queueEntry, depth int) error {
	removed, err := c.evalEntries(ctx, removeScript, []string{c.queueKey}, []interface{}{depth}, entries)
	if err != nil {
		stored := 0
		for _, entry := range entries {
			if entry.reason != "" {
				c.logUnreadable(entry, false, err)
			} else if !entry.known {
				stored++
			}
		}
		if stored > 0 {
			c.log.Error("redis queue consumer: stored events could not be removed from the queue",
				"events", stored,
				"error", err)
		}
		return err
	}
	for i, entry := range entries {
		if entry.reason != "" {
			c.logUnreadable(entry, removed[i], nil)
		}
	}
	return nil
}

func (c *RedisQueueConsumer) removeOversized(ctx context.Context, entry *queueEntry, depth int) error {
	reply, err := c.redisClient.Eval(ctx, removeOversizedScript, []string{c.queueKey}, depth, entry.size, entry.hash)
	entry.gone = err == nil
	c.logUnreadable(entry, reply == int64(1), err)
	return err
}

func (c *RedisQueueConsumer) moveToDeadLetters(ctx context.Context, entries []*queueEntry, depth int) error {
	var ttl int64 // whole seconds, rounded up; 0 sets none
	if c.deadLetterTTL > 0 {
		ttl = int64(1 + (c.deadLetterTTL-1)/time.Second)
	}
	moved, err := c.evalEntries(ctx, deadLetterScript, []string{c.queueKey, c.deadLetterKey}, []interface{}{depth, ttl}, entries)
	for i, entry := range entries {
		attrs := []any{"event_id", entry.id, "reason", entry.reason, "dead_letter_key", c.deadLetterKey}
		switch {
		case err != nil:
			if !entry.known {
				c.log.Error("redis queue consumer: event could not be moved to dead-letter list, or the answer was lost: trying again", append(attrs, "error", err)...)
			}
		case moved[i]:
			c.log.Error("redis queue consumer: event moved to dead-letter list", attrs...)
		default: // by another consumer, or by this one, but the answer was lost
			c.log.Error("redis queue consumer: refused event had already left the queue", attrs...)
		}
	}
	return err
}

// logUnreadable logs what happened to an entry that isn't an event: it was removed, it had left before
// (another consumer removed it, or this one did, but the answer was lost), or it can't be removed.
func (c *RedisQueueConsumer) logUnreadable(entry *queueEntry, removed bool, err error) {
	attrs := []any{"reason", entry.reason, "raw_length", entry.size}
	switch {
	case err != nil:
		if !entry.known {
			c.log.Error("redis queue consumer: unreadable entry could not be removed, it stays in the queue", append(attrs, "error", err)...)
		}
	case removed:
		c.log.Error("redis queue consumer: unreadable entry removed", attrs...)
	default:
		c.log.Error("redis queue consumer: unreadable entry had already left the queue", attrs...)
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
