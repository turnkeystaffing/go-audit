package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// DefaultFallbackQueueKey is the default Redis List key used by both
// RedisQueueWriter (producer) and RedisQueueConsumer (consumer).
const DefaultFallbackQueueKey = "audit:fallback:queue"

// defaultPIIRetentionTTL is the default expiry of the fallback queue and the dead-letter
// list, counted from the last push: each push resets it, so it does not bound how long
// Redis keeps an event (PII) while pushes keep coming.
const defaultPIIRetentionTTL = 7 * 24 * time.Hour

// RedisQueueWriterConfig configures the RedisQueueWriter.
//
// The fallback queue is one list shared by every producer and read by the audit service's
// consumer: QueueKey is stored exactly as given, never under the client's prefix (AIN-347
// AC-21). MaxQueueSize and QueueTTL therefore apply to that shared list: one producer's
// burst counts against the others' room, and each push from a producer with a QueueTTL sets
// the list's TTL to that producer's value (a producer with QueueTTL disabled leaves it).
//
// A Redis user with limited rights needs LLEN, LPUSH, EXPIRE, EVAL and PING.
type RedisQueueWriterConfig struct {
	ServiceName string // Producer service name stamped into each queued event's metadata.service (required)
	QueueKey    string // Redis List key for fallback queue, stored as given whatever the client's prefix (default: "audit:fallback:queue")
	// Client is an optional dedicated client for the fallback queue, such as a connection to
	// the audit service's own Redis. When set, it is the queue's client: NewRedisQueueWriter
	// uses it instead of its redisClient argument, and NewProducerRouter instead of its
	// RedisClient (adding the Redis tier with it even without a RedisClient; the router's
	// metrics stay on RedisClient).
	Client       pkgredis.RedisClient
	MaxQueueSize int64         // Maximum queue length before rejecting writes (default: 10000, 0 = unlimited)
	QueueTTL     time.Duration // TTL on the queue key to bound PII retention (0 = the default, 7 days; negative = no expiry)
}

// DefaultRedisQueueWriterConfig returns a config with sensible defaults.
func DefaultRedisQueueWriterConfig() RedisQueueWriterConfig {
	return RedisQueueWriterConfig{
		QueueKey:     DefaultFallbackQueueKey,
		MaxQueueSize: 10000,
		QueueTTL:     defaultPIIRetentionTTL, // bounds PII retention in fallback queue
	}
}

// Validate checks the config and applies defaults for empty fields.
// QueueTTL=0 is treated as unset and defaults to 7 days (PII retention bound).
// QueueTTL<0 explicitly disables TTL (not recommended — PII persists indefinitely).
func (c *RedisQueueWriterConfig) Validate() {
	if c.QueueKey == "" {
		c.QueueKey = DefaultFallbackQueueKey
	}
	if c.MaxQueueSize < 0 {
		c.MaxQueueSize = 10000
	}
	if c.QueueTTL == 0 {
		c.QueueTTL = defaultPIIRetentionTTL
	}
}

// RedisQueueWriter implements AuditWriter for Redis List-based fallback queuing.
// Events are serialized to JSON and pushed to a Redis List via LPUSH.
// The service-side queue consumer (RedisQueueConsumer) stores the queue's events and then removes them.
//
// WriteBatch returns errors on failure. When used with DispatchChain strategy, the
// AuditRouter will try the next writer in registration order (typically FileWriter).
// When used with DispatchFanOut strategy, all writers receive events in parallel.
type RedisQueueWriter struct {
	redis        pkgredis.RedisClient
	serviceName  string
	queueKey     string
	maxQueueSize int64
	queueTTL     time.Duration
	log          *slog.Logger

	mu            sync.Mutex
	lastHealthAt  time.Time
	lastHealthErr error
	notStoredErr  error // the last push stored nothing; cleared by a push that is stored

	pushed atomic.Bool // a push was stored; until then Shutdown sends no command (AIN-347 AC-27)
}

const healthCacheTTL = 30 * time.Second

// NewRedisQueueWriter creates a new Redis-backed fallback queue writer on cfg.Client, or on
// redisClient when cfg.Client is nil. The queue key is stored exactly as configured, through
// the client's unprefixed view (go-redis Unprefixable); a client without one is refused with
// an error, as its keys could not be stored as configured. To be accepted, a client
// implements Unprefixed (a client that adds no prefix returns itself). A wrapper that embeds a go-redis
// client inherits its Unprefixed, which bypasses the wrapper for the queue keys; it
// implements Unprefixed itself to keep its behaviour. A lazy client (go-redis
// LazyFallbackClient) is accepted before it connects; if the client it then connects to has
// no view, its view fails closed (go-redis v0.3.1+) and every push returns an error, so the
// router goes on to its next tier.
func NewRedisQueueWriter(cfg RedisQueueWriterConfig, redisClient pkgredis.RedisClient, log *slog.Logger) (*RedisQueueWriter, error) {
	if log == nil {
		panic("audit: logger is required")
	}
	if cfg.Client != nil {
		redisClient = cfg.Client
	}
	if redisClient == nil {
		panic("audit: redis client is required")
	}
	cfg.Validate()

	if err := ValidateServiceName(cfg.ServiceName); err != nil {
		return nil, fmt.Errorf("redis queue writer: %w", err)
	}
	queueClient, err := sharedKeysClient(redisClient)
	if err != nil {
		return nil, fmt.Errorf("redis queue writer: %w", err)
	}

	if cfg.QueueTTL < 0 {
		log.Warn("redis queue writer: QueueTTL disabled — PII may persist indefinitely in Redis",
			"queue_key", cfg.QueueKey, "queue_ttl", cfg.QueueTTL)
	}

	return &RedisQueueWriter{
		redis:        queueClient,
		serviceName:  cfg.ServiceName,
		queueKey:     cfg.QueueKey,
		maxQueueSize: cfg.MaxQueueSize,
		queueTTL:     cfg.QueueTTL,
		log:          log,
	}, nil
}

// pushWithTTLScript pushes the events and sets the queue's TTL in one step, so events that Redis
// stores after the writer stopped waiting for the answer expire too: they hold personal data
// (AIN-356 AC-11). KEYS[1] is the queue, ARGV[1] the TTL in seconds, the rest are the events.
// It returns the list's length, as LPUSH does. One LPUSH per event: a call from Lua takes a limited
// number of arguments. For a Redis user who may not run EXPIRE it ends before it has stored anything:
// Redis 7 can be asked, and before that an EXPIRE on an empty queue tells, which does nothing else.
const pushWithTTLScript = `if redis.acl_check_cmd then
  if not redis.acl_check_cmd('EXPIRE', KEYS[1], ARGV[1]) then return redis.error_reply('NOPERM no permission to run expire') end
elseif redis.call('LLEN', KEYS[1]) == 0 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
local n = 0
for i = 2, #ARGV do n = redis.call('LPUSH', KEYS[1], ARGV[i]) end
redis.call('EXPIRE', KEYS[1], ARGV[1])
return n`

// push stores the events in the queue, oldest first, and returns the list's new length. Each push
// starts the queue's TTL again; without a QueueTTL it is left as it is.
func (w *RedisQueueWriter) push(ctx context.Context, values []interface{}) (int64, error) {
	if w.queueTTL <= 0 {
		return w.redis.LPush(ctx, w.queueKey, values...)
	}
	ttl := int64(1 + (w.queueTTL-1)/time.Second) // whole seconds, rounded up: 0 would delete the queue
	reply, err := w.redis.Eval(ctx, pushWithTTLScript, []string{w.queueKey}, append([]interface{}{ttl}, values...)...)
	n, _ := reply.(int64) // the noop client answers nil: nothing stored
	return n, err
}

// WriteBatch serializes events to JSON and pushes them to the Redis List via LPUSH, setting the
// queue's TTL in the same step. Returns errors on failure so the AuditRouter can apply its dispatch strategy.
func (w *RedisQueueWriter) WriteBatch(ctx context.Context, events []FinalAuditEvent) error {
	if len(events) == 0 {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("redis queue writer: %w", err)
	}

	// Check queue size BEFORE serialization (avoid wasted CPU when queue is full)
	if w.maxQueueSize > 0 {
		qLen, err := w.redis.LLen(ctx, w.queueKey)
		if err != nil {
			w.log.Warn("redis queue writer: LLen check failed, proceeding with LPUSH",
				"error", err, "queue_key", w.queueKey)
			// Non-fatal — proceed with LPUSH. LLen failure shouldn't block event delivery.
		} else if qLen+int64(len(events)) > w.maxQueueSize {
			w.log.Warn("redis queue writer: queue full, rejecting batch",
				"queue_key", w.queueKey,
				"queue_len", qLen,
				"max_queue_size", w.maxQueueSize,
				"batch_size", len(events))
			return fmt.Errorf("redis queue writer: queue capacity exceeded, rejecting batch of %d", len(events))
		}
	}

	// Serialize each event to JSON, stamped with the producing service. The router
	// shares ContextData with the caller (and with earlier writers in the chain), so the
	// stamp goes on a copy: event is already a copy of the struct, its map is cloned.
	values := make([]interface{}, len(events))
	for i, event := range events {
		metadata := maps.Clone(event.ContextData)
		if metadata == nil {
			metadata = make(map[string]interface{}, 1)
		}
		metadata["service"] = w.serviceName
		event.ContextData = metadata

		data, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("redis queue writer: failed to marshal event %s: %w", event.ID, err)
		}
		values[i] = data
	}

	// Push all events in a single atomic step. Redis answers with the list's new length,
	// at least the number pushed; less means nothing was stored (go-redis's noop client, also
	// what a lazy client falls back to when Redis is unreachable, answers 0), and the router
	// must try the next tier instead of counting the events delivered.
	n, err := w.push(ctx, values)
	if err != nil {
		w.invalidateHealthCache()
		return fmt.Errorf("redis queue writer: LPUSH failed: %w", err)
	}
	if n < int64(len(values)) {
		// Ping can't see this (the noop client answers it), so Health reports it until a
		// push is stored.
		notStored := fmt.Errorf("redis queue writer: LPUSH not stored (list length %d after pushing %d events)", n, len(values))
		w.setNotStored(notStored)
		return notStored
	}
	w.setNotStored(nil)
	w.pushed.Store(true)

	w.log.Debug("batch written to redis queue",
		"writer", w.Name(),
		"batch_size", len(events),
		"queue_key", w.queueKey)

	return nil
}

// Health reports the last push's "not stored" error until a push is stored, as Ping can't see
// it (go-redis's noop client answers Ping); otherwise it verifies Redis connectivity via Ping,
// with results cached for 30 seconds. The mutex is NOT held during the Redis Ping to avoid
// blocking WriteBatch.
func (w *RedisQueueWriter) Health(ctx context.Context) error {
	// Check cache under lock
	w.mu.Lock()
	if w.notStoredErr != nil {
		err := w.notStoredErr
		w.mu.Unlock()
		return err
	}
	if !w.lastHealthAt.IsZero() && time.Since(w.lastHealthAt) < healthCacheTTL {
		err := w.lastHealthErr
		w.mu.Unlock()
		return err
	}
	w.mu.Unlock()

	// Perform Redis Ping WITHOUT holding the lock
	err := w.redis.Ping(ctx)
	w.updateHealthCache(err)
	return err
}

// setNotStored records (or, with nil, clears) the last push's "not stored" error under the mutex.
func (w *RedisQueueWriter) setNotStored(err error) {
	w.mu.Lock()
	w.notStoredErr = err
	w.mu.Unlock()
}

// updateHealthCache stores the health check result under the mutex.
func (w *RedisQueueWriter) updateHealthCache(err error) {
	w.mu.Lock()
	w.lastHealthAt = time.Now()
	w.lastHealthErr = err
	w.mu.Unlock()
}

// Shutdown logs shutdown with remaining queue depth for post-incident analysis.
// No connections to close — RedisClient lifecycle managed by caller. A writer that never
// stored a push doesn't ask Redis for the depth, so a lazy client isn't connected just to
// shut down (AIN-347 AC-27).
func (w *RedisQueueWriter) Shutdown(ctx context.Context) error {
	if !w.pushed.Load() {
		w.log.Info("redis queue writer shutting down",
			"queue_key", w.queueKey, "pending_events", "not checked (nothing pushed)")
		return nil
	}
	qLen, err := w.redis.LLen(ctx, w.queueKey)
	if err != nil {
		w.log.Info("redis queue writer shutting down",
			"queue_key", w.queueKey, "pending_events", "unknown")
	} else {
		w.log.Info("redis queue writer shutting down",
			"queue_key", w.queueKey, "pending_events", qLen)
	}
	return nil
}

// Name returns the writer identifier.
func (w *RedisQueueWriter) Name() string {
	return "redis-queue"
}

// invalidateHealthCache forces the next Health() call to re-check.
func (w *RedisQueueWriter) invalidateHealthCache() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastHealthAt = time.Time{}
}

// Compile-time interface assertion
var _ AuditWriter = (*RedisQueueWriter)(nil)
