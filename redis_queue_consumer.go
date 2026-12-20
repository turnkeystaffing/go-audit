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

	goredis "github.com/redis/go-redis/v9"

	"github.com/turnkeystaffing/go-redis"
)

// DefaultFallbackDeadLetterKey is the default Redis List key where RedisQueueConsumer
// moves queued events it cannot deliver because their metadata.service is invalid.
const DefaultFallbackDeadLetterKey = "audit:fallback:deadletter"

// maxQueuedEventSize is the largest queued event the consumer reads: FileReplayer's line
// limit (maxReplayLineSize, 1 MiB), which was the consumer's limit before producers stamped
// metadata.service, plus 1 KiB for that stamp (at most MaxServiceNameLength characters,
// none of which JSON escapes, plus the key: about 115 bytes). An event the consumer
// accepted unstamped is still accepted stamped.
const maxQueuedEventSize = maxReplayLineSize + 1<<10

// deadLetterWriteTimeout bounds each dead-letter command (push, then TTL), which run even
// after the consumer's context is canceled (the event is already off the queue). A
// shutdown can therefore wait up to 2 × deadLetterAttempts times this long for an event
// being dead-lettered.
const deadLetterWriteTimeout = 5 * time.Second

// deadLetterAttempts is how many times an event is pushed when the dead-letter list
// expires between the push and its TTL command (see deadLetter).
const deadLetterAttempts = 2

// RedisQueueConsumerConfig configures the RedisQueueConsumer.
type RedisQueueConsumerConfig struct {
	QueueKey     string        // Redis list key, stored exactly as given, never under the client's prefix (default and empty: "audit:fallback:queue")
	BRPOPTimeout time.Duration // BRPOP blocking timeout (default: 2s — allows shutdown check)
	// DeadLetterKey is the Redis list that receives events without a valid metadata.service,
	// stored exactly as given, never under the client's prefix (default:
	// "audit:fallback:deadletter"; empty = default).
	DeadLetterKey string
	// DeadLetterTTL is set on the whole dead-letter list after each push (default: 7 days;
	// 0 = default; negative = no expiry, not recommended). It limits how long dead-lettered
	// events (which may hold PII) stay only while no new event arrives: every push resets
	// it, and the list has no size cap, so a steady trickle keeps old entries. Limits:
	// push and TTL are separate commands, so when the TTL command fails a new list has no
	// expiry until the next successful push (when the list expired between the two, the
	// event is pushed again); a negative value sets no expiry but doesn't
	// clear one already on the list, which still expires at its old deadline.
	DeadLetterTTL time.Duration
}

// DefaultRedisQueueConsumerConfig returns a config with sensible defaults.
func DefaultRedisQueueConsumerConfig() RedisQueueConsumerConfig {
	return RedisQueueConsumerConfig{
		QueueKey:      DefaultFallbackQueueKey,
		BRPOPTimeout:  2 * time.Second,
		DeadLetterKey: DefaultFallbackDeadLetterKey,
		DeadLetterTTL: defaultPIIRetentionTTL,
	}
}

// Validate checks the config for invalid values. It rejects invalid states, not missing
// ones: an empty QueueKey or DeadLetterKey means its default (NewRedisQueueConsumer applies
// them), and is checked as that default.
func (c *RedisQueueConsumerConfig) Validate() error {
	if c.BRPOPTimeout < 0 {
		return fmt.Errorf("redis queue consumer: brpop timeout must not be negative")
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

// RedisQueueConsumer is a background goroutine that drains events from the Redis
// fallback queue (written by RedisQueueWriter) and routes them through the AuditRouter.
// It is a lifecycle component (Start/Shutdown), NOT an AuditWriter.
type RedisQueueConsumer struct {
	redisClient   redis.RedisClient
	auditRouter   AuditLogger
	queueKey      string
	brpopTimeout  time.Duration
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
func NewRedisQueueConsumer(cfg RedisQueueConsumerConfig, redisClient redis.RedisClient, router AuditLogger, log *slog.Logger) *RedisQueueConsumer {
	if redisClient == nil {
		panic("NewRedisQueueConsumer: redisClient cannot be nil")
	}
	if router == nil {
		panic("NewRedisQueueConsumer: router cannot be nil")
	}
	if log == nil {
		panic("NewRedisQueueConsumer: log cannot be nil")
	}

	cfg.QueueKey, cfg.DeadLetterKey = cfg.keys()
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
		auditRouter:   router,
		queueKey:      cfg.QueueKey,
		brpopTimeout:  cfg.BRPOPTimeout,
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
		"brpop_timeout", c.brpopTimeout)

	return nil
}

// runLoop is the background goroutine that BRPOP-drains the queue.
func (c *RedisQueueConsumer) runLoop(ctx context.Context) {
	defer close(c.doneCh)
	defer func() {
		if recovered := recover(); recovered != nil {
			c.log.Error("redis queue consumer: goroutine panicked",
				"panic", recovered,
				"stack", string(debug.Stack()))
		}
	}()

	var consecutiveErrors int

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

		err := c.drainOne(ctx)
		if err == nil {
			consecutiveErrors = 0
			continue
		}

		// redis.Nil = BRPOP timeout (empty queue) — normal, no backoff
		if errors.Is(err, goredis.Nil) {
			consecutiveErrors = 0
			continue
		}

		// Context cancellation — exit cleanly without spurious WARN log
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			continue // next loop iteration exits via ctx.Done check
		}

		// Real error — apply backoff
		consecutiveErrors++
		delay := calcBackoff(time.Second, 30*time.Second, consecutiveErrors-1)
		c.log.Warn("redis queue consumer: brpop error, backing off",
			"error", err,
			"consecutive_errors", consecutiveErrors,
			"backoff", delay)

		timer := time.NewTimer(delay)
		select {
		case <-c.stopCh:
			timer.Stop()
			return
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// drainOne performs a single BRPOP, deserializes the event, and routes it.
// Returns nil on success, redis.Nil on empty queue, or an error for BRPOP failures.
// Deserialization and routing errors are handled internally (logged and skipped).
func (c *RedisQueueConsumer) drainOne(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	result, err := c.redisClient.BRPop(ctx, c.brpopTimeout, c.queueKey)
	if err != nil {
		return err
	}

	if len(result) < 2 {
		c.log.Warn("redis queue consumer: unexpected brpop result length",
			"length", len(result))
		return nil
	}

	// Defense-in-depth: reject oversized payloads before json.Unmarshal to prevent
	// OOM from a compromised Redis or malicious producer.
	if len(result[1]) > maxQueuedEventSize {
		c.log.Error("redis queue consumer: event exceeds size limit, skipping",
			"raw_length", len(result[1]),
			"max_size", maxQueuedEventSize)
		return nil
	}

	var event FinalAuditEvent
	if err := json.Unmarshal([]byte(result[1]), &event); err != nil {
		c.log.Error("redis queue consumer: malformed event, skipping",
			"error", err,
			"raw_length", len(result[1]))
		return nil
	}

	// The audit service stores the service in a NOT NULL varchar(100) column: an event
	// without a valid one would fail its whole write batch, so it is set aside instead.
	// The same rule (ValidateServiceName) also sets aside names with other characters and
	// the reserved audit-service name, which the audit service would refuse: kept for
	// review, not dropped. A reserved-name event must not be replayed: it would be
	// refused again.
	if reason := invalidServiceReason(event.ContextData); reason != "" {
		c.deadLetter(ctx, result[1], event.AuditEvent.ID.String(), reason)
		return nil
	}

	if err := c.auditRouter.Log(ctx, &event.AuditEvent); err != nil {
		c.log.Error("redis queue consumer: failed to route event",
			"error", err,
			"event_id", event.AuditEvent.ID)
	}

	return nil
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

// deadLetter moves a raw queued event to the dead-letter list and logs it at error level.
// The event is already off the queue (BRPOP): when the push fails, it is logged and dropped.
// LPUSH keeps the list's existing TTL, so the list can expire between the push and EXPIRE,
// taking the new event with it; EXPIRE then finds no key (false) and the push is repeated,
// at most deadLetterAttempts times. "Moved" is logged only once the event is in a list
// whose TTL is set (or when the TTL is disabled or its command fails).
func (c *RedisQueueConsumer) deadLetter(ctx context.Context, raw, eventID, reason string) {
	detached := context.WithoutCancel(ctx)
	for attempt := 1; attempt <= deadLetterAttempts; attempt++ {
		pushCtx, cancelPush := context.WithTimeout(detached, deadLetterWriteTimeout)
		_, err := c.redisClient.LPush(pushCtx, c.deadLetterKey, raw)
		cancelPush()
		if err != nil {
			c.log.Error("redis queue consumer: invalid service, dead-letter push failed, event dropped",
				"event_id", eventID,
				"reason", reason,
				"dead_letter_key", c.deadLetterKey,
				"error", err)
			return
		}
		if c.deadLetterTTL <= 0 || c.setDeadLetterTTL(detached) {
			c.log.Error("redis queue consumer: invalid service, event moved to dead-letter list",
				"event_id", eventID,
				"reason", reason,
				"dead_letter_key", c.deadLetterKey)
			return
		}
	}
	c.log.Error("redis queue consumer: invalid service, dead-letter list expired before its TTL was set, event dropped",
		"event_id", eventID,
		"reason", reason,
		"dead_letter_key", c.deadLetterKey,
		"attempts", deadLetterAttempts)
}

// setDeadLetterTTL sets the dead-letter list's TTL. It returns false only when the list no
// longer exists (it expired after the push); a failed command is logged and counts as set,
// since the pushed event is still in the list.
func (c *RedisQueueConsumer) setDeadLetterTTL(detached context.Context) bool {
	expireCtx, cancelExpire := context.WithTimeout(detached, deadLetterWriteTimeout)
	defer cancelExpire()
	exists, err := c.redisClient.Expire(expireCtx, c.deadLetterKey, c.deadLetterTTL)
	if err != nil {
		c.log.Warn("redis queue consumer: failed to set dead-letter TTL",
			"error", err, "dead_letter_key", c.deadLetterKey, "ttl", c.deadLetterTTL)
		return true
	}
	return exists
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
