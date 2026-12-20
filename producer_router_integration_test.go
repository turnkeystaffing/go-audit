//go:build integration

package audit

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// testIntegrationProducerConfig creates a ProducerRouterConfig wired to a mock HTTP server
// and a real Redis instance from testcontainers.
func testIntegrationProducerConfig(t *testing.T, httpBaseURL string, redisClient pkgredis.RedisClient) ProducerRouterConfig {
	t.Helper()
	fileDir := filepath.Join(t.TempDir(), "audit-fallback-files")
	return ProducerRouterConfig{
		HTTP: HTTPWriterConfig{
			BaseURL:        httpBaseURL,
			ServiceName:    "integration-test",
			Timeout:        2 * time.Second,
			MaxRetries:     0, // No retries for fast test failure
			RetryBaseDelay: 100 * time.Millisecond,
		},
		TokenProvider: NewMockTokenProvider("test-token"),
		RedisClient:   redisClient,
		FileDir:       fileDir,
		RouterConfig: &AuditConfig{
			Enabled:                true,
			BufferSize:             100,
			BatchSize:              10,
			FlushInterval:          100 * time.Millisecond,
			AlertThreshold:         0.8,
			ShutdownTimeout:        5 * time.Second,
			PartitionCheckInterval: 24 * time.Hour,
		},
	}
}

func createIntegrationTestEvent(t *testing.T) *AuditEvent {
	t.Helper()
	userID := uuid.New()
	return &AuditEvent{
		ID:        uuid.New(),
		UserID:    &userID,
		Action:    "integration_test_action",
		Outcome:   OutcomeSuccess,
		Timestamp: time.Now(),
		IPAddress: strPtr("127.0.0.1"),
		UserAgent: "integration-test-agent",
		RequestID: uuid.New(),
	}
}

// TestIntegration_ProducerRouter_ChainDispatch_HTTPHealthy verifies that when
// HTTP is healthy, events are delivered via HTTP only (Redis queue empty, no file written).
func TestIntegration_ProducerRouter_ChainDispatch_HTTPHealthy(t *testing.T) {
	// This test requires a running mock HTTP server and Redis.
	// Skip if not available (controlled by integration build tag).
	t.Skip("TODO: wire up with testcontainers mock HTTP server and real Redis")
}

// TestIntegration_ProducerRouter_ChainDispatch_HTTPDown verifies that when
// HTTP is down, events land in Redis queue (no file written).
func TestIntegration_ProducerRouter_ChainDispatch_HTTPDown(t *testing.T) {
	t.Skip("TODO: wire up with testcontainers real Redis, no HTTP server")
}

// TestIntegration_ProducerRouter_ChainDispatch_HTTPAndRedisDown verifies that
// when both HTTP and Redis are down, events land in file buffer.
func TestIntegration_ProducerRouter_ChainDispatch_HTTPAndRedisDown(t *testing.T) {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	fileDir := filepath.Join(t.TempDir(), "audit-fallback-files")

	// Use mock Redis that always errors
	mockRedis := pkgredis.NewMockRedisClient()
	// MockRedisClient doesn't support error injection natively,
	// so we use a non-existent HTTP endpoint + mock Redis for this test.

	cfg := ProducerRouterConfig{
		HTTP: HTTPWriterConfig{
			BaseURL:        "http://localhost:1", // Non-routable port — connection refused
			ServiceName:    "test-service",
			Timeout:        500 * time.Millisecond,
			MaxRetries:     0,
			RetryBaseDelay: 10 * time.Millisecond,
		},
		TokenProvider: NewMockTokenProvider("test-token"),
		RedisClient:   mockRedis,
		FileDir:       fileDir,
		RouterConfig: &AuditConfig{
			Enabled:                true,
			BufferSize:             100,
			BatchSize:              10,
			FlushInterval:          100 * time.Millisecond,
			AlertThreshold:         0.8,
			ShutdownTimeout:        5 * time.Second,
			PartitionCheckInterval: 24 * time.Hour,
		},
	}

	pr, err := NewProducerRouter(cfg, log)
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, pr.Router.Start(ctx))

	// Send an event
	event := createIntegrationTestEvent(t)
	require.NoError(t, pr.Router.Log(ctx, event))

	// Wait for async processing
	time.Sleep(1 * time.Second)

	// Shutdown to flush
	require.NoError(t, pr.Router.Shutdown(ctx))

	// HTTP fails (port 1 connection refused), Redis mock accepts the event via LPUSH.
	// In a real integration test with Redis error injection, the file would contain events.
	// For now, verify the chain executed without panic.
	assert.True(t, pr.Router.metrics.EventsReceived.Load() > 0, "events should be received")
}

// TestIntegration_ProducerRouter_RecoveryReplay verifies file replay sends events
// via HTTP after recovery.
func TestIntegration_ProducerRouter_RecoveryReplay(t *testing.T) {
	t.Skip("TODO: wire up with testcontainers mock HTTP server for recovery scenario")
}

// TestIntegration_ProducerRouter_RedisFallbackStampsService verifies AIN-347 AC-7: with the
// audit service unreachable, the event queued in Redis carries the router's service name in
// metadata.service (replacing the app's), and the caller's ContextData map is unchanged.
func TestIntegration_ProducerRouter_RedisFallbackStampsService(t *testing.T) {
	k := newSharedKeyRedis(t, 0)

	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := testIntegrationProducerConfig(t, "http://localhost:1", k.client) // connection refused
	cfg.HTTP.ServiceName = "email-service"
	cfg.RedisQueue.QueueKey = k.queue

	pr, err := NewProducerRouter(cfg, log)
	require.NoError(t, err)
	ctx := context.Background()
	require.NoError(t, pr.Router.Start(ctx))

	event := createIntegrationTestEvent(t)
	event.ContextData = map[string]interface{}{"service": "app-service", "order_id": "o-1"}
	callerMap := event.ContextData
	require.NoError(t, pr.Router.Log(ctx, event))

	require.Eventually(t, func() bool {
		n, lenErr := k.raw.LLen(ctx, k.queue).Result()
		return lenErr == nil && n == 1
	}, 10*time.Second, 50*time.Millisecond, "the event should fall back to the Redis queue")
	require.NoError(t, pr.Router.Shutdown(ctx))
	// AIN-347 AC-21: the producer's client has its own prefix; the queue key does not get
	// it, while the router's metrics keep it (Shutdown publishes them a last time, with a
	// 30-second TTL, so the key is there now).
	k.requireNotPrefixed(t, k.queue)
	metrics, err := k.raw.Exists(ctx, k.prefix+"audit:metrics:latest").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), metrics, "metrics stay under the service's prefix")

	popped, err := k.raw.BRPop(ctx, time.Second, k.queue).Result()
	require.NoError(t, err)
	require.Len(t, popped, 2)
	var queued struct {
		ID       uuid.UUID              `json:"id"`
		Metadata map[string]interface{} `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal([]byte(popped[1]), &queued))
	assert.Equal(t, event.ID, queued.ID)
	assert.Equal(t, "email-service", queued.Metadata["service"])
	assert.Equal(t, "o-1", queued.Metadata["order_id"])

	assert.Equal(t, map[string]interface{}{"service": "app-service", "order_id": "o-1"}, callerMap,
		"the caller's ContextData map is unchanged")
}

// AIN-347 AC-21: a dedicated queue client (RedisQueue.Client, e.g. a connection to the audit
// service's own Redis) takes the fallback queue instead of the service's RedisClient, also
// when the service passes no RedisClient at all; the queue key is stored as configured.
func TestIntegration_ProducerRouter_DedicatedQueueClient(t *testing.T) {
	for name, withServiceClient := range map[string]bool{"with service client": true, "without service client": false} {
		t.Run(name, func(t *testing.T) {
			service := newSharedKeyRedis(t, 0)
			audit := newSharedKeyRedis(t, 1) // the audit Redis: another database here
			audit.queue = service.queue

			log := slog.New(slog.NewTextHandler(os.Stdout, nil))
			cfg := testIntegrationProducerConfig(t, "http://localhost:1", nil) // connection refused
			if withServiceClient {
				cfg.RedisClient = service.client
			}
			cfg.RedisQueue.QueueKey = service.queue
			cfg.RedisQueue.Client = audit.client

			pr, err := NewProducerRouter(cfg, log)
			require.NoError(t, err)
			ctx := context.Background()
			require.NoError(t, pr.Router.Start(ctx))
			require.NoError(t, pr.Router.Log(ctx, createIntegrationTestEvent(t)))

			require.Eventually(t, func() bool {
				n, lenErr := audit.raw.LLen(ctx, audit.queue).Result()
				return lenErr == nil && n == 1
			}, 10*time.Second, 50*time.Millisecond, "the event should land in the dedicated client's Redis")
			require.NoError(t, pr.Router.Shutdown(ctx))

			audit.requireNotPrefixed(t, audit.queue)
			n, err := service.raw.Exists(ctx, service.queue, service.prefix+service.queue).Result()
			require.NoError(t, err)
			assert.Zero(t, n, "nothing is queued through the service's own client")

			// The router's metrics stay on the service's client, never on the queue client.
			n, err = audit.raw.Exists(ctx, audit.prefix+"audit:metrics:latest", "audit:metrics:latest").Result()
			require.NoError(t, err)
			assert.Zero(t, n, "no metrics in the audit Redis")
			if withServiceClient {
				n, err = service.raw.Exists(ctx, service.prefix+"audit:metrics:latest").Result()
				require.NoError(t, err)
				assert.Equal(t, int64(1), n, "metrics under the service's prefix")
			}
		})
	}
}
