//go:build integration

package audit

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// sharedKeyRedis is a real Redis set up the way services use it: a PrefixedClient with the
// service's own prefix, plus literal fallback keys unique to the test (the shared Redis
// holds every test's keys), read back through a raw client to see the stored names.
type sharedKeyRedis struct {
	raw    *redis.Client
	client *pkgredis.PrefixedClient // the service's client, with its own prefix
	prefix string
	queue  string // literal queue key, as configured
	dead   string // literal dead-letter key, as configured
}

func newSharedKeyRedis(t *testing.T, db int) sharedKeyRedis {
	t.Helper()
	raw := redis.NewClient(&redis.Options{Addr: sharedRedisAddr, DB: db})
	require.NoError(t, raw.Ping(context.Background()).Err(), "Redis container should be reachable")
	id := uuid.New().String()[:8]
	k := sharedKeyRedis{
		raw:    raw,
		prefix: "svc-" + id + ":",
		queue:  "test-" + id + ":" + DefaultFallbackQueueKey,
		dead:   "test-" + id + ":" + DefaultFallbackDeadLetterKey,
	}
	k.client = pkgredis.NewPrefixedClient(raw, k.prefix)
	t.Cleanup(func() { _ = k.client.Close() })
	return k
}

// requireNotPrefixed fails when key exists under the client's prefix too: the shared keys
// must be stored exactly as configured (AIN-347 AC-21).
func (k sharedKeyRedis) requireNotPrefixed(t *testing.T, key string) {
	t.Helper()
	n, err := k.raw.Exists(context.Background(), k.prefix+key).Result()
	require.NoError(t, err)
	require.Zero(t, n, "%s must not get the client's prefix", key)
}

// AIN-347 AC-21 with go-redis v0.3.1: a lazy client passes the startup check (it can't know
// before it connects), and when the client it connects to has no unprefixed view, its view
// fails closed. The producer's Redis tier then errors and the event goes to the file tier:
// nothing is queued under the service's prefix, where the audit service would never read it.
func TestIntegration_ProducerRouter_LazyClientWithoutViewFallsToFile(t *testing.T) {
	service := newSharedKeyRedis(t, 0)
	var mu sync.Mutex
	var warnings []string
	lazy := pkgredis.NewLazyFallbackClient(func() (pkgredis.RedisClient, error) {
		return prefixOnlyRedis{service.client}, nil
	}, func(msg string) { mu.Lock(); defer mu.Unlock(); warnings = append(warnings, msg) })

	cfg := testIntegrationProducerConfig(t, "http://localhost:1", nil) // connection refused
	cfg.RedisQueue.QueueKey = service.queue
	cfg.RedisQueue.Client = lazy
	pr, err := NewProducerRouter(cfg, slog.New(slog.NewTextHandler(os.Stdout, nil)))
	require.NoError(t, err, "a lazy client is accepted before it connects")

	ctx := context.Background()
	require.NoError(t, pr.Router.Start(ctx))
	t.Cleanup(func() { _ = pr.Router.Shutdown(context.Background()) }) // also when an assertion fails
	event := createIntegrationTestEvent(t)
	require.NoError(t, pr.Router.Log(ctx, event))

	require.Eventually(t, func() bool {
		return fileTierHolds(t, cfg.FileDir, event.ID.String())
	}, 10*time.Second, 50*time.Millisecond, "the event should land in the file tier")
	require.NoError(t, pr.Router.Shutdown(ctx))

	n, err := service.raw.Exists(ctx, service.queue, service.prefix+service.queue).Result()
	require.NoError(t, err)
	assert.Zero(t, n, "nothing is queued, under the literal key or the service's prefix")
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, warnings, 1)
	assert.Contains(t, warnings[0], "no unprefixed view")
}

// fileTierHolds reports whether a file the FileWriter wrote in dir contains eventID.
func fileTierHolds(t *testing.T, dir, eventID string) bool {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		data, readErr := os.ReadFile(filepath.Join(dir, e.Name()))
		if readErr == nil && strings.Contains(string(data), eventID) {
			return true
		}
	}
	return false
}
