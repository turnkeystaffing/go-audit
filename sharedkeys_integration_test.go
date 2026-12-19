//go:build integration

package audit

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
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
