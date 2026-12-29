package audit

import (
	"context"
	"errors"
	"time"

	pkgredis "github.com/turnkeystaffing/go-redis"
)

// strPtr returns a pointer to the given string. Test helper.
func strPtr(s string) *string {
	return &s
}

// testServiceName is the producer service name used by tests that build a RedisQueueWriter.
const testServiceName = "test-service"

// withTestService returns cfg with ServiceName set to testServiceName. Test helper.
func withTestService(cfg RedisQueueWriterConfig) RedisQueueWriterConfig {
	cfg.ServiceName = testServiceName
	return cfg
}

// The test clients below wrap go-redis's MockRedisClient to inject errors. Embedding it
// would promote its Unprefixed method, and the queue writer and consumer (which use the
// unprefixed view for the shared keys, AIN-347 AC-21) would then bypass the wrapper; each
// wrapper is its own view instead (the mock stores keys as given either way).
func (c *brpopErrorClient) Unprefixed() pkgredis.RedisClient          { return c }
func (c *shortResultClient) Unprefixed() pkgredis.RedisClient         { return c }
func (c *oversizedResultClient) Unprefixed() pkgredis.RedisClient     { return c }
func (c *emptyResultClient) Unprefixed() pkgredis.RedisClient         { return c }
func (c *expireRecorder) Unprefixed() pkgredis.RedisClient            { return c }
func (c *mockRedisClientWithErrors) Unprefixed() pkgredis.RedisClient { return c }
func (c *shortPushClient) Unprefixed() pkgredis.RedisClient           { return c }
func (c ownViewRedis) Unprefixed() pkgredis.RedisClient               { return c }

// evalPush does for a fake client what Redis does for pushWithTTLScript, through the fake's own LPush
// and Expire. MockRedisClient.Eval does nothing.
func evalPush(ctx context.Context, c pkgredis.RedisClient, script string, keys []string, args []interface{}) (interface{}, error) {
	if script != pushWithTTLScript {
		return nil, errors.New("unexpected script")
	}
	n, err := c.LPush(ctx, keys[0], args[1:]...)
	if err != nil {
		return nil, err
	}
	if _, err := c.Expire(ctx, keys[0], time.Duration(args[0].(int64))*time.Millisecond); err != nil {
		return nil, err
	}
	return n, nil
}

// queueRedis is a MockRedisClient that also runs the push script.
type queueRedis struct{ *pkgredis.MockRedisClient }

func newQueueRedis() queueRedis { return queueRedis{pkgredis.NewMockRedisClient()} }

func (c queueRedis) Unprefixed() pkgredis.RedisClient { return c }

func (c queueRedis) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	return evalPush(ctx, c, script, keys, args)
}
func (c *expireRecorder) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	return evalPush(ctx, c, script, keys, args)
}
func (c *mockRedisClientWithErrors) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	return evalPush(ctx, c, script, keys, args)
}
func (c *shortPushClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	return evalPush(ctx, c, script, keys, args)
}
func (c *lpushFailsClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	if c.lpushErr != nil {
		return nil, c.lpushErr
	}
	return c.lpushReply, nil
}
