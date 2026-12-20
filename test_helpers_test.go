package audit

import pkgredis "github.com/turnkeystaffing/go-redis"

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
