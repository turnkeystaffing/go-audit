package audit

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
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
	if _, err := c.Expire(ctx, keys[0], time.Duration(args[0].(int64))*time.Second); err != nil {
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

// expireRecorder is a fake producer's Redis that records the TTL and the deadline of each push.
type expireRecorder struct {
	*pkgredis.MockRedisClient
	mu        sync.Mutex
	expires   map[string]time.Duration
	deadlines map[string]time.Duration // per command: time left on the context when it ran
	pushDelay time.Duration            // how long each LPUSH takes
}

func newExpireRecorder() *expireRecorder {
	return &expireRecorder{MockRedisClient: pkgredis.NewMockRedisClient(), expires: map[string]time.Duration{}, deadlines: map[string]time.Duration{}}
}

func (r *expireRecorder) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ok, err := r.MockRedisClient.Expire(ctx, key, ttl)
	if ok {
		r.mu.Lock()
		r.expires[key] = ttl // only a TTL that was actually set
		r.mu.Unlock()
	}
	return ok, err
}

func (r *expireRecorder) LPush(ctx context.Context, key string, values ...interface{}) (int64, error) {
	left := time.Duration(-1) // no deadline
	if d, ok := ctx.Deadline(); ok {
		left = time.Until(d)
	}
	r.mu.Lock()
	r.deadlines["LPUSH "+key] = left
	delay := r.pushDelay
	r.mu.Unlock()
	time.Sleep(delay)
	if err := ctx.Err(); err != nil { // a real client fails a command on a canceled context
		return 0, err
	}
	return r.MockRedisClient.LPush(ctx, key, values...)
}

func (r *expireRecorder) deadlineFor(cmd string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deadlines[cmd]
}

func (r *expireRecorder) expireFor(key string) (time.Duration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ttl, ok := r.expires[key]
	return ttl, ok
}

// listRedis is a fake Redis with lists that runs the queue's scripts, the writer's and the
// consumer's. What the scripts themselves do is tested on a real Redis.
type listRedis struct {
	*pkgredis.MockRedisClient
	mu    sync.Mutex
	lists map[string][]string // newest first, as LPUSH leaves them
	ttls  map[string]time.Duration
	errs  map[string]error // by script: its Eval fails and changes nothing
	evals map[string]int   // by script
}

func newListRedis() *listRedis {
	return &listRedis{
		MockRedisClient: pkgredis.NewMockRedisClient(),
		lists:           map[string][]string{},
		ttls:            map[string]time.Duration{},
		errs:            map[string]error{},
		evals:           map[string]int{},
	}
}

func (c *listRedis) Unprefixed() pkgredis.RedisClient { return c }

func (c *listRedis) LPush(_ context.Context, key string, values ...interface{}) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.push(key, values...), nil
}

func (c *listRedis) push(key string, values ...interface{}) int64 {
	for _, v := range values {
		c.lists[key] = append([]string{fmt.Sprintf("%s", v)}, c.lists[key]...)
	}
	return int64(len(c.lists[key]))
}

func (c *listRedis) LLen(_ context.Context, key string) (int64, error) {
	return int64(len(c.GetListData(key))), nil
}

func (c *listRedis) GetListData(key string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.lists[key])
}

func (c *listRedis) ttlOf(key string) (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ttl, ok := c.ttls[key]
	return ttl, ok
}

// failScript makes a script fail, or work again with a nil error.
func (c *listRedis) failScript(script string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errs[script] = err
}

func (c *listRedis) evalCount(script string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.evals[script]
}

// removeOldest removes the oldest entry with this value.
func (c *listRedis) removeOldest(key, value string) int64 {
	for i := len(c.lists[key]) - 1; i >= 0; i-- {
		if c.lists[key][i] == value {
			c.lists[key] = slices.Delete(c.lists[key], i, i+1)
			return 1
		}
	}
	return 0
}

func (c *listRedis) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evals[script]++
	if err := c.errs[script]; err != nil {
		return nil, err
	}
	switch script {
	case pushWithTTLScript:
		c.ttls[keys[0]] = time.Duration(args[0].(int64)) * time.Second
		return c.push(keys[0], args[1:]...), nil
	case readOldestScript:
		skip, count, maxBytes := args[0].(int), args[1].(int), args[2].(int)
		oldestFirst := slices.Clone(c.lists[keys[0]])
		slices.Reverse(oldestFirst)
		entries, size := []interface{}{}, 0
		for i := skip; i < len(oldestFirst) && len(entries) < count; i++ {
			size += len(oldestFirst[i])
			if len(entries) > 0 && size > maxBytes {
				break
			}
			entries = append(entries, oldestFirst[i])
		}
		return entries, nil
	case removeScript:
		var removed int64
		for _, value := range args {
			removed += c.removeOldest(keys[0], value.(string))
		}
		return removed, nil
	case deadLetterScript:
		value, ttl := args[0].(string), args[1].(int64)
		if !slices.Contains(c.lists[keys[0]], value) {
			return int64(0), nil
		}
		if !slices.Contains(c.lists[keys[1]], value) {
			c.push(keys[1], value)
		}
		if ttl > 0 {
			c.ttls[keys[1]] = time.Duration(ttl) * time.Second
		}
		return c.removeOldest(keys[0], value), nil
	}
	return nil, errors.New("unexpected script")
}
