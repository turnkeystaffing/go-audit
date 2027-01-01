package audit

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"slices"
	"strings"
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
	errs  map[string]error         // by script: its Eval fails and changes nothing
	bad   string                   // an Eval that is sent an entry with this text fails and changes nothing
	hangs map[string]bool          // by script, "" for all: Redis doesn't answer, so an Eval waits until its context ends
	delay time.Duration            // how long each Eval takes
	twice map[string]bool          // by script: an Eval runs twice, as when the client sends it again after a lost answer
	reads int                      // when set, a read that would return more entries isn't answered in time
	nth   int                      // when set, every nth read fails
	sends int                      // when set, an Eval that is sent more bytes of entries isn't answered in time
	last  time.Time                // when the last Eval started
	gap   time.Duration            // the longest time between two
	lost  map[string]error         // by script: its Eval does its work and then fails
	evals map[string]int           // by script
	limit map[string]time.Duration // by script: time its last Eval had left (-1 = no deadline)
}

func newListRedis() *listRedis {
	return &listRedis{
		MockRedisClient: pkgredis.NewMockRedisClient(),
		lists:           map[string][]string{},
		ttls:            map[string]time.Duration{},
		errs:            map[string]error{},
		lost:            map[string]error{},
		limit:           map[string]time.Duration{},
		evals:           map[string]int{},
		hangs:           map[string]bool{},
		twice:           map[string]bool{},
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

// loseAnswer makes a script do its work and then fail, as when the connection breaks before Redis
// answers; a nil error ends that.
func (c *listRedis) loseAnswer(script string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lost[script] = err
}

// hang makes Redis stop answering a script, or all of them (""), or answer again.
func (c *listRedis) hang(script string, hangs bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hangs[script] = hangs
}

// longestGap returns the longest time between the starts of two Evals, or since the last one.
func (c *listRedis) longestGap() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return max(c.gap, time.Since(c.last))
}

func (c *listRedis) evalCount(script string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.evals[script]
}

// removeOldest removes the oldest entry with this value.
func (c *listRedis) removeOldest(key, value string) int64 {
	if i := c.find(key, value, len(c.lists[key])); i >= 0 {
		c.lists[key] = slices.Delete(c.lists[key], i, i+1)
		return 1
	}
	return 0
}

// find returns the index of the oldest entry with this value among the depth oldest, or -1.
func (c *listRedis) find(key, value string, depth int) int {
	list := c.lists[key]
	for i := len(list) - 1; i >= max(0, len(list)-depth); i-- {
		if list[i] == value {
			return i
		}
	}
	return -1
}

func (c *listRedis) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.last.IsZero() {
		c.gap = max(c.gap, time.Since(c.last))
	}
	c.last = time.Now()
	c.evals[script]++
	c.limit[script] = -1
	if deadline, ok := ctx.Deadline(); ok {
		c.limit[script] = time.Until(deadline)
	}
	if c.nth > 0 && script == readOldestScript && c.evals[script]%c.nth == 0 {
		return nil, errRedis
	}
	wait, sent := c.delay, 0
	for _, arg := range args {
		entry, _ := arg.(string)
		sent += len(entry)
	}
	if c.sends > 0 && sent > c.sends {
		wait = time.Hour
	}
	if c.hangs[""] || c.hangs[script] || script == readOldestScript && c.reads > 0 && min(args[1].(int), len(c.lists[keys[0]])-args[0].(int)) > c.reads {
		wait = time.Hour
	}
	if wait > 0 {
		c.mu.Unlock() // others may go on
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
		c.mu.Lock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if err := c.errs[script]; err != nil {
		return nil, err
	}
	for _, arg := range args {
		if entry, _ := arg.(string); c.bad != "" && strings.Contains(entry, c.bad) {
			return nil, errRedis
		}
	}
	reply, err := c.run(script, keys, args)
	if c.twice[script] {
		reply, err = c.run(script, keys, args)
	}
	if lost := c.lost[script]; lost != nil {
		return nil, lost
	}
	return reply, err
}

func (c *listRedis) run(script string, keys []string, args []interface{}) (interface{}, error) {
	queue := keys[0]
	switch script {
	case pushWithTTLScript:
		c.ttls[queue] = time.Duration(args[0].(int64)) * time.Second
		return c.push(queue, args[1:]...), nil
	case readOldestScript:
		skip, count, maxBytes, maxSize := args[0].(int), args[1].(int), args[2].(int), args[3].(int)
		list, entries, size := c.lists[queue], []interface{}{}, 0
		for i := len(list) - 1 - skip; i >= 0 && len(entries) < count; i-- {
			if len(list[i]) > maxSize {
				if len(entries) == 0 {
					entries = append(entries, []interface{}{int64(len(list[i])), oversizedHash(list[i])})
				}
				return entries, nil
			}
			if size += len(list[i]); size > maxBytes {
				break
			}
			entries = append(entries, list[i])
		}
		return entries, nil
	case removeScript:
		removed := []interface{}{}
		for i, value := range args[1:] {
			if c.find(queue, value.(string), args[0].(int)) >= 0 {
				c.removeOldest(queue, value.(string))
				removed = append(removed, int64(i))
			}
		}
		return removed, nil
	case removeOversizedScript:
		for i := len(c.lists[queue]) - 1; i >= max(0, len(c.lists[queue])-args[0].(int)); i-- {
			if entry := c.lists[queue][i]; len(entry) == args[1].(int) && oversizedHash(entry) == args[2].(string) {
				c.lists[queue] = slices.Delete(c.lists[queue], i, i+1)
				return int64(1), nil
			}
		}
		return int64(0), nil
	case deadLetterScript:
		depth, value, ttl := args[0].(int), args[1].(string), args[2].(int64)
		if c.find(queue, value, depth) < 0 {
			return int64(0), nil
		}
		if !slices.Contains(c.lists[keys[1]], value) {
			c.push(keys[1], value)
			if ttl > 0 {
				c.ttls[keys[1]] = time.Duration(ttl) * time.Second
			}
		}
		return c.removeOldest(queue, value), nil
	}
	return nil, errors.New("unexpected script")
}

// oversizedHash is what the scripts call hash.
func oversizedHash(entry string) string {
	const part = 64 << 10
	return fmt.Sprintf("%x", sha1.Sum([]byte(entry[:min(part, len(entry))]+entry[max(0, len(entry)-part):])))
}
