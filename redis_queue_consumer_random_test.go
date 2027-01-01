package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pkgredis "github.com/turnkeystaffing/go-redis"
)

// randomSeedsEnv sets how many seeds TestRedisQueueConsumer_RandomFailures runs, e.g. 10000.
const randomSeedsEnv = "AUDIT_RANDOM_SEEDS"

// faults makes a call fail at random. It is off until set.
type faults struct {
	mu     sync.Mutex
	random *rand.Rand
	odds   map[string][]float64 // by what is called: how likely each kind of fault is
}

func (f *faults) set(odds map[string][]float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.odds = odds
}

// pick returns the kind of fault for a call, or -1, and how long a slow one takes.
func (f *faults) pick(call string) (int, time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delay := time.Duration(f.random.Intn(6000)) * time.Millisecond
	x := f.random.Float64()
	for kind, odds := range f.odds[call] {
		if x -= odds; x < 0 {
			return kind, delay
		}
	}
	return -1, delay
}

// faultyRedis is a listRedis whose scripts fail, lose their answer, hang, are slow, run after the
// client gave up, or run twice because the client sent them again.
type faultyRedis struct {
	*listRedis
	*faults
}

func (c faultyRedis) Unprefixed() pkgredis.RedisClient { return c }

func (c faultyRedis) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	kind, delay := c.pick(script)
	wait := func(d time.Duration) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
			return nil
		}
	}
	switch kind {
	case 0:
		return nil, errRedis
	case 1:
		_, _ = c.listRedis.Eval(ctx, script, keys, args...)
		return nil, errRedis
	case 2:
		return nil, wait(time.Hour)
	case 3:
		if err := wait(delay); err != nil {
			return nil, err
		}
	case 4:
		go func() {
			time.Sleep(delay + queueCommandTimeout)
			_, _ = c.listRedis.Eval(context.Background(), script, keys, args...)
		}()
		return nil, wait(time.Hour)
	case 5:
		_, _ = c.listRedis.Eval(ctx, script, keys, args...)
	}
	return c.listRedis.Eval(ctx, script, keys, args...)
}

// faultyStore is a fakeStore that fails, also after it has stored a part, or is slow.
type faultyStore struct {
	*fakeStore
	*faults
}

func (s faultyStore) Store(ctx context.Context, events []*AuditEvent) ([]int, error) {
	switch kind, delay := s.pick("store"); kind {
	case 0:
		return nil, errRedis
	case 1:
		_, _ = s.fakeStore.Store(ctx, events[:len(events)/2])
		return nil, errRedis
	case 2:
		time.Sleep(delay)
	}
	return s.fakeStore.Store(ctx, events)
}

// Whatever fails, in any combination, with one or two consumers: once everything works again the queue
// is empty within a minute, each valid event is stored once, and each refused one is in the
// dead-letter list once. A failing seed is named, and has the same entries and the same odds each time;
// with two consumers, which of them runs first at the same moment can still differ.
func TestRedisQueueConsumer_RandomFailures(t *testing.T) {
	seeds := 150
	if n, err := strconv.Atoi(os.Getenv(randomSeedsEnv)); err == nil {
		seeds = n
	}
	for seed := range seeds {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { runRandomFailures(t, rand.New(rand.NewSource(int64(seed)))) })
		})
	}
}

func runRandomFailures(t *testing.T, random *rand.Rand) {
	fault := &faults{random: rand.New(rand.NewSource(random.Int63()))}
	client := faultyRedis{newListRedis(), fault}
	store := faultyStore{&fakeStore{refuse: map[string]bool{"refused": true}}, fault}

	valid, refused := map[uuid.UUID]bool{}, map[string]bool{}
	var pushed []string
	push := func(n int) {
		for range n {
			event := FinalAuditEvent{AuditEvent: AuditEvent{ID: uuid.New(), Action: "valid", ContextData: map[string]interface{}{"service": testServiceName}}}
			kind := random.Intn(20)
			switch kind {
			case 0:
				event.Action = "refused"
			case 1:
				delete(event.ContextData, "service")
			case 2:
				if random.Intn(20) == 0 {
					event.ContextData["blob"] = strings.Repeat("x", 900<<10)
				}
			}
			data, err := json.Marshal(event)
			require.NoError(t, err)
			entry := string(data)
			switch {
			case kind == 3:
				entry = []string{"", "{broken", strings.Repeat("x", maxQueuedEventSize+1+random.Intn(3))}[random.Intn(3)]
			case kind == 4 && len(pushed) > 0:
				entry = pushed[random.Intn(len(pushed))] // queued twice
			case kind <= 1:
				refused[entry] = true
				pushed = append(pushed, entry)
			default:
				valid[event.ID] = true
				pushed = append(pushed, entry)
			}
			_, _ = client.LPush(context.Background(), "test:queue", entry)
		}
	}

	push(random.Intn(400))
	for range 1 + random.Intn(2) {
		startConsumer(t, client, store, nil)
		time.Sleep(time.Duration(random.Intn(3000)) * time.Millisecond)
	}
	for range 1 + random.Intn(5) {
		odds := map[string][]float64{}
		for _, call := range []string{readOldestScript, removeScript, removeOversizedScript, deadLetterScript, "store"} {
			kinds := 6
			if call == "store" {
				kinds = 3
			}
			odds[call] = make([]float64, kinds)
			switch random.Intn(4) {
			case 0: // it works
			case 1: // always the same fault
				odds[call][random.Intn(kinds)] = 1
			default:
				for kind := range odds[call] {
					odds[call][kind] = random.Float64() / 8
				}
			}
		}
		fault.set(odds)
		for range random.Intn(8) {
			time.Sleep(time.Duration(random.Intn(15_000)) * time.Millisecond)
			push(random.Intn(100))
		}
	}

	fault.set(nil)
	time.Sleep(time.Minute)
	assert.Empty(t, client.GetListData("test:queue"))
	stored := store.getEvents()
	assert.Len(t, stored, len(valid))
	for _, event := range stored {
		assert.True(t, valid[event.ID])
	}
	assert.ElementsMatch(t, slices.Collect(maps.Keys(refused)), client.GetListData(DefaultFallbackDeadLetterKey))
}
