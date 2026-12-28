package audit

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AIN-356: a fallback file is sent completely whatever its size, at a pace that leaves the audit
// service's rate limit to live events.

// replayClock is a controlled clock: a wait ends at once and moves the time forward by its length.
type replayClock struct {
	mu sync.Mutex
	t  time.Time
}

func newReplayClock() *replayClock {
	return &replayClock{t: time.Date(2026, 1, 3, 12, 0, 0, 0, time.UTC)}
}

func (c *replayClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *replayClock) advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return c.t
}

func (c *replayClock) after(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	ch <- c.advance(d)
	return ch
}

// sentBatch is one request to the batch endpoint, as the audit service saw it.
type sentBatch struct {
	at     time.Time
	status int
	ids    []string
}

// limitedAuditServer is a testAuditServer on a controlled clock that answers 429 to every batch
// over limit within 60 s (0: no limit), like the audit service's batch_rate_limit_per_minute. It
// stores an event once however often it arrives (AIN-349).
type limitedAuditServer struct {
	*testAuditServer
	clock   *replayClock
	limit   int
	latency time.Duration      // how long an answer takes on the clock
	answer  func(n int) int    // status for the n-th request (from 1); nil or 0: 202
	onBatch func(b *sentBatch) // called before the answer

	batchMu sync.Mutex
	batches []sentBatch
	stored  map[string]bool
}

func newLimitedAuditServer(t *testing.T, clock *replayClock, limit int) *limitedAuditServer {
	t.Helper()
	s := &limitedAuditServer{testAuditServer: newTestAuditServer(t), clock: clock, limit: limit, stored: map[string]bool{}}
	s.batchHandler = s.handleBatch
	return s
}

func (s *limitedAuditServer) handleBatch(w http.ResponseWriter, r *http.Request) {
	var req httpBatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	b := sentBatch{at: s.clock.now(), status: http.StatusAccepted}
	for _, e := range req.Events {
		b.ids = append(b.ids, e.EventID)
	}

	s.batchMu.Lock()
	accepted := 0
	for _, earlier := range s.batches {
		if earlier.status == http.StatusAccepted && b.at.Sub(earlier.at) < time.Minute {
			accepted++
		}
	}
	if s.answer != nil {
		if status := s.answer(len(s.batches) + 1); status != 0 {
			b.status = status
		}
	}
	if s.limit > 0 && accepted >= s.limit {
		b.status = http.StatusTooManyRequests
	}
	s.batches = append(s.batches, b)
	if b.status == http.StatusAccepted {
		for _, id := range b.ids {
			s.stored[id] = true
		}
	}
	s.batchMu.Unlock()

	if s.onBatch != nil {
		s.onBatch(&b)
	}
	s.clock.advance(s.latency)
	w.WriteHeader(b.status)
}

func (s *limitedAuditServer) sent() []sentBatch {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	return append([]sentBatch(nil), s.batches...)
}

func (s *limitedAuditServer) storedCount() int {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	return len(s.stored)
}

// sentIDs lists the event ids of the batches that match, in the order they arrived.
func sentIDs(batches []sentBatch, match func(sentBatch) bool) []string {
	var ids []string
	for _, b := range batches {
		if match(b) {
			ids = append(ids, b.ids...)
		}
	}
	return ids
}

func accepted(b sentBatch) bool { return b.status == http.StatusAccepted }

// newPacedReplayer has production's intervals and pause, on the controlled clock.
func newPacedReplayer(t *testing.T, dir string, srv *limitedAuditServer) *FileReplayer {
	t.Helper()
	fr, err := NewFileReplayer(DefaultFileReplayConfig(dir), newTestHTTPWriter(t, srv.server.URL), bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	useClock(fr, srv.clock)
	return fr
}

func useClock(fr *FileReplayer, clock *replayClock) {
	fr.now, fr.after = clock.now, clock.after
}

// writeAgedEvents writes a file of n events the replayer can claim and returns their ids.
func writeAgedEvents(t *testing.T, dir, name string, n int) []string {
	t.Helper()
	events := make([]FinalAuditEvent, n)
	ids := make([]string, n)
	for i := range events {
		events[i] = makeTestFinalEvent()
		ids[i] = events[i].ID.String()
	}
	writeTestJSONL(t, dir, name, events)
	ageFile(t, filepath.Join(dir, name))
	return ids
}

// AC-1: a file with more batches than the audit service takes per minute, and the file after it.
func TestFileReplay_FileLargerThanTheRateLimit_AllFilesSentOnceAndDeleted(t *testing.T) {
	dir := t.TempDir()
	clock := newReplayClock()
	srv := newLimitedAuditServer(t, clock, 100)
	fr := newPacedReplayer(t, dir, srv)
	want := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 25_000)
	want = append(want, writeAgedEvents(t, dir, "audit-2026-01-02.jsonl", 150)...)

	start := clock.now()
	require.NoError(t, fr.Start(context.Background()))
	t.Cleanup(func() { _ = fr.Shutdown(context.Background()) })
	require.Eventually(t, func() bool { return len(jsonlFiles(t, dir)) == 0 }, 20*time.Second, 5*time.Millisecond, "both files are deleted")
	require.NoError(t, fr.Shutdown(context.Background()))

	batches := srv.sent()
	assert.Equal(t, want, sentIDs(batches, func(sentBatch) bool { return true }), "every event sent once, in order")
	assert.Equal(t, len(want), srv.storedCount())
	assert.Less(t, batches[len(batches)-1].at.Sub(start), 10*time.Minute, "Performance: 25,000 events within 10 minutes")
}

// AC-4: at least one second from an answer to the next batch, also between files, after a failed
// batch (the HTTPWriter's own quick retries would break it) and between runs.
func TestFileReplay_AtMostOneBatchPerSecond(t *testing.T) {
	dir := t.TempDir()
	clock := newReplayClock()
	srv := newLimitedAuditServer(t, clock, 0)
	srv.latency = 300 * time.Millisecond
	srv.answer = func(n int) int {
		if n == 3 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	fr := newPacedReplayer(t, dir, srv)
	fr.httpWriter.maxRetries = 3
	fr.checkInterval = 10 * time.Millisecond // the pause holds across runs, whatever the interval
	fr.batchSize = 2
	writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 9)
	writeAgedEvents(t, dir, "audit-2026-01-02.jsonl", 3)

	require.NoError(t, fr.Start(context.Background()))
	t.Cleanup(func() { _ = fr.Shutdown(context.Background()) })
	require.Eventually(t, func() bool { return len(jsonlFiles(t, dir)) == 0 }, 5*time.Second, time.Millisecond)
	require.NoError(t, fr.Shutdown(context.Background()))

	batches := srv.sent()
	require.GreaterOrEqual(t, len(batches), 8)
	for i := 1; i < len(batches); i++ {
		answered := batches[i-1].at.Add(srv.latency)
		assert.GreaterOrEqual(t, batches[i].at.Sub(answered), time.Second, "batch %d after the answer to batch %d", i+1, i)
	}
}
