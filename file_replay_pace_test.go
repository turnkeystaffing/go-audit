package audit

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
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
	audit   *testAuditServer // health probe and transport; it doesn't see the batches
	clock   *replayClock
	limit   int
	latency time.Duration   // how long an answer takes on the clock
	answer  func(n int) int // status for the n-th request (from 1); nil or 0: 202
	onBatch func()          // called before the answer

	batchMu sync.Mutex
	batches []sentBatch
	stored  map[string]bool
}

func newLimitedAuditServer(t *testing.T, clock *replayClock, limit int) *limitedAuditServer {
	t.Helper()
	s := &limitedAuditServer{audit: newTestAuditServer(t), clock: clock, limit: limit, stored: map[string]bool{}}
	s.audit.batchHandler = s.handleBatch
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
		s.onBatch()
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
	fr, err := NewFileReplayer(DefaultFileReplayConfig(dir), newTestHTTPWriter(t, srv.audit.server.URL), bufTestLogger(&syncBuffer{}))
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

// AC-2: the next run continues with the batch that got no 202.
func TestFileReplay_BatchFails_NextRunContinuesWithIt(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	srv.answer = func(n int) int {
		if n == 3 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 2
	ids := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 9)

	require.Error(t, fr.replayFiles(context.Background()))
	require.Equal(t, ids[:4], sentIDs(srv.sent(), accepted))
	require.NoError(t, fr.replayFiles(context.Background()))

	batches := srv.sent()
	require.Len(t, batches, 6, "5 batches, the third one twice")
	assert.Equal(t, ids[4:6], batches[2].ids)
	assert.Equal(t, ids[4:6], batches[3].ids, "the next run starts with the failed batch")
	assert.Equal(t, ids, sentIDs(batches, accepted), "every event answered with 202 once")
	assert.Empty(t, jsonlFiles(t, dir))
	assert.Empty(t, fr.positions, "dropped with the file")
}

// The position counts bytes and lines, also over lines that hold no event, and a log line names
// the line's number in the file, not in the run.
func TestFileReplay_ContinuesAfterLinesWithoutEvents(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	srv.answer = func(n int) int {
		if n == 2 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	fr := newPacedReplayer(t, dir, srv)
	logs := &syncBuffer{}
	fr.log = bufTestLogger(logs)
	fr.batchSize = 1
	first, second := makeTestFinalEvent(), makeTestFinalEvent()
	line := func(e FinalAuditEvent) string {
		data, err := json.Marshal(e)
		require.NoError(t, err)
		return string(data)
	}
	name := "audit-2026-01-01.jsonl"
	content := "\r\n" + line(first) + "\r\n\n{broken\n" + line(second) // no newline at the end
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
	ageFile(t, filepath.Join(dir, name))

	require.Error(t, fr.replayFiles(context.Background()))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{first.ID.String(), second.ID.String()}, sentIDs(srv.sent(), accepted))
	assert.Equal(t, 2, strings.Count(logs.String(), "malformed JSON line, skipping"), "read again by the second run")
	assert.Equal(t, 2, strings.Count(logs.String(), " line=4 "), "with its line number in the file")
	assert.Contains(t, logs.String(), "events=2", "the summary counts the whole file")
}

// A claimed file someone changed between two runs is sent from the top: the position no longer
// fits it, and an event sent twice is stored once. Each case differs in one property only.
func TestFileReplay_FileChangedBetweenRuns_SentFromTheTop(t *testing.T) {
	const name = "audit-2026-01-01.replay-1700000000000000000.jsonl"
	for what, change := range map[string]func(t *testing.T, path string, before os.FileInfo){
		"time": func(t *testing.T, path string, before os.FileInfo) {
			other := before.ModTime().Add(-time.Second)
			require.NoError(t, os.Chtimes(path, other, other))
		},
		"size": func(t *testing.T, path string, before os.FileInfo) {
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
			require.NoError(t, err)
			_, err = f.WriteString("\n")
			require.NoError(t, err)
			require.NoError(t, f.Close())
			require.NoError(t, os.Chtimes(path, before.ModTime(), before.ModTime()))
		},
		"another file of the same size and time": func(t *testing.T, path string, before os.FileInfo) {
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			tmp := path + ".tmp"
			require.NoError(t, os.WriteFile(tmp, data, 0o600))
			require.NoError(t, os.Chtimes(tmp, before.ModTime(), before.ModTime()))
			require.NoError(t, os.Rename(tmp, path))
		},
	} {
		t.Run(what, func(t *testing.T) {
			dir := t.TempDir()
			srv := newLimitedAuditServer(t, newReplayClock(), 0)
			srv.answer = func(n int) int {
				if n == 2 {
					return http.StatusServiceUnavailable
				}
				return 0
			}
			fr := newPacedReplayer(t, dir, srv)
			fr.batchSize = 1
			ids := writeAgedEvents(t, dir, name, 2)
			path := filepath.Join(dir, name)
			before, err := os.Stat(path)
			require.NoError(t, err)

			require.Error(t, fr.replayFiles(context.Background()))
			change(t, path, before)
			require.NoError(t, fr.replayFiles(context.Background()))
			assert.Equal(t, ids, sentIDs(srv.sent()[2:], accepted), "from the top")
			assert.Empty(t, jsonlFiles(t, dir))
		})
	}
}

// A partly sent file someone removes takes its position with it at the next run.
func TestFileReplay_FileRemovedByHand_PositionDropped(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	srv.answer = func(n int) int {
		if n == 2 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 1
	writeAgedEvents(t, dir, "audit-2026-01-01.replay-1700000000000000000.jsonl", 2)
	require.Error(t, fr.replayFiles(context.Background()))
	require.Len(t, fr.positions, 1)

	require.NoError(t, os.Remove(filepath.Join(dir, "audit-2026-01-01.replay-1700000000000000000.jsonl")))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Empty(t, fr.positions)
}

// A file moved to .failed takes its position with it.
func TestFileReplay_FileQuarantined_PositionDropped(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 1
	fr.maxFileRetries = 2
	name := "audit-2026-01-01.replay-1700000000000000000.jsonl"
	ids := writeAgedEvents(t, dir, name, 2)
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteString(strings.Repeat("x", maxReplayLineSize+1))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	ageFile(t, filepath.Join(dir, name))

	require.Error(t, fr.replayFiles(context.Background()))
	require.Error(t, fr.replayFiles(context.Background()))
	assert.Equal(t, ids, sentIDs(srv.sent(), accepted), "the events before the unreadable line are sent once")
	require.Len(t, fr.positions, 1)
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Empty(t, jsonlFiles(t, dir), "quarantined")
	assert.Empty(t, fr.positions)
}

// A run that got a batch through starts the wait over; one that didn't waits longer each time.
func TestFileReplay_WaitAfterAFailedRun_StartsOverAfterProgress(t *testing.T) {
	dir := t.TempDir()
	clock := newReplayClock()
	srv := newLimitedAuditServer(t, clock, 0)
	srv.answer = func(n int) int {
		switch n {
		case 1, 2, 5, 6: // batch 1 fails twice, then batches 1 and 2 pass and batch 3 fails twice
			return http.StatusServiceUnavailable
		}
		return 0
	}
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 1
	writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 3)

	start := clock.now()
	require.NoError(t, fr.Start(context.Background()))
	t.Cleanup(func() { _ = fr.Shutdown(context.Background()) })
	require.Eventually(t, func() bool { return len(jsonlFiles(t, dir)) == 0 }, 5*time.Second, time.Millisecond)
	require.NoError(t, fr.Shutdown(context.Background()))

	var waits []time.Duration
	last := start
	for _, b := range srv.sent() {
		waits = append(waits, b.at.Sub(last))
		last = b.at
	}
	assert.Equal(t, []time.Duration{
		30 * time.Second, 60 * time.Second, 120 * time.Second, // no progress: doubled
		time.Second,      // same run
		time.Second,      // same run, fails after two batches got through
		30 * time.Second, // starts over
		60 * time.Second, // no progress: doubled
	}, waits)
}

// AC-5: a shutdown lets the request in flight finish and sends nothing after it.
func TestFileReplay_ShutdownDuringARequest_StopsAfterItAndKeepsTheFile(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 1
	ids := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 20)

	stopReplayDuringBatch(t, fr, srv, 2)
	assert.Equal(t, ids[:2], sentIDs(srv.sent(), accepted), "the request in flight was the last one")
	assert.Len(t, jsonlFiles(t, dir), 1, "kept for the next start")
	assert.Empty(t, fr.fileRetries, "not counted")
}

// A file whose last batch was in flight is complete: it is deleted, and the next file is not
// touched.
func TestFileReplay_ShutdownDuringTheLastBatch_NextFileUntouched(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	fr := newPacedReplayer(t, dir, srv)
	ids := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 3)
	writeAgedEvents(t, dir, "audit-2026-01-02.jsonl", 3)

	stopReplayDuringBatch(t, fr, srv, 1)
	assert.Equal(t, ids, sentIDs(srv.sent(), accepted))
	assert.Equal(t, []string{"audit-2026-01-02.jsonl"}, jsonlFiles(t, dir))
}

// waitFor fails the test when ch isn't closed and gets no value within 5 s.
func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out: " + what)
	}
}

// stopReplayDuringBatch starts fr and shuts it down while the audit service answers batch n.
func stopReplayDuringBatch(t *testing.T, fr *FileReplayer, srv *limitedAuditServer, n int) {
	t.Helper()
	reached, answer := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(answer) })
	t.Cleanup(release) // before the server closes, which waits for its handlers
	count := 0
	srv.onBatch = func() {
		if count++; count == n {
			close(reached)
			<-answer
		}
	}
	require.NoError(t, fr.Start(context.Background()))
	waitFor(t, reached, "batch reached the audit service")
	stopped := make(chan error, 1)
	go func() { stopped <- fr.Shutdown(context.Background()) }()
	waitFor(t, fr.stopCh, "shutdown started")
	release()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the replayer didn't stop")
	}
	srv.onBatch = nil
}

// pausedReplay makes fr hang in the pause before its second batch. It returns a channel that is
// closed once fr is there, and a function that ends the pause.
func pausedReplay(fr *FileReplayer) (paused <-chan struct{}, resume func()) {
	inPause, timer := make(chan struct{}), make(chan time.Time)
	var once, resumeOnce sync.Once
	wait := fr.after
	fr.after = func(d time.Duration) <-chan time.Time {
		if d > fr.batchPause {
			return wait(d) // the wait between two runs
		}
		once.Do(func() { close(inPause) })
		return timer
	}
	return inPause, func() { resumeOnce.Do(func() { close(timer) }) }
}

// AC-5: a shutdown doesn't wait for the pause between two batches.
func TestFileReplay_ShutdownDuringThePause_StopsAtOnce(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	fr := newPacedReplayer(t, dir, srv)
	logs := &syncBuffer{}
	fr.log = bufTestLogger(logs)
	fr.batchSize = 1
	ids := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 3)
	paused, _ := pausedReplay(fr) // the pause never ends

	require.NoError(t, fr.Start(context.Background()))
	waitFor(t, paused, "pause before the second batch")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, fr.Shutdown(ctx))
	assert.Equal(t, ids[:1], sentIDs(srv.sent(), accepted))
	assert.Len(t, jsonlFiles(t, dir), 1)
	assert.NotContains(t, logs.String(), "level=WARN", "a shutdown is not a failed replay")
}

// AC-3: a new replayer has no position, so it sends the whole file; the audit service stores the
// repeated events once.
func TestFileReplay_RestartInsideAFile_WholeFileSentAndDeleted(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	before := newPacedReplayer(t, dir, srv)
	before.batchSize = 2
	ids := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 9)
	stopReplayDuringBatch(t, before, srv, 2)
	sentBefore := len(srv.sent())
	require.Equal(t, 4, srv.storedCount())

	after := newPacedReplayer(t, dir, srv)
	after.batchSize = 2
	require.NoError(t, after.Start(context.Background()))
	t.Cleanup(func() { _ = after.Shutdown(context.Background()) })
	require.Eventually(t, func() bool { return len(jsonlFiles(t, dir)) == 0 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, ids, sentIDs(srv.sent()[sentBefore:], accepted), "sent from the top, no event missing")
	assert.Equal(t, len(ids), srv.storedCount(), "each stored once")
}

// AC-7: live events don't wait for the replay, here while it pauses inside a file.
func TestFileReplay_LiveEventDuringAReplay_SentAtOnce(t *testing.T) {
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	cfg := testProducerRouterConfig(t)
	cfg.HTTP.BaseURL = srv.audit.server.URL
	cfg.RouterConfig = DefaultConfig()
	cfg.RouterConfig.FlushInterval = 50 * time.Millisecond
	pr, err := NewProducerRouter(cfg, bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	useClock(pr.Replayer, srv.clock)
	pr.Replayer.batchSize = 1
	ids := writeAgedEvents(t, cfg.FileDir, "audit-2026-01-01.jsonl", 3)
	paused, resume := pausedReplay(pr.Replayer)

	require.NoError(t, pr.Router.Start(context.Background()))
	require.NoError(t, pr.Replayer.Start(context.Background()))
	t.Cleanup(func() {
		_ = pr.Replayer.Shutdown(context.Background())
		_ = pr.Router.Shutdown(context.Background())
	})
	waitFor(t, paused, "pause before the second batch")
	live := makeTestFinalEvent().AuditEvent
	require.NoError(t, pr.Router.Log(context.Background(), &live))
	require.Eventually(t, func() bool { return len(srv.sent()) == 2 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []string{ids[0], live.ID.String()}, sentIDs(srv.sent(), accepted), "before the rest of the file")

	resume()
	require.Eventually(t, func() bool { return srv.storedCount() == 4 }, 5*time.Second, time.Millisecond, "the replay goes on")
}

// A claimed file someone replaced or changed while it was being sent is not the file that was
// sent: it is kept, and the next run sends it.
func TestFileReplay_FileChangedDuringTheRun_KeptAndSentNextRun(t *testing.T) {
	const name = "audit-2026-01-01.replay-1700000000000000000.jsonl"
	for what, change := range map[string]func(t *testing.T, path string, repaired []byte){
		"replaced by a rename": func(t *testing.T, path string, repaired []byte) {
			tmp := path + ".tmp"
			require.NoError(t, os.WriteFile(tmp, repaired, 0o600))
			require.NoError(t, os.Rename(tmp, path))
		},
		"written in place": func(t *testing.T, path string, repaired []byte) {
			require.NoError(t, os.WriteFile(path, repaired, 0o600))
		},
	} {
		t.Run(what, func(t *testing.T) {
			dir := t.TempDir()
			srv := newLimitedAuditServer(t, newReplayClock(), 0)
			fr := newPacedReplayer(t, dir, srv)
			fr.batchSize = 1
			writeAgedEvents(t, dir, name, 2)
			spare := t.TempDir()
			repaired := writeAgedEvents(t, spare, name, 3)
			data, err := os.ReadFile(filepath.Join(spare, name))
			require.NoError(t, err)
			count := 0
			srv.onBatch = func() {
				if count++; count == 2 { // the last batch: the file is read to its end
					change(t, filepath.Join(dir, name), data)
				}
			}

			err = fr.replayFiles(context.Background())
			require.ErrorContains(t, err, "file changed during its replay")
			require.Equal(t, []string{name}, jsonlFiles(t, dir), "kept")
			assert.Empty(t, fr.fileRetries, "not counted against the file")

			ageFile(t, filepath.Join(dir, name))
			sentBefore := len(srv.sent())
			require.NoError(t, fr.replayFiles(context.Background()))
			assert.Equal(t, repaired, sentIDs(srv.sent()[sentBefore:], accepted), "sent from the top")
			assert.Empty(t, jsonlFiles(t, dir))
		})
	}
}

// A sent file is removed without opening it again: it may not be readable any more.
func TestFileReplay_SentFileUnreadable_StillRemoved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove in a read-only directory")
	}
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	fr := newPacedReplayer(t, dir, srv)
	name := "audit-2026-01-01.replay-1700000000000000000.jsonl"
	writeAgedEvents(t, dir, name, 2)
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	require.NoError(t, os.Chmod(dir, 0o500))
	require.ErrorContains(t, fr.replayFiles(context.Background()), "remove file: ")

	require.NoError(t, os.Chmod(dir, 0o700))
	require.NoError(t, os.Chmod(filepath.Join(dir, name), 0))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Len(t, srv.sent(), 1, "nothing sent again")
	assert.Empty(t, jsonlFiles(t, dir))
}

// A failed batch forces a new health check: the replayer doesn't send into a service that is
// down because a healthy answer is still cached (30 s).
func TestFileReplay_BatchFails_HealthCheckedBeforeTheNext(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	srv.answer = func(int) int { return http.StatusServiceUnavailable }
	srv.onBatch = func() { srv.audit.healthy.Store(false) }
	fr := newPacedReplayer(t, dir, srv)
	writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 1)

	require.NoError(t, fr.Start(context.Background()))
	t.Cleanup(func() { _ = fr.Shutdown(context.Background()) })
	require.Eventually(t, func() bool { return srv.audit.healthProbes.Load() >= 2 }, 5*time.Second, time.Millisecond)
	require.NoError(t, fr.Shutdown(context.Background()))
	assert.Len(t, srv.sent(), 1, "no batch while the service is unhealthy")
}

// A canceled context ends the pause too.
func TestFileReplay_ContextCanceledDuringThePause_StopsAtOnce(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 1
	ids := writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 3)
	paused, _ := pausedReplay(fr) // the pause never ends

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, fr.Start(ctx))
	waitFor(t, paused, "pause before the second batch")
	cancel()
	waitFor(t, fr.doneCh, "replayer stopped")
	assert.Equal(t, ids[:1], sentIDs(srv.sent(), accepted))
	assert.Len(t, jsonlFiles(t, dir), 1)
}

// AC-4 with a replayer as producers build it: the real clock and the real pause.
func TestFileReplay_RealClock_PausesBetweenBatches(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	cfg := DefaultFileReplayConfig(dir)
	cfg.BatchSize = 1
	fr, err := NewFileReplayer(cfg, newTestHTTPWriter(t, srv.server.URL), bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 2)

	start := time.Now()
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.GreaterOrEqual(t, time.Since(start), time.Second)
	assert.Equal(t, int32(2), srv.batchCalls.Load())
}
