package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AIN-356 AC-13 to AC-16: undeliverable lines, failed writes, restarts and size rotation.

// Lines that can't be delivered are kept in .failed, once, and every other event of the file is sent:
// a line over 1 MiB, ones that aren't events, and an event the audit service refuses.
func TestFileReplay_UndeliverableLines_SetAsideAndTheOthersSent(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	good, refused, last := makeTestFinalEvent(), makeTestFinalEvent(), makeTestFinalEvent()
	var stored []string
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		var req httpBatchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		resp := httpIngestionResponse{}
		for i, e := range req.Events {
			if e.EventID == refused.ID.String() {
				resp.Rejected++
				resp.Errors = append(resp.Errors, httpIngestionError{Index: &i, EventID: e.EventID, Reason: "metadata: too long"})
				continue
			}
			resp.Accepted++
			stored = append(stored, e.EventID)
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(resp)
	}
	line := func(e FinalAuditEvent) string {
		data, err := json.Marshal(e)
		require.NoError(t, err)
		return string(data)
	}
	tooLong := strings.Repeat("x", maxReplayLineSize)
	path := filepath.Join(dir, "audit-2026-01-01.jsonl")
	require.NoError(t, os.WriteFile(path, []byte(strings.Join([]string{line(good), tooLong, line(refused), "{half", "null", `{"other":1}`, line(last)}, "\n")), 0o600))
	ageFile(t, path)

	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.remove = func(string) error { return os.ErrPermission } // then neither the next run nor a new
	require.Error(t, fr.replayFiles(context.Background()))     // process may set them aside again
	require.Error(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{good.ID.String(), last.ID.String()}, stored)
	fr = newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	require.NoError(t, fr.replayFiles(context.Background()))

	aside := setAsideLines(t, dir)
	assert.ElementsMatch(t, []string{tooLong, line(refused), "{half", "null", `{"other":1}`}, aside)
	assert.Empty(t, jsonlFiles(t, dir))
}

// A file whose lines can't be set aside is kept, and only that is tried again.
func TestFileReplay_SettingAsideFails_FileKept(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	path := writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteString("{half\n")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	ageFile(t, path)
	blocker := filepath.Join(dir, ".failed")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600)) // a file where the directory should be

	require.ErrorContains(t, fr.replayFiles(context.Background()), "set lines aside: ")
	assert.Len(t, jsonlFiles(t, dir), 1, "kept")
	assert.Empty(t, fr.fileRetries, "not counted")
	require.NoError(t, os.Remove(blocker))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{"{half"}, setAsideLines(t, dir))
	assert.Equal(t, int32(1), srv.batchCalls.Load(), "nothing sent again")
	assert.Empty(t, jsonlFiles(t, dir))
}

// newRouterOn starts a router with the writers, the first one critical.
func newRouterOn(t *testing.T, cfg *AuditConfig, writers ...AuditWriter) *AuditRouter {
	t.Helper()
	router := NewAuditRouter(cfg, bufTestLogger(&syncBuffer{}), testNoopRedis())
	for i, w := range writers {
		router.RegisterWriter(w, i == 0)
	}
	require.NoError(t, router.Start(context.Background()))
	t.Cleanup(func() { _ = router.Shutdown(context.Background()) })
	return router
}

func newFailingWriter(name string) *MockWriter {
	w := NewMockWriter(name)
	w.SetWriteBatchError(errors.New("down"))
	return w
}

// An event that is stored nowhere is never reported as stored, also when the last writer is the file,
// whose WriteBatch hides a failed write: a critical event is refused, a batch counts as lost.
func TestRouter_FileWriteFails_EventNotReportedStored(t *testing.T) {
	fanOut := createTestConfig()
	fanOut.DispatchStrategy = DispatchFanOut
	for name, cfg := range map[string]*AuditConfig{"chain": createChainTestConfig(), "fan-out": fanOut} {
		t.Run(name, func(t *testing.T) {
			fw, err := NewFileWriter(t.TempDir(), "daily", 0, bufTestLogger(&syncBuffer{}))
			require.NoError(t, err)
			router := newRouterOn(t, cfg, newFailingWriter("http"), fw)
			t.Cleanup(breakWrites(t, fw))

			critical := createTestEvent()
			critical.Critical = true
			require.ErrorContains(t, router.Log(context.Background(), critical), "critical audit event rejected")
			require.Error(t, router.LogCritical(context.Background(), createTestEvent()))
			lost := router.metrics.EventsLost.Load()
			require.NoError(t, router.Log(context.Background(), createTestEvent()), "taken into the buffer")
			require.Eventually(t, func() bool { return router.metrics.EventsLost.Load() == lost+1 }, 15*time.Second, 5*time.Millisecond)
			assert.Zero(t, router.metrics.EventsProcessed.Load())
		})
	}
}

// Of a batch the file takes only in part, only the missing events count as lost.
func TestRouter_FileTakesPartOfABatch_OnlyTheRestLost(t *testing.T) {
	bad := makeTestFinalEvent()
	bad.EnrichmentMetadata = map[string]interface{}{"enrichment.bad": make(chan int)}
	fw, err := NewFileWriter(t.TempDir(), "daily", 0, bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	router := newRouterOn(t, createChainTestConfig(), newFailingWriter("http"), fw)

	router.processBatchChain([]AuditWriter{fw}, []FinalAuditEvent{makeTestFinalEvent(), bad, makeTestFinalEvent()})
	assert.Equal(t, uint64(1), router.metrics.EventsLost.Load())
	assert.Equal(t, uint64(1), router.metrics.EventsFailed.Load())
	assert.Equal(t, uint64(2), router.metrics.EventsProcessed.Load())
}

// A fan-out event is an error when no writer stored it, also without a critical writer.
func TestLogCritical_FanOutNoWriterStoresIt_Error(t *testing.T) {
	cfg := createTestConfig()
	cfg.DispatchStrategy = DispatchFanOut
	router := NewAuditRouter(cfg, bufTestLogger(&syncBuffer{}), testNoopRedis())
	first, second := newFailingWriter("first"), newFailingWriter("second")
	router.RegisterWriter(first, false)
	router.RegisterWriter(second, false)
	require.ErrorContains(t, router.LogCritical(context.Background(), createTestEvent()), "all 2 writers failed")

	second.SetWriteBatchError(nil)
	require.NoError(t, router.LogCritical(context.Background(), createTestEvent()), "one stored it")
}

// With a full buffer a fan-out event counts as received once.
func TestLog_BufferFullWithFanOut_CountedOnce(t *testing.T) {
	cfg := createTestConfig()
	cfg.DispatchStrategy = DispatchFanOut
	router := NewAuditRouter(cfg, bufTestLogger(&syncBuffer{}), testNoopRedis())
	router.RegisterWriter(NewMockWriter("first"), true)
	router.started.Store(true) // no worker: the buffer stays full
	for router.BufferLen() < router.BufferCap() {
		require.NoError(t, router.Log(context.Background(), createTestEvent()))
	}
	received := router.metrics.EventsReceived.Load()
	require.NoError(t, router.Log(context.Background(), createTestEvent()))
	assert.Equal(t, received+1, router.metrics.EventsReceived.Load())
}

// A replayer whose Shutdown timed out can't be started again while the old replay is still running.
func TestFileReplay_StartAfterShutdownTimedOut_WaitsForTheOldReplay(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	arrived, answered := make(chan struct{}, 10), make(chan struct{})
	answer := sync.OnceFunc(func() { close(answered) })
	t.Cleanup(answer) // before the server closes, which waits for its handlers
	srv.batchHandler = func(w http.ResponseWriter, _ *http.Request) {
		arrived <- struct{}{}
		<-answered
		w.WriteHeader(http.StatusAccepted)
	}
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.checkInterval = time.Millisecond
	writeAgedEvents(t, dir, "audit-2026-01-01.jsonl", 1)
	require.NoError(t, fr.Start(context.Background()))
	waitFor(t, arrived, "the batch")

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, fr.Shutdown(expired), context.Canceled)
	require.ErrorContains(t, fr.Start(context.Background()), "still stopping")
	require.ErrorIs(t, fr.Shutdown(expired), context.Canceled, "still not stopped")
	answer()
	require.NoError(t, fr.Shutdown(context.Background()), "waits for the old replay")
	require.NoError(t, fr.Start(context.Background()))
	require.NoError(t, fr.Shutdown(context.Background()))
}

// Size rotation starts a new file when one is full. The files are replayed in the order they were
// written, also when an earlier one was taken before the writer goes on or starts again.
func TestFileWriter_SizeRotation_ReplayedInOrder(t *testing.T) {
	dir := t.TempDir()
	newWriter := func() *FileWriter {
		fw, err := NewFileWriter(dir, "size", 1000, bufTestLogger(&syncBuffer{}))
		require.NoError(t, err)
		setWriterDay(fw, 2)
		return fw
	}
	fw := newWriter()
	var want []string
	write := func(n int) {
		batch := make([]FinalAuditEvent, n)
		for i := range batch {
			batch[i] = makeTestFinalEvent()
			want = append(want, batch[i].ID.String())
		}
		require.NoError(t, fw.writeBatch(context.Background(), batch))
	}
	write(12)
	files := jsonlFiles(t, dir)
	require.Greater(t, len(files), 2)
	for _, name := range files {
		info, err := os.Stat(filepath.Join(dir, name))
		require.NoError(t, err)
		assert.Less(t, info.Size(), int64(2500), "full after one event over the limit")
	}

	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	srv.answer = failRequest(2)
	fr := newPacedReplayer(t, dir, srv)
	age := func() {
		for _, name := range jsonlFiles(t, dir) {
			ageFile(t, filepath.Join(dir, name))
		}
	}
	age()
	require.Error(t, fr.replayFiles(context.Background()), "only the first file is sent")
	write(4)
	require.NoError(t, fw.Shutdown(context.Background()))
	fw = newWriter()
	write(1)
	require.NoError(t, fw.Shutdown(context.Background()))
	age()
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, want, sentIDs(srv.sent(), accepted))
	assert.Empty(t, jsonlFiles(t, dir))
}

// A file that fills up inside a batch is synced before it is closed: its events are lost when that fails.
func TestFileWriter_SizeRotation_SyncFails_Reported(t *testing.T) {
	fw, err := NewFileWriter(t.TempDir(), "size", 1, bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	breakSync(t, fw)
	err = fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent(), makeTestFinalEvent()})
	require.ErrorContains(t, err, "sync file")
	assert.Equal(t, 1, lostOf(err, 2), "the second event is in a new file")
}

// A failed sync makes the next Health check the directory again.
func TestFileWriter_SyncFails_HealthCheckedAgain(t *testing.T) {
	fw := newClaimTestWriter(t, t.TempDir())
	require.NoError(t, fw.Health(context.Background()))
	breakSync(t, fw)
	require.ErrorContains(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}), "sync file")
	assert.True(t, fw.lastHealthAt.IsZero())
}

// The audit service names a refused event by its ID or its index. When it doesn't name them all, the
// whole batch counts as refused, so none is lost.
func TestRefusedIndexes(t *testing.T) {
	events := []FinalAuditEvent{makeTestFinalEvent(), makeTestFinalEvent(), makeTestFinalEvent()}
	twice := []FinalAuditEvent{events[0], events[0]}
	second := 1
	assert.Equal(t, []int{1}, refusedIndexes(httpIngestionResponse{Rejected: 1, Errors: []httpIngestionError{{EventID: events[0].ID.String(), Index: &second}}}, twice), "the index tells two events with one ID apart")
	assert.Equal(t, []int{0, 1}, refusedIndexes(httpIngestionResponse{Rejected: 1, Errors: []httpIngestionError{{EventID: events[0].ID.String()}}}, twice), "without it both are kept")
	at := func(i int) *int { return &i }
	id := func(i int) string { return events[i].ID.String() }
	for name, tc := range map[string]struct {
		answer httpIngestionResponse
		want   []int
	}{
		"none":              {httpIngestionResponse{Accepted: 3}, nil},
		"by ID":             {httpIngestionResponse{Rejected: 1, Errors: []httpIngestionError{{EventID: id(1)}}}, []int{1}},
		"ID before index":   {httpIngestionResponse{Rejected: 1, Errors: []httpIngestionError{{EventID: id(2), Index: at(0)}}}, []int{2}},
		"by index":          {httpIngestionResponse{Rejected: 2, Errors: []httpIngestionError{{Index: at(2)}, {Index: at(0)}}}, []int{0, 2}},
		"not named":         {httpIngestionResponse{Rejected: 1}, []int{0, 1, 2}},
		"no index":          {httpIngestionResponse{Rejected: 1, Errors: []httpIngestionError{{Reason: "x"}}}, []int{0, 1, 2}},
		"same index twice":  {httpIngestionResponse{Rejected: 2, Errors: []httpIngestionError{{Index: at(0)}, {Index: at(0)}}}, []int{0, 1, 2}},
		"out of range":      {httpIngestionResponse{Rejected: 1, Errors: []httpIngestionError{{Index: at(3)}}}, []int{0, 1, 2}},
		"error not counted": {httpIngestionResponse{Errors: []httpIngestionError{{Index: at(1)}}}, []int{1}},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, refusedIndexes(tc.answer, events)) })
	}
}

// Unreadable lines in a row take one span, however many there are, and are all kept.
func TestFileReplay_ManyUnreadableLines_OneSpan(t *testing.T) {
	var spans []lineSpan
	for i := range int64(1000) {
		spans = addSpan(spans, lineSpan{offset: 2 * i, length: 2, lines: 1})
	}
	assert.Equal(t, []lineSpan{{offset: 0, length: 2000, lines: 1000}}, spans)
}

// Broken lines with blank ones between them take one span too, and a position saved after one batch
// doesn't change with the next.
func TestFileReplay_BrokenLinesInEveryBatch_PositionKeepsItsOwn(t *testing.T) {
	dir := t.TempDir()
	srv := newLimitedAuditServer(t, newReplayClock(), 0)
	srv.answer = failRequest(3)
	fr := newPacedReplayer(t, dir, srv)
	fr.batchSize = 1
	name := "audit-2026-01-01.replay-1700000000000000000.jsonl"
	var content strings.Builder
	for i := range 4 {
		data, err := json.Marshal(makeTestFinalEvent())
		require.NoError(t, err)
		fmt.Fprintf(&content, "{a%d\n\n{b%d\n%s\n", i, i, data)
	}
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte(content.String()), 0o600))
	ageFile(t, path)

	require.Error(t, fr.replayFiles(context.Background()), "the third batch fails")
	assert.Len(t, fr.positions[name].aside, 2, "one span for each batch sent")
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{"{a0", "{b0", "{a1", "{b1", "{a2", "{b2", "{a3", "{b3"}, setAsideLines(t, dir))
}

// Other lines set aside under the same source name are never overwritten.
func TestFileReplay_SetAside_KeepsEarlierLines(t *testing.T) {
	dir := t.TempDir()
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, newTestAuditServer(t).server.URL))
	path := filepath.Join(dir, "audit-2026-01-01.replay-1700000000000000000.jsonl")
	for _, line := range []string{"{one\n", "{two\n", "{two\n"} {
		require.NoError(t, os.WriteFile(path, []byte(line), 0o600))
		ageFile(t, path)
		require.NoError(t, fr.replayFiles(context.Background()))
	}
	assert.ElementsMatch(t, []string{"{one", "{two"}, setAsideLines(t, dir))
}

// The copy doesn't depend on the batches: a new process with another batch size writes the same file.
func TestFileReplay_SetAsideAgainInOtherBatches_OneCopy(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { // refuses every event
		var req httpBatchRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(httpIngestionResponse{Rejected: len(req.Events)})
	}
	path := filepath.Join(dir, "audit-2026-01-01.replay-1700000000000000000.jsonl")
	var content strings.Builder
	for range 3 {
		data, err := json.Marshal(makeTestFinalEvent())
		require.NoError(t, err)
		fmt.Fprintf(&content, "%s\n{half\n", data)
	}
	require.NoError(t, os.WriteFile(path, []byte(content.String()), 0o600))
	ageFile(t, path)
	for _, batchSize := range []int{100, 1} {
		fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
		fr.batchSize, fr.batchPause = batchSize, 0
		fr.remove = func(string) error { return os.ErrPermission }
		require.Error(t, fr.replayFiles(context.Background()))
	}
	files, err := os.ReadDir(filepath.Join(dir, ".failed"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.Equal(t, strings.Fields(content.String()), setAsideLines(t, dir))
}

// An event Log accepts without an ID is sent, not set aside.
func TestFileReplay_EventWithoutID_Sent(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	event := makeTestFinalEvent()
	event.ID = uuid.Nil
	require.NoError(t, event.AuditEvent.Validate())
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{event})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Len(t, srv.getReceivedEvents(), 1)
	assert.Empty(t, setAsideLines(t, dir))
}

// The names of size-rotated files go up also when the clock is set back.
func TestFileWriter_SizeRotation_ClockSetBack(t *testing.T) {
	fw, err := NewFileWriter(t.TempDir(), "size", 1, bufTestLogger(&syncBuffer{}))
	require.NoError(t, err)
	last := time.Now().Add(time.Hour).UnixNano() // the clock was an hour ahead for the last file
	fw.lastStart = last
	assert.Equal(t, fmt.Sprintf("audit-2026-01-02.%d.jsonl", last+1), filepath.Base(fw.filePath("2026-01-02")))
}

// A fan-out batch no writer stored isn't counted as processed, also without a critical writer.
func TestProcessBatchFanOut_NoWriterStoresIt_NotProcessed(t *testing.T) {
	router := NewAuditRouter(createTestConfig(), bufTestLogger(&syncBuffer{}), testNoopRedis())
	first, second := newFailingWriter("first"), newFailingWriter("second")
	router.RegisterWriter(first, false)
	router.RegisterWriter(second, false)
	require.NoError(t, router.Start(context.Background()))
	t.Cleanup(func() { _ = router.Shutdown(context.Background()) })
	router.processBatchFanOut([]AuditWriter{first, second}, []FinalAuditEvent{makeTestFinalEvent(), makeTestFinalEvent()})
	assert.Equal(t, uint64(2), router.metrics.EventsLost.Load())
	assert.Equal(t, uint64(2), router.metrics.EventsFailed.Load())
	assert.Zero(t, router.metrics.EventsProcessed.Load())
}

// A canceled caller's event still reaches Redis, and with buffer space it is always taken.
func TestLog_ContextEnded_RedisAndBufferStillTakeIt(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	redis := newExpireRecorder() // refuses a command on an ended context, as a real client does
	p := startFullProducer(t, true, redis, nil)
	require.NoError(t, p.Router.Log(ended, createTestEvent()))
	assert.Len(t, redis.GetListData(DefaultRedisQueueWriterConfig().QueueKey), 1)
	assert.Empty(t, eventsInFiles(t, p.dir))

	router := NewAuditRouter(createChainTestConfig(), bufTestLogger(&syncBuffer{}), testNoopRedis())
	router.started.Store(true) // no worker and no writer: only the buffer can take it
	for range 50 {
		require.NoError(t, router.Log(ended, createTestEvent()))
	}
	assert.Equal(t, 50, router.BufferLen())
}

// A second Shutdown of a stopped replayer succeeds, also when its context has ended.
func TestFileReplay_ShutdownAgain_Succeeds(t *testing.T) {
	fr := newTestFileReplayer(t, t.TempDir(), newTestHTTPWriter(t, newTestAuditServer(t).server.URL))
	require.NoError(t, fr.Start(context.Background()))
	require.NoError(t, fr.Shutdown(context.Background()))
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for range 50 {
		require.NoError(t, fr.Shutdown(ended))
	}
}

// A file replaced while its lines are set aside is kept: it may hold new events.
func TestFileReplay_FileReplacedWhileSettingAside_Kept(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	path := filepath.Join(dir, "audit-2026-01-01.replay-1700000000000000000.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("{half\n"), 0o600))
	ageFile(t, path)
	info, err := os.Stat(path)
	require.NoError(t, err)
	fr.positions[filepath.Base(path)] = replayPosition{file: info, sent: true, aside: []lineSpan{{0, 6, 1}}}
	event := makeTestFinalEvent()
	fr.open = func(name string) (*os.File, error) { // opened to copy the line, then replaced
		f, err := os.Open(name)
		writeTestJSONL(t, dir, filepath.Base(path)+".new", []FinalAuditEvent{event})
		require.NoError(t, os.Rename(path+".new", path))
		ageFile(t, path)
		return f, err
	}

	require.ErrorContains(t, fr.replayFiles(context.Background()), "file changed during its replay")
	fr.open = os.Open
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{event.ID.String()}, receivedIDs(srv), "the new file is sent")
	assert.Equal(t, []string{"{half"}, setAsideLines(t, dir))
}
