package audit

import (
	"context"
	"encoding/json"
	"errors"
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

// AIN-356 AC-13 to AC-16: undeliverable lines, failed writes, restarts and size rotation.

// Lines that can't be delivered are kept in .failed, once, and every other event of the file is sent:
// a line over 1 MiB, one that isn't an event, and an event the audit service refuses.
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
				resp.Errors = append(resp.Errors, httpIngestionError{Index: i, EventID: e.EventID, Reason: "metadata: too long"})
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
	require.NoError(t, os.WriteFile(path, []byte(strings.Join([]string{line(good), tooLong, line(refused), "{half", line(last)}, "\n")), 0o600))
	ageFile(t, path)

	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.remove = func(string) error { return os.ErrPermission } // the next run must not set them aside again
	require.Error(t, fr.replayFiles(context.Background()))
	fr.remove = os.Remove
	require.NoError(t, fr.replayFiles(context.Background()))

	assert.Equal(t, []string{good.ID.String(), last.ID.String()}, stored)
	aside := setAsideLines(t, dir)
	require.Len(t, aside, 3)
	assert.ElementsMatch(t, []string{tooLong, line(refused), "{half"}, aside)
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

// Size rotation starts a new file when one is full, and goes on in the last one after a restart.
func TestFileWriter_SizeRotation_StartsNewFiles(t *testing.T) {
	dir := t.TempDir()
	newWriter := func() *FileWriter {
		fw, err := NewFileWriter(dir, "size", 1000, bufTestLogger(&syncBuffer{}))
		require.NoError(t, err)
		setWriterDay(fw, 2)
		return fw
	}
	fw := newWriter()
	want := 0
	for range 12 {
		require.NoError(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
		want++
	}
	require.NoError(t, fw.Shutdown(context.Background()))
	files := jsonlFiles(t, dir)
	require.Greater(t, len(files), 2)
	total := 0
	for _, name := range files {
		info, err := os.Stat(filepath.Join(dir, name))
		require.NoError(t, err)
		assert.Less(t, info.Size(), int64(2500), "%s: full after one event over the limit", name)
		total += len(eventIDsInFile(t, filepath.Join(dir, name)))
	}
	assert.Equal(t, want, total)

	fw = newWriter()
	require.NoError(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	require.NoError(t, fw.Shutdown(context.Background()))
	assert.LessOrEqual(t, len(jsonlFiles(t, dir)), len(files)+1)
	assert.Less(t, replayOrderKey("audit-2026-01-02.jsonl"), replayOrderKey("audit-2026-01-02.0001.jsonl"), "replayed in the order written")
}

// A failed sync makes the next Health check the directory again.
func TestFileWriter_SyncFails_HealthCheckedAgain(t *testing.T) {
	fw := newClaimTestWriter(t, t.TempDir())
	require.NoError(t, fw.Health(context.Background()))
	breakSync(t, fw)
	require.ErrorContains(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}), "sync file")
	assert.True(t, fw.lastHealthAt.IsZero())
}
