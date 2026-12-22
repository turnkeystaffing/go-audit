package audit

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

// AIN-347 AC-26: the file replayer must never remove a file the FileWriter still writes to.

func newClaimTestWriter(t *testing.T, dir string) *FileWriter {
	t.Helper()
	fw, err := NewFileWriter(dir, "daily", 100*1024*1024, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = fw.Shutdown(context.Background()) })
	return fw
}

// todaysFile is the file the FileWriter writes to today (daily rotation).
func todaysFile(dir string) string {
	return filepath.Join(dir, "audit-"+time.Now().Format("2006-01-02")+".jsonl")
}

// ageFile moves a file's modification time past the replayer's 60 s active-file guard.
func ageFile(t *testing.T, path string) {
	t.Helper()
	old := time.Now().Add(-2 * time.Minute)
	require.NoError(t, os.Chtimes(path, old, old))
}

// eventIDsInFile returns the ids of the events stored in a JSONL file.
func eventIDsInFile(t *testing.T, path string) []uuid.UUID {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	var ids []uuid.UUID
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var e FinalAuditEvent
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &e))
		ids = append(ids, e.ID)
	}
	require.NoError(t, scanner.Err())
	return ids
}

func receivedIDs(srv *testAuditServer) []string {
	var ids []string
	for _, e := range srv.getReceivedEvents() {
		ids = append(ids, e.EventID)
	}
	return ids
}

func jsonlFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".jsonl") {
			names = append(names, e.Name())
		}
	}
	return names
}

func TestFileReplay_SecondOutageSameDay_EventsOnDiskAndReplayed(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw // as NewProducerRouter wires them

	first := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{first}))
	ageFile(t, todaysFile(dir))
	require.NoError(t, fr.replayFiles(context.Background()))
	require.Equal(t, []string{first.ID.String()}, receivedIDs(srv))

	// A second outage the same day: the event must reach a file on disk.
	second := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{second}))
	require.FileExists(t, todaysFile(dir), "the second outage's events are written to a file on disk")
	assert.Equal(t, []uuid.UUID{second.ID}, eventIDsInFile(t, todaysFile(dir)))

	ageFile(t, todaysFile(dir))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{first.ID.String(), second.ID.String()}, receivedIDs(srv), "and replayed later")
	assert.Empty(t, jsonlFiles(t, dir))
}

// Without the router's wiring (a replayer built on its own), the writer still notices that
// its file was removed and opens a new one.
func TestFileWriter_FileRemovedUnderIt_ReopensOnNextBatch(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)

	first := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{first}))
	require.NoError(t, os.Remove(todaysFile(dir)))

	second := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{second}))
	require.FileExists(t, todaysFile(dir))
	assert.Equal(t, []uuid.UUID{second.ID}, eventIDsInFile(t, todaysFile(dir)))
}

func TestFileReplay_EventWrittenDuringReplay_NotRemovedUnsent(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw

	first := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{first}))
	ageFile(t, todaysFile(dir))

	// The audit service fails again while the replay runs: the producer writes an event
	// to its file between the replayer reading the file and removing it.
	during := makeTestFinalEvent()
	var received []string
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		var req httpBatchRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		for _, e := range req.Events {
			received = append(received, e.EventID)
		}
		require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{during}))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(httpIngestionResponse{Accepted: len(req.Events)})
	}
	require.NoError(t, fr.replayFiles(context.Background()))
	require.Equal(t, []string{first.ID.String()}, received)

	require.FileExists(t, todaysFile(dir), "the event written during the replay is still on disk")
	assert.Equal(t, []uuid.UUID{during.ID}, eventIDsInFile(t, todaysFile(dir)))
}

// A replay stopped after claiming its file (a crash, a shutdown) leaves the claimed file;
// the next run replays it under that name and removes it.
func TestFileReplay_ClaimedFileLeftByStoppedReplay_ReplayedNextRun(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = newClaimTestWriter(t, dir)

	left := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.replay-1700000000000000000.jsonl", []FinalAuditEvent{left})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.replay-1700000000000000000.jsonl"))

	// A run that fails again keeps the file under the same claimed name.
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
	require.Error(t, fr.replayFiles(context.Background()))
	require.Equal(t, []string{"audit-2026-01-01.replay-1700000000000000000.jsonl"}, jsonlFiles(t, dir), "not claimed again")
	assert.Equal(t, 1, fr.fileRetries["audit-2026-01-01.replay-1700000000000000000.jsonl"])

	srv.batchHandler = nil
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{left.ID.String()}, receivedIDs(srv))
	assert.Empty(t, jsonlFiles(t, dir), "replayed and removed, not claimed again")
}

// A replay that fails keeps its events in the claimed file and retries it.
func TestFileReplay_FailedReplay_KeepsClaimedFileForRetry(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = newClaimTestWriter(t, dir)

	event := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{event})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
	require.Error(t, fr.replayFiles(context.Background()))
	files := jsonlFiles(t, dir)
	require.Len(t, files, 1)
	assert.True(t, strings.HasPrefix(files[0], "audit-2026-01-01.replay-"), "claimed: %s", files[0])

	srv.batchHandler = nil
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{event.ID.String()}, receivedIDs(srv))
	assert.Empty(t, jsonlFiles(t, dir))
}

func TestNewProducerRouter_ReplayerClaimsThroughTheFileWriter(t *testing.T) {
	pr, err := NewProducerRouter(ProducerRouterConfig{
		HTTP:          HTTPWriterConfig{BaseURL: "http://127.0.0.1:1", ServiceName: "test-service"},
		TokenProvider: NewMockTokenProvider("t"),
		FileDir:       t.TempDir(),
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.NotNil(t, pr.Replayer.writer, "the replayer must claim files through the router's FileWriter")
	var registered *FileWriter
	for _, w := range pr.Router.writers {
		if fw, ok := w.(*FileWriter); ok {
			registered = fw
		}
	}
	assert.Same(t, registered, pr.Replayer.writer, "the same FileWriter the router writes to")
}

// #2: the wired claim closes the writer's own file under its lock, so a batch can't be
// written into the claimed file; without the writer (a plain rename) the handle stays open.
func TestFileReplay_WiredClaim_ClosesTheWritersFileBeforeReading(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw

	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	ageFile(t, todaysFile(dir))

	var openDuringReplay bool
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		fw.mu.Lock()
		openDuringReplay = fw.currentFile != nil
		fw.mu.Unlock()
		var req httpBatchRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(httpIngestionResponse{Accepted: len(req.Events)})
	}
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.False(t, openDuringReplay, "the claim closed the writer's file before the replay read it")
}

// #10: claiming a file the writer doesn't have open leaves its file open.
func TestFileWriter_ClaimOtherFile_KeepsItsOwnFileOpen(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	fw.mu.Lock()
	open := fw.currentFile
	fw.mu.Unlock()

	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	require.NoError(t, fw.claimFile(filepath.Join(dir, "audit-2026-01-01.jsonl"), filepath.Join(dir, "audit-2026-01-01.replay-1.jsonl")))

	fw.mu.Lock()
	defer fw.mu.Unlock()
	assert.Same(t, open, fw.currentFile)
}

// #3: a file claimed earlier holds older events than a new file of the same day, so it is
// replayed first.
func TestFileReplay_ClaimedFileReplayedBeforeNewerFileOfSameDay(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))

	oldest, older, newer := makeTestFinalEvent(), makeTestFinalEvent(), makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.replay-1800000000000000000.jsonl", []FinalAuditEvent{older})
	writeTestJSONL(t, dir, "audit-2026-01-01.replay-1700000000000000000.jsonl", []FinalAuditEvent{oldest})
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{newer})
	for _, name := range jsonlFiles(t, dir) {
		ageFile(t, filepath.Join(dir, name))
	}

	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{oldest.ID.String(), older.ID.String(), newer.ID.String()}, receivedIDs(srv),
		"claimed files by claim time, then the unclaimed file")
}

// A file that can't be claimed (its claimed name is too long for the file system) is
// skipped and never counted or quarantined: the files after it are replayed on every run,
// and its events stay on disk.
func TestFileReplay_ClaimKeepsFailing_SkippedNotCountedLaterFilesReplayed(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1

	stuck := strings.Repeat("a", 240) + ".jsonl" // +".replay-<19 digits>" exceeds 255 bytes
	stuck2 := strings.Repeat("b", 240) + ".jsonl"
	writeTestJSONL(t, dir, stuck, []FinalAuditEvent{makeTestFinalEvent()})
	writeTestJSONL(t, dir, stuck2, []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, stuck2))
	good := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{good})
	ageFile(t, filepath.Join(dir, stuck))
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	err := fr.replayFiles(context.Background())
	require.Error(t, err, "the run reports the failed claims, so the loop backs off")
	assert.Contains(t, err.Error(), "file replayer: 2 file(s) could not be claimed or quarantined", "one error for all stuck files")
	assert.Contains(t, err.Error(), strings.Repeat("a", 240), "naming the first stuck file's cause")
	assert.NotContains(t, err.Error(), strings.Repeat("b", 240), "and only the first")
	assert.Equal(t, []string{good.ID.String()}, receivedIDs(srv), "the files after it are replayed in the same run")

	later := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-02.jsonl", []FinalAuditEvent{later})
	ageFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl"))
	for range 3 { // past maxFileRetries
		require.Error(t, fr.replayFiles(context.Background()))
	}
	assert.Equal(t, []string{good.ID.String(), later.ID.String()}, receivedIDs(srv))

	assert.Equal(t, []string{stuck, stuck2}, jsonlFiles(t, dir), "their events stay on disk")
	assert.Empty(t, fr.fileRetries, "a failed claim is not counted")
	assert.NoDirExists(t, filepath.Join(dir, ".failed"), "nothing is quarantined because of the environment")
}

// Failed claims of today's file (a read-only directory) are not counted, so neither it nor
// the next file the writer creates under the same name is ever quarantined: once renames
// work again, both are replayed.
func TestFileReplay_ClaimFailuresNotCountedAgainstNextFileOfSameName(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can rename in a read-only directory")
	}
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	failClaims := func(fail bool) {
		mode := os.FileMode(0o700)
		if fail {
			mode = 0o500 // no rename in the directory
		}
		require.NoError(t, os.Chmod(dir, mode))
	}

	first := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{first})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))
	failClaims(true)
	for range 3 { // past maxFileRetries
		require.Error(t, fr.replayFiles(context.Background()))
	}
	failClaims(false)
	require.NoError(t, fr.replayFiles(context.Background()))

	// A second outage the same day: the writer creates the same name again.
	second := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{second})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))
	failClaims(true)
	require.Error(t, fr.replayFiles(context.Background()))
	failClaims(false)
	require.NoError(t, fr.replayFiles(context.Background()))

	assert.Equal(t, []string{first.ID.String(), second.ID.String()}, receivedIDs(srv), "both replayed, none quarantined")
	assert.NoDirExists(t, filepath.Join(dir, ".failed"))
	assert.Empty(t, fr.fileRetries)
}

// Only claimed files are quarantined: an unclaimed file is claimed and replayed whatever
// count is recorded under its name.
func TestFileReplay_UnclaimedFileNeverQuarantined(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw
	fr.maxFileRetries = 1

	event := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{event}))
	ageFile(t, todaysFile(dir))
	fr.fileRetries[filepath.Base(todaysFile(dir))] = 5 // a count under the writer's reused name

	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{event.ID.String()}, receivedIDs(srv))
	assert.NoDirExists(t, filepath.Join(dir, ".failed"))
}

// A claimed file whose replay keeps failing is quarantined under its claimed name.
func TestFileReplay_ClaimedFileFailingReplay_QuarantinedAfterRetryLimit(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }

	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	require.Error(t, fr.replayFiles(context.Background()))
	require.NoError(t, fr.replayFiles(context.Background()))
	failed, err := os.ReadDir(filepath.Join(dir, ".failed"))
	require.NoError(t, err)
	require.Len(t, failed, 1)
	assert.True(t, strings.HasPrefix(failed[0].Name(), "audit-2026-01-01.replay-"), "quarantined under its claimed name: %s", failed[0].Name())
	assert.Empty(t, jsonlFiles(t, dir))
	assert.Empty(t, fr.fileRetries)
}

// A claimed file at its retry limit whose move to .failed fails (its .failed name is too
// long) stays counted and is skipped on later runs; the files after it are replayed.
func TestFileReplay_QuarantineMoveFails_StaysCountedAndSkipped(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1

	// 215+27 = 242-byte stem: the claimed name fits, "<stem>.<19 digits>.jsonl" (268) doesn't.
	stuck := strings.Repeat("a", 215) + ".replay-1700000000000000000.jsonl"
	writeTestJSONL(t, dir, stuck, []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, stuck))
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }
	require.Error(t, fr.replayFiles(context.Background()))
	require.Equal(t, 1, fr.fileRetries[stuck])
	srv.batchHandler = nil

	for i, day := range []string{"02", "03"} {
		good := makeTestFinalEvent()
		writeTestJSONL(t, dir, "audit-2026-01-"+day+".jsonl", []FinalAuditEvent{good})
		ageFile(t, filepath.Join(dir, "audit-2026-01-"+day+".jsonl"))
		err := fr.replayFiles(context.Background())
		require.Error(t, err, "the failed move is reported, so the loop backs off")
		assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be claimed or quarantined")
		require.Len(t, receivedIDs(srv), i+1, "the file after it is replayed")
		assert.Equal(t, good.ID.String(), receivedIDs(srv)[i])
		assert.Equal(t, 1, fr.fileRetries[stuck], "still counted")
		assert.Equal(t, []string{stuck}, jsonlFiles(t, dir), "skipped, not replayed again")
	}
}

// A replay failure later in the run still reports the files that couldn't be claimed.
func TestFileReplay_ReplayFailureAfterFailedClaim_ReportsBoth(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }

	stuck := strings.Repeat("a", 240) + ".jsonl"
	writeTestJSONL(t, dir, stuck, []FinalAuditEvent{makeTestFinalEvent()})
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, stuck))
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	err := fr.replayFiles(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "write batch", "the replay failure")
	assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be claimed or quarantined", "and the failed claim")
}

func TestReplayOrderKey(t *testing.T) {
	keys := []string{
		replayOrderKey("audit-2026-01-01.replay-1700000000000000000.jsonl"),
		replayOrderKey("audit-2026-01-01.replay-1800000000000000000.jsonl"),
		replayOrderKey("audit-2026-01-01.jsonl"),
		replayOrderKey("audit-2026-01-02.replay-1600000000000000000.jsonl"),
		replayOrderKey("audit-2026-01-02.jsonl"),
	}
	for i := 1; i < len(keys); i++ {
		assert.Less(t, keys[i-1], keys[i], "position %d", i)
	}
}

// AIN-347 AC-28: the audit service serves its liveness probe at GET /health/live (renamed
// from /health/liveness in get-native-platform fd52485); go-audit must check that path.

// probeServer answers 200 only at path and 404 everywhere else; batches are accepted and
// their event ids recorded.
func probeServer(t *testing.T, path string) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var ids []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case path:
			w.WriteHeader(http.StatusOK)
		case "/api/v1/events/batch":
			var req httpBatchRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			mu.Lock()
			for _, e := range req.Events {
				ids = append(ids, e.EventID)
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(httpIngestionResponse{Accepted: len(req.Events)})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), ids...)
	}
}

func TestHTTPWriter_Health_ChecksHealthLive(t *testing.T) {
	live, _ := probeServer(t, "/health/live")
	require.NoError(t, newTestHTTPWriter(t, live.URL).Health(context.Background()), "the audit service's liveness path")

	legacy, _ := probeServer(t, "/health/liveness")
	require.Error(t, newTestHTTPWriter(t, legacy.URL).Health(context.Background()), "the removed path alone is not healthy")
}

func TestFileReplay_AuditServiceServingHealthLive_BufferedFileReplayed(t *testing.T) {
	for name, tc := range map[string]struct {
		path     string
		replayed bool
	}{
		"serves /health/live":          {"/health/live", true},
		"serves only /health/liveness": {"/health/liveness", false},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			srv, received := probeServer(t, tc.path)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.URL))
			event := makeTestFinalEvent()
			writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{event})
			ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

			require.NoError(t, fr.Start(context.Background()))
			t.Cleanup(func() { _ = fr.Shutdown(context.Background()) })
			if tc.replayed {
				require.Eventually(t, func() bool { return len(received()) == 1 }, 2*time.Second, 10*time.Millisecond)
				assert.Equal(t, []string{event.ID.String()}, received())
				return
			}
			time.Sleep(200 * time.Millisecond) // many check intervals (1 ms) and backoffs (≤ 5 ms)
			assert.Empty(t, received(), "an unhealthy check replays nothing")
			assert.Equal(t, []string{"audit-2026-01-01.jsonl"}, jsonlFiles(t, dir))
		})
	}
}
