package audit

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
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

// #4: a file that can't be claimed (its claimed name is too long for the file system)
// counts toward the retry limit like a failed replay, and then no longer blocks the files
// after it.
func TestFileReplay_ClaimKeepsFailing_CountedAndLaterFilesReplayed(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1

	stuck := strings.Repeat("a", 240) + ".jsonl" // +".replay-<19 digits>" exceeds 255 bytes
	writeTestJSONL(t, dir, stuck, []FinalAuditEvent{makeTestFinalEvent()})
	good := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{good})
	ageFile(t, filepath.Join(dir, stuck))
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	require.Error(t, fr.replayFiles(context.Background()))
	assert.Equal(t, 1, fr.fileRetries[stuck], "a failed claim counts as a failed attempt")

	// Its quarantine name is too long too: the move fails, the file is skipped and stays
	// counted, and the files after it are replayed on this run and the next ones.
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{good.ID.String()}, receivedIDs(srv), "the files after it are replayed")

	later := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-02.jsonl", []FinalAuditEvent{later})
	ageFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl"))
	require.NoError(t, fr.replayFiles(context.Background()), "the stuck file no longer blocks")
	assert.Equal(t, []string{good.ID.String(), later.ID.String()}, receivedIDs(srv))
	assert.Equal(t, []string{stuck}, jsonlFiles(t, dir))
}

// A file whose claimed name is too long but whose quarantine name fits is moved to .failed.
func TestFileReplay_ClaimKeepsFailing_QuarantinedAfterRetryLimit(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1

	stuck := strings.Repeat("a", 225) + ".jsonl" // claimed: 225+27+6 > 255; .failed name: 225+20+6 <= 255
	writeTestJSONL(t, dir, stuck, []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, stuck))

	require.Error(t, fr.replayFiles(context.Background()))
	require.NoError(t, fr.replayFiles(context.Background()))
	failed, err := os.ReadDir(filepath.Join(dir, ".failed"))
	require.NoError(t, err)
	assert.Len(t, failed, 1, "quarantined")
	assert.Empty(t, jsonlFiles(t, dir))
	assert.Empty(t, fr.fileRetries)
}

// #1 (round 2): failed claims of today's file don't count against the next file the writer
// creates under the same name after a claim worked.
func TestFileReplay_ClaimFailuresNotCountedAgainstNextFileOfSameName(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 2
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
	require.Error(t, fr.replayFiles(context.Background()))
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
	_, err := os.Stat(filepath.Join(dir, ".failed"))
	assert.True(t, os.IsNotExist(err), "nothing moved to .failed")
}

// #2 (round 2): quarantining the writer's own file goes through the writer's lock too, so it
// closes its file and its next batch starts a new one.
func TestFileReplay_QuarantineOfWritersFile_ClosesItUnderTheLock(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw
	fr.maxFileRetries = 1

	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	ageFile(t, todaysFile(dir))
	fr.fileRetries[filepath.Base(todaysFile(dir))] = 1 // its claims failed before

	require.NoError(t, fr.replayFiles(context.Background()))
	failed, err := os.ReadDir(filepath.Join(dir, ".failed"))
	require.NoError(t, err)
	require.Len(t, failed, 1)
	fw.mu.Lock()
	defer fw.mu.Unlock()
	assert.Nil(t, fw.currentFile, "the quarantine closed the writer's file under its lock")
}
