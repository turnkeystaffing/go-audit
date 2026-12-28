package audit

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AIN-347 AC-26: the file replayer must never remove a file the FileWriter still writes to.

// newClaimTestWriter has its clock pinned to one day, so no test depends on running within one.
func newClaimTestWriter(t *testing.T, dir string) *FileWriter {
	t.Helper()
	fw, err := NewFileWriter(dir, "daily", 100*1024*1024, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	setWriterDay(fw, 2)
	t.Cleanup(func() { _ = fw.Shutdown(context.Background()) })
	return fw
}

// setWriterDay sets the writer's clock to a day of January 2026.
func setWriterDay(fw *FileWriter, day int) {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	fw.now = func() time.Time { return time.Date(2026, 1, day, 12, 0, 0, 0, time.Local) }
}

// writerFile is the file the FileWriter has open, by the path it opened it at.
func writerFile(t *testing.T, fw *FileWriter) string {
	t.Helper()
	fw.mu.Lock()
	defer fw.mu.Unlock()
	require.NotEmpty(t, fw.currentPath, "the writer has a file open")
	return fw.currentPath
}

// ageFile moves a file's modification time just past the replayer's 60 s active-file guard.
func ageFile(t *testing.T, path string) {
	t.Helper()
	setFileAge(t, path, 70*time.Second)
}

func setFileAge(t *testing.T, path string, age time.Duration) {
	t.Helper()
	modified := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(path, modified, modified))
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
	ageFile(t, writerFile(t, fw))
	require.NoError(t, fr.replayFiles(context.Background()))
	require.Equal(t, []string{first.ID.String()}, receivedIDs(srv))

	// A second outage the same day: the event must reach a file on disk.
	second := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{second}))
	require.FileExists(t, writerFile(t, fw), "the second outage's events are written to a file on disk")
	assert.Equal(t, []uuid.UUID{second.ID}, eventIDsInFile(t, writerFile(t, fw)))

	ageFile(t, writerFile(t, fw))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{first.ID.String(), second.ID.String()}, receivedIDs(srv), "and replayed later")
	assert.Empty(t, jsonlFiles(t, dir))
}

// Without the router's wiring (a replayer built on its own), the writer still notices that
// its path no longer names its file, and opens the file at that path.
func TestFileWriter_FileGoneUnderIt_ReopensOnNextBatch(t *testing.T) {
	for name, takeAway := range map[string]func(t *testing.T, path string){
		"removed": func(t *testing.T, path string) { require.NoError(t, os.Remove(path)) },
		"renamed, another file at its path": func(t *testing.T, path string) {
			require.NoError(t, os.Rename(path, path+".moved"))
			require.NoError(t, os.WriteFile(path, nil, 0o600))
		},
	} {
		t.Run(name, func(t *testing.T) {
			fw := newClaimTestWriter(t, t.TempDir())
			require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
			takeAway(t, writerFile(t, fw))

			second := makeTestFinalEvent()
			require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{second}))
			require.FileExists(t, writerFile(t, fw))
			assert.Equal(t, []uuid.UUID{second.ID}, eventIDsInFile(t, writerFile(t, fw)))
		})
	}
}

// A file still at its path stays open from batch to batch.
func TestFileWriter_FileAtItsPath_StaysOpen(t *testing.T) {
	fw := newClaimTestWriter(t, t.TempDir())
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	open := fw.currentFile
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	assert.Same(t, open, fw.currentFile)
}

// A path the writer can't check (here a directory it can't search for a moment) doesn't mean
// its file is gone: the open file still takes writes, and closing it would lose the batch.
func TestFileWriter_PathCannotBeChecked_KeepsItsOpenFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can search a directory with mode 000")
	}
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	var want []uuid.UUID
	for _, mode := range []os.FileMode{0o700, 0, 0o700} {
		require.NoError(t, os.Chmod(dir, mode))
		event := makeTestFinalEvent()
		want = append(want, event.ID)
		require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{event}))
	}
	assert.Equal(t, want, eventIDsInFile(t, writerFile(t, fw)), "no event lost while the path couldn't be checked")
}

// When the date changes the writer starts the new day's file, also when closing the old one
// fails (it is closed here already): a failed close must not leave it stuck on that file.
func TestFileWriter_DateChanges_StartsTheNextFile(t *testing.T) {
	for name, closeFails := range map[string]bool{"close works": false, "close fails": true} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			fw := newClaimTestWriter(t, dir)
			first, second := makeTestFinalEvent(), makeTestFinalEvent()
			require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{first}))
			if closeFails {
				require.NoError(t, fw.currentFile.Close())
			}

			setWriterDay(fw, 3)
			require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{second}))
			assert.Equal(t, []uuid.UUID{first.ID}, eventIDsInFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl")))
			assert.Equal(t, []uuid.UUID{second.ID}, eventIDsInFile(t, filepath.Join(dir, "audit-2026-01-03.jsonl")))
		})
	}
}

// An open file that no longer works (closed here) is reopened on the next batch of the same day.
func TestFileWriter_OpenFileBroken_ReopensOnNextBatch(t *testing.T) {
	fw := newClaimTestWriter(t, t.TempDir())
	first, second := makeTestFinalEvent(), makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{first}))
	require.NoError(t, fw.currentFile.Close())

	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{second}))
	assert.Equal(t, []uuid.UUID{first.ID, second.ID}, eventIDsInFile(t, writerFile(t, fw)))
}

// A claim closes the writer's file without asking the file system whether it is that file: a
// check that failed there (here the path is a symlink to itself, which can be renamed but not
// followed) would leave the writer appending to a file the replayer reads and removes.
func TestFileWriter_ClaimWhenPathCannotBeChecked_ClosesItsFile(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	path := writerFile(t, fw)
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink(path, path))
	_, err := os.Stat(path)
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrNotExist)

	require.NoError(t, fw.claimFile(path, path+".claimed", 0))
	assert.Nil(t, fw.currentFile, "the writer can't write into the claimed file")
}

// A claim that fails leaves the writer's file open: closing it first would lose the next batch
// when the file can't be opened again.
func TestFileWriter_ClaimFails_KeepsItsFileOpen(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	open := fw.currentFile

	path := writerFile(t, fw)
	require.Error(t, fw.claimFile(path, filepath.Join(dir, "missing", "claimed.jsonl"), 0))
	assert.Same(t, open, fw.currentFile)
}

// The file's age is read under the writer's lock: a claim that waited for a batch sees the file
// that batch wrote to as active.
func TestFileWriter_ClaimWaitsForABatch_FileIsActiveAgain(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	path := writerFile(t, fw)
	ageFile(t, path)

	fw.mu.Lock() // a batch is being written
	claim := make(chan error, 1)
	go func() { claim <- fw.claimFile(path, path+".claimed", activeFileAge) }()
	time.Sleep(20 * time.Millisecond) // let the claim reach the lock
	_, err := fw.currentFile.WriteString("\n")
	fw.mu.Unlock()
	require.NoError(t, err)

	require.ErrorIs(t, <-claim, errActiveFile)
	assert.FileExists(t, path)
}

// A claim waits for the batch being written: with a producer writing until enough claims were
// made, every event is in exactly one claimed file. Without the writer's lock a claim closes
// the file in the middle of a batch.
func TestFileWriter_ClaimsWhileWriting_NoEventLost(t *testing.T) {
	const minClaims, maxBatches, batchSize = 10, 5000, 20
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)

	var claims atomic.Int32
	var written []uuid.UUID
	done := make(chan struct{})
	go func() {
		defer close(done)
		for n := 0; claims.Load() < minClaims && n < maxBatches; n++ {
			batch := make([]FinalAuditEvent, batchSize)
			for i := range batch {
				batch[i] = makeTestFinalEvent()
				written = append(written, batch[i].ID)
			}
			assert.NoError(t, fw.WriteBatch(context.Background(), batch))
		}
	}()

	var claimed []uuid.UUID
	claimAll := func() {
		for _, name := range jsonlFiles(t, dir) {
			dest := filepath.Join(dir, claimedReplayName(name))
			require.NoError(t, fw.claimFile(filepath.Join(dir, name), dest, 0))
			claims.Add(1)
			claimed = append(claimed, eventIDsInFile(t, dest)...)
			require.NoError(t, os.Remove(dest))
		}
	}
	for writing := true; writing; {
		select {
		case <-done:
			writing = false
		default:
		}
		claimAll() // once more after the last batch
	}
	require.GreaterOrEqual(t, claims.Load(), int32(minClaims), "claims were made while the writer wrote")
	assert.Equal(t, written, claimed)
}

func TestFileReplay_EventWrittenDuringReplay_NotRemovedUnsent(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw

	first := makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{first}))
	ageFile(t, writerFile(t, fw))

	// The audit service fails again while the replay runs: the producer writes an event
	// to its file between the replayer reading the file and removing it.
	during := makeTestFinalEvent()
	var received []string
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		var req httpBatchRequest
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
			rejectBatch(w, http.StatusBadRequest)
			return
		}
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

	require.FileExists(t, writerFile(t, fw), "the event written during the replay is still on disk")
	assert.Equal(t, []uuid.UUID{during.ID}, eventIDsInFile(t, writerFile(t, fw)))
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
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	require.Error(t, fr.replayFiles(context.Background()))
	require.Equal(t, []string{"audit-2026-01-01.replay-1700000000000000000.jsonl"}, jsonlFiles(t, dir), "not claimed again")

	srv.batchHandler = nil
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{left.ID.String()}, receivedIDs(srv))
	assert.Empty(t, jsonlFiles(t, dir), "replayed and removed, not claimed again")
}

// A file modified in the last 60 s is left alone whatever its name: the writer, or someone
// copying a claimed file back, may still be writing to it.
func TestFileReplay_RecentFile_Skipped(t *testing.T) {
	for _, file := range []string{"audit-2026-01-02.jsonl", "audit-2026-01-01.replay-1700000000000000000.jsonl"} {
		t.Run(file, func(t *testing.T) {
			dir := t.TempDir()
			srv := newTestAuditServer(t)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
			fr.writer = newClaimTestWriter(t, dir)
			logs := &syncBuffer{}
			fr.log = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			writeTestJSONL(t, dir, file, []FinalAuditEvent{makeTestFinalEvent()})

			for _, age := range []time.Duration{50 * time.Second, -48 * time.Hour} { // -48 h: the clock was ahead
				setFileAge(t, filepath.Join(dir, file), age)
				info, err := os.Stat(filepath.Join(dir, file))
				require.NoError(t, err)
				require.NoError(t, fr.replayFiles(context.Background()))
				assert.Empty(t, receivedIDs(srv))
				assert.Equal(t, []string{file}, jsonlFiles(t, dir))
				assert.Contains(t, logs.String(), "file is active: modified "+info.ModTime().Format(time.RFC3339), "the log shows why")
			}
		})
	}
}

// A file whose age can't be read (a directory that can be listed but not searched) is stuck, not
// gone or active: the run returns an error, so the loop backs off, and the file isn't counted.
func TestFileReplay_AgeCannotBeRead_StuckNotCounted(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can search a directory with mode 400")
	}
	for _, file := range []string{"audit-2026-01-01.jsonl", "audit-2026-01-01.replay-1700000000000000000.jsonl"} {
		t.Run(file, func(t *testing.T) {
			dir := t.TempDir()
			t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
			srv := newTestAuditServer(t)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
			fr.writer = newClaimTestWriter(t, dir)
			event := makeTestFinalEvent()
			writeTestJSONL(t, dir, file, []FinalAuditEvent{event})
			ageFile(t, filepath.Join(dir, file))

			require.NoError(t, os.Chmod(dir, 0o400))
			err := fr.replayFiles(context.Background())
			require.ErrorIs(t, err, os.ErrPermission)
			assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be replayed this run, first: claim file: ")
			assert.Empty(t, fr.fileRetries)

			require.NoError(t, os.Chmod(dir, 0o700))
			require.NoError(t, fr.replayFiles(context.Background()))
			assert.Equal(t, []string{event.ID.String()}, receivedIDs(srv))
		})
	}
}

// The writer writes to its file again while the run replays an earlier one: the file is active
// again and isn't claimed. Claimed by its age at the scan, it would be a claimed file with a
// recent change, which the next run after a crash skips.
func TestFileReplay_FileWrittenSinceTheScan_NotClaimed(t *testing.T) {
	dir := t.TempDir()
	fw := newClaimTestWriter(t, dir)
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.writer = fw

	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))
	before, during := makeTestFinalEvent(), makeTestFinalEvent()
	require.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{before}))
	ageFile(t, writerFile(t, fw))

	var posts atomic.Int32
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		if posts.Add(1) == 1 {
			assert.NoError(t, fw.WriteBatch(context.Background(), []FinalAuditEvent{during}))
		}
		w.WriteHeader(http.StatusAccepted)
	}
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, int32(1), posts.Load(), "only the earlier file was sent")
	require.Equal(t, []string{"audit-2026-01-02.jsonl"}, jsonlFiles(t, dir))
	assert.Equal(t, []uuid.UUID{before.ID, during.ID}, eventIDsInFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl")))
}

// A file gone between the scan and its claim is no failure: the run succeeds without it.
func TestFileReplay_FileGoneSinceTheScan_Skipped(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	for _, name := range []string{"audit-2026-01-01.jsonl", "audit-2026-01-02.jsonl"} {
		writeTestJSONL(t, dir, name, []FinalAuditEvent{makeTestFinalEvent()})
		ageFile(t, filepath.Join(dir, name))
	}
	var posts atomic.Int32
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		assert.NoError(t, os.Remove(filepath.Join(dir, "audit-2026-01-02.jsonl")))
		w.WriteHeader(http.StatusAccepted)
	}

	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, int32(1), posts.Load())
	assert.Empty(t, jsonlFiles(t, dir))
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

	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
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
	ageFile(t, writerFile(t, fw))

	var openDuringReplay bool
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
		fw.mu.Lock()
		openDuringReplay = fw.currentFile != nil
		fw.mu.Unlock()
		var req httpBatchRequest
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
			rejectBatch(w, http.StatusBadRequest)
			return
		}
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
	require.NoError(t, fw.claimFile(filepath.Join(dir, "audit-2026-01-01.jsonl"), filepath.Join(dir, "audit-2026-01-01.replay-1.jsonl"), 0))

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
	assert.Contains(t, err.Error(), "file replayer: 2 file(s) could not be replayed this run", "one error for all stuck files")
	assert.Contains(t, err.Error(), strings.Repeat("a", 240), "naming the first stuck file's cause")
	assert.NotContains(t, err.Error(), strings.Repeat("b", 240), "and only the first")
	assert.Contains(t, err.Error(), "first: claim file: ", "the cause is named once, without a second package prefix")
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
	ageFile(t, writerFile(t, fw))
	fr.fileRetries[filepath.Base(writerFile(t, fw))] = 5 // a count under the writer's reused name

	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, []string{event.ID.String()}, receivedIDs(srv))
	assert.NoDirExists(t, filepath.Join(dir, ".failed"))
}

// A claimed file the replayer can't read is quarantined under its claimed name.
func TestFileReplay_ClaimedFileFailingReplay_QuarantinedAfterRetryLimit(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1

	writePoisonJSONL(t, dir, "audit-2026-01-01.jsonl")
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
	writePoisonJSONL(t, dir, stuck) // can't be read: counted
	ageFile(t, filepath.Join(dir, stuck))
	require.Error(t, fr.replayFiles(context.Background()))
	require.Equal(t, 1, fr.fileRetries[stuck])

	for i, day := range []string{"02", "03"} {
		good := makeTestFinalEvent()
		writeTestJSONL(t, dir, "audit-2026-01-"+day+".jsonl", []FinalAuditEvent{good})
		ageFile(t, filepath.Join(dir, "audit-2026-01-"+day+".jsonl"))
		err := fr.replayFiles(context.Background())
		require.Error(t, err, "the failed move is reported, so the loop backs off")
		assert.Contains(t, err.Error(), "first: quarantine file: ")
		assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be replayed this run")
		require.Len(t, receivedIDs(srv), i+1, "the file after it is replayed")
		assert.Equal(t, good.ID.String(), receivedIDs(srv)[i])
		assert.Equal(t, 1, fr.fileRetries[stuck], "still counted")
		assert.Equal(t, []string{stuck}, jsonlFiles(t, dir), "skipped, not replayed again")
	}
}

// A path failure later in the run (it stops the run) still reports the files that couldn't be claimed.
func TestFileReplay_ReplayFailureAfterFailedClaim_ReportsBoth(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	srv.batchHandler = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }

	stuck := strings.Repeat("a", 240) + ".jsonl"
	writeTestJSONL(t, dir, stuck, []FinalAuditEvent{makeTestFinalEvent()})
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, stuck))
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	err := fr.replayFiles(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "write batch", "the replay failure")
	assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be replayed this run", "and the failed claim")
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
			srv := newTestAuditServerAt(t, tc.path)
			received := func() []string { return receivedIDs(srv) }
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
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
			// The writer probes /health/live, which this server doesn't serve: wait for that probe
			// (Health caches its result for 30 s, so it decides every check in this test), let the
			// replayer run some more checks, then stop it before asserting.
			require.Eventually(t, func() bool { return srv.otherRequests.Load() >= 1 }, 2*time.Second, time.Millisecond,
				"the replayer probed the path it checks (404 here)")
			time.Sleep(20 * time.Millisecond) // many check intervals (1 ms) on the cached unhealthy result
			require.NoError(t, fr.Shutdown(context.Background()))
			assert.Zero(t, srv.healthProbes.Load(), "and never the removed path")
			assert.Empty(t, received(), "an unhealthy check replays nothing")
			assert.Equal(t, []string{"audit-2026-01-01.jsonl"}, jsonlFiles(t, dir))
		})
	}
}

// Replay failures that aren't about the file (the batch path down, auth, rate limits, a token
// the producer can't get) are not counted: the file is never quarantined for them, and it is
// replayed once the batch path works again (AIN-347, after self-review round 5).
func TestFileReplay_EnvironmentFailures_NotCountedThenReplayed(t *testing.T) {
	plain := func(status int) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }
	}
	cases := map[string]func(http.ResponseWriter, *http.Request){
		"401": plain(http.StatusUnauthorized), "403": plain(http.StatusForbidden), "408": plain(http.StatusRequestTimeout),
		"429": plain(http.StatusTooManyRequests), "500": plain(http.StatusInternalServerError), "503": plain(http.StatusServiceUnavailable),
		// a misrouted or renamed route, a proxy's limits or redirects: not the audit service judging the batch
		"404": plain(http.StatusNotFound), "405": plain(http.StatusMethodNotAllowed), "410": plain(http.StatusGone),
		"413": plain(http.StatusRequestEntityTooLarge), "302": plain(http.StatusFound), "200": plain(http.StatusOK),
		// the audit service refuses a batch as a whole only when it is malformed, empty or over
		// its max_batch_size, and reports invalid events in a 202: never the file's fault (the
		// body is ignored)
		"400 with the service's JSON error": func(w http.ResponseWriter, r *http.Request) { rejectBatch(w, http.StatusBadRequest) },
		"422":                               plain(http.StatusUnprocessableEntity),
	}
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			srv := newTestAuditServer(t)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
			fr.maxFileRetries = 1
			logs := &syncBuffer{}
			fr.log = bufTestLogger(logs)
			event := makeTestFinalEvent()
			writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{event})
			ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

			srv.batchHandler = handler
			for range 3 { // past maxFileRetries
				err := fr.replayFiles(context.Background())
				require.Error(t, err)
				if name == "413" || name == "400 with the service's JSON error" {
					assert.Contains(t, err.Error(), "check FileReplayConfig.BatchSize", "the likely fix is the batch size, not the file")
				}
			}
			assert.Empty(t, fr.fileRetries, "not counted")
			assert.NoDirExists(t, filepath.Join(dir, ".failed"))
			assert.Contains(t, logs.String(), "counted=false")

			srv.batchHandler = nil
			require.NoError(t, fr.replayFiles(context.Background()))
			assert.Equal(t, []string{event.ID.String()}, receivedIDs(srv), "replayed once the batch path works")
			assert.Empty(t, jsonlFiles(t, dir))
		})
	}
}

// A path failure (every file would fail the same way) stops the run, so later files don't
// resend their batches into it; 400 and 422 too.
func TestFileReplay_PathFailure_StopsTheRun(t *testing.T) {
	for name, handler := range map[string]func(http.ResponseWriter, *http.Request){
		"503":                               func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
		"400 with the service's JSON error": func(w http.ResponseWriter, r *http.Request) { rejectBatch(w, http.StatusBadRequest) },
		"422":                               func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusUnprocessableEntity) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			srv := newTestAuditServer(t)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
			var posts atomic.Int32
			srv.batchHandler = func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				handler(w, r)
			}
			fr.batchSize = 1 // two events per file: the first fails on the full-batch send path
			for _, day := range []string{"01", "02", "03"} {
				writeTestJSONL(t, dir, "audit-2026-01-"+day+".jsonl", []FinalAuditEvent{makeTestFinalEvent(), makeTestFinalEvent()})
				ageFile(t, filepath.Join(dir, "audit-2026-01-"+day+".jsonl"))
			}
			require.Error(t, fr.replayFiles(context.Background()))
			assert.Equal(t, int32(1), posts.Load(), "one batch tried, then the run stops")
			assert.Empty(t, fr.fileRetries)
		})
	}
}

// A file that can't be removed after its events were sent is a local failure: not counted,
// the run goes on, and the next run only removes it (AIN-356 AC-6).
func TestFileReplay_RemoveFails_SkippedNotCountedOnlyRemovedNextRun(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove in a read-only directory")
	}
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	first, second := makeTestFinalEvent(), makeTestFinalEvent()
	// already claimed: no rename needed, so only the remove needs write access
	writeTestJSONL(t, dir, "audit-2026-01-01.replay-1700000000000000000.jsonl", []FinalAuditEvent{first})
	writeTestJSONL(t, dir, "audit-2026-01-02.replay-1700000000000000000.jsonl", []FinalAuditEvent{second})
	for _, name := range jsonlFiles(t, dir) {
		ageFile(t, filepath.Join(dir, name))
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	require.NoError(t, os.Chmod(dir, 0o500))

	err := fr.replayFiles(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "file replayer: 2 file(s) could not be replayed this run, first: remove file: ")
	assert.Equal(t, []string{first.ID.String(), second.ID.String()}, receivedIDs(srv), "the run went on to the second file")
	assert.Empty(t, fr.fileRetries, "not counted")

	require.NoError(t, os.Chmod(dir, 0o700))
	require.NoError(t, fr.replayFiles(context.Background()))
	assert.Equal(t, int32(2), srv.batchCalls.Load(), "nothing sent again")
	assert.Empty(t, jsonlFiles(t, dir))
}

// canceledAfterFirstCheck is a context whose Err reports cancellation from its second call on.
// replayFiles checks it once before each file and replayFile before each batch it sends, so the
// run is canceled before the second file when the first is unreadable (it fails before sending),
// and inside the first file when that one is readable.
type canceledAfterFirstCheck struct {
	context.Context
	calls atomic.Int32
}

func (c *canceledAfterFirstCheck) Err() error {
	if c.calls.Add(1) > 1 {
		return context.Canceled
	}
	return nil
}

// A run canceled between files still reports the files it went past.
func TestFileReplay_CanceledBetweenFiles_KeepsTheSummary(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	writePoisonJSONL(t, dir, "audit-2026-01-01.jsonl") // can't be read: skipped, the run goes on
	writeTestJSONL(t, dir, "audit-2026-01-02.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	for _, name := range jsonlFiles(t, dir) {
		ageFile(t, filepath.Join(dir, name))
	}

	err := fr.replayFiles(&canceledAfterFirstCheck{Context: context.Background()})
	require.ErrorIs(t, err, context.Canceled)
	assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be replayed this run, first: scan file: ")
	assert.Empty(t, receivedIDs(srv), "canceled before the second file")
}

// A run canceled inside a file (a shutdown) sends nothing more, doesn't count the file and
// leaves it on disk for the next run.
func TestFileReplay_CanceledInsideAFile_NotCountedKeptOnDisk(t *testing.T) {
	for name, batchSize := range map[string]int{"before a full batch": 1, "before the last batch": 100} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			srv := newTestAuditServer(t)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
			fr.batchSize = batchSize
			const file = "audit-2026-01-01.replay-1700000000000000000.jsonl"
			writeTestJSONL(t, dir, file, []FinalAuditEvent{makeTestFinalEvent()})
			ageFile(t, filepath.Join(dir, file))

			require.ErrorIs(t, fr.replayFiles(&canceledAfterFirstCheck{Context: context.Background()}), context.Canceled)
			assert.Empty(t, receivedIDs(srv))
			assert.Empty(t, fr.fileRetries, "not counted")
			assert.Equal(t, []string{file}, jsonlFiles(t, dir))
		})
	}
}

// A file that can't be opened is skipped for this run, not counted; the files after it are
// replayed.
func TestFileReplay_UnreadableFile_SkippedLaterFilesReplayed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a file with mode 000")
	}
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1
	unreadable := "audit-2026-01-01.replay-1700000000000000000.jsonl"
	writeTestJSONL(t, dir, unreadable, []FinalAuditEvent{makeTestFinalEvent()})
	require.NoError(t, os.Chmod(filepath.Join(dir, unreadable), 0))
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, unreadable), 0o600) })
	good := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-02.jsonl", []FinalAuditEvent{good})
	ageFile(t, filepath.Join(dir, unreadable))
	ageFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl"))

	for range 3 {
		err := fr.replayFiles(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be replayed this run, first: open file: ")
	}
	assert.Equal(t, []string{good.ID.String()}, receivedIDs(srv), "the file after it is replayed")
	assert.Empty(t, fr.fileRetries, "not counted")
	assert.NoDirExists(t, filepath.Join(dir, ".failed"))
	assert.Equal(t, []string{unreadable}, jsonlFiles(t, dir))
}

func TestFileReplay_TokenError_NotCounted(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	hw, err := NewHTTPWriter(HTTPWriterConfig{BaseURL: srv.server.URL, ServiceName: "test-service", Timeout: 5 * time.Second},
		&errorTokenProvider{err: errors.New("token endpoint unreachable")}, replayTestLogger())
	require.NoError(t, err)
	fr := newTestFileReplayer(t, dir, hw)
	fr.maxFileRetries = 1
	writeTestJSONL(t, dir, "audit-2026-01-01.jsonl", []FinalAuditEvent{makeTestFinalEvent()})
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))

	for range 3 {
		require.Error(t, fr.replayFiles(context.Background()))
	}
	assert.Empty(t, fr.fileRetries)
	assert.NoDirExists(t, filepath.Join(dir, ".failed"))
	assert.Len(t, jsonlFiles(t, dir), 1, "kept for a later replay")
}

// The only failure counted against a file is one in the file: a line the replayer can't read.
// It is counted (with the log's level, file, count and cause), the run goes on to the next
// file, and the file is quarantined after maxFileRetries.
func TestFileReplay_UnreadableLine_CountedAndQuarantined(t *testing.T) {
	dir := t.TempDir()
	srv := newTestAuditServer(t)
	fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
	fr.maxFileRetries = 1
	logs := &syncBuffer{}
	fr.log = bufTestLogger(logs)
	writePoisonJSONL(t, dir, "audit-2026-01-01.jsonl")
	ageFile(t, filepath.Join(dir, "audit-2026-01-01.jsonl"))
	good := makeTestFinalEvent()
	writeTestJSONL(t, dir, "audit-2026-01-02.jsonl", []FinalAuditEvent{good})
	ageFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl"))

	err := fr.replayFiles(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "file replayer: 1 file(s) could not be replayed this run, first: scan file: ")
	assert.ErrorIs(t, err, bufio.ErrTooLong, "the summary unwraps to its first cause")
	require.Len(t, fr.fileRetries, 1, "counted")
	for _, want := range []string{`level=WARN msg="file replayer: file replay failed" file=audit-2026-01-01.replay-`, "counted=true retry_count=1", `error="file replayer: scan file: `} {
		assert.Contains(t, logs.String(), want)
	}
	assert.Equal(t, []string{good.ID.String()}, receivedIDs(srv), "the run went on to the next file")

	require.NoError(t, fr.replayFiles(context.Background()))
	failed, err := os.ReadDir(filepath.Join(dir, ".failed"))
	require.NoError(t, err)
	assert.Len(t, failed, 1, "quarantined")
	assert.Empty(t, jsonlFiles(t, dir))
}
