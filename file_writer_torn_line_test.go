package audit

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AIN-356 AC-9: an event written after a half-written line gets its own line, so the replay sends
// it. The half line itself can't be read; the replay logs and skips it.
func TestFileWriter_HalfWrittenLastLine_NextEventReplayed(t *testing.T) {
	const name = "audit-2026-01-02.jsonl"
	const half = `{"id":"0190`
	appendHalfLine := func(t *testing.T, path string) {
		t.Helper()
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		require.NoError(t, err)
		_, err = f.WriteString(half)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}
	for what, prepare := range map[string]func(t *testing.T, fw *FileWriter, path string){
		"left by a crash": func(t *testing.T, _ *FileWriter, path string) {
			appendHalfLine(t, path)
		},
		"after a failed write": func(t *testing.T, fw *FileWriter, path string) {
			restore := breakWrites(t, fw)
			require.Error(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
			appendHalfLine(t, path) // what a full disk leaves of it
			restore()
		},
	} {
		t.Run(what, func(t *testing.T) {
			dir := t.TempDir()
			fw := newClaimTestWriter(t, dir)
			path := filepath.Join(dir, name)
			prepare(t, fw, path)

			first, second := makeTestFinalEvent(), makeTestFinalEvent()
			require.NoError(t, fw.writeBatch(context.Background(), []FinalAuditEvent{first, second}))
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.NotContains(t, string(data), "\n\n", "one line break, not one per event")

			srv := newTestAuditServer(t)
			fr := newTestFileReplayer(t, dir, newTestHTTPWriter(t, srv.server.URL))
			fr.writer = fw
			ageFile(t, path)
			require.NoError(t, fr.replayFiles(context.Background()))
			assert.Equal(t, []string{first.ID.String(), second.ID.String()}, receivedIDs(srv))
			assert.Empty(t, jsonlFiles(t, dir))
		})
	}
}

// A file that ends with a whole line is continued without an extra line break, and an empty file
// starts with its first event.
func TestFileWriter_WholeLastLine_NoExtraLineBreak(t *testing.T) {
	dir := t.TempDir()
	first, second := makeTestFinalEvent(), makeTestFinalEvent()
	for _, e := range []FinalAuditEvent{first, second} { // each time a new writer opens the file
		fw := newClaimTestWriter(t, dir)
		require.NoError(t, fw.writeBatch(context.Background(), []FinalAuditEvent{e}))
	}
	data, err := os.ReadFile(filepath.Join(dir, "audit-2026-01-02.jsonl"))
	require.NoError(t, err)
	assert.NotContains(t, string(data), "\n\n")
	assert.NotEqual(t, byte('\n'), data[0])
	assert.Len(t, eventIDsInFile(t, filepath.Join(dir, "audit-2026-01-02.jsonl")), 2)
}

// A file that can't be read back may end with a half line: the next event starts on a new line.
func TestFileWriter_FileCannotBeRead_NextEventOnItsOwnLine(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a write-only file")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "audit-2026-01-02.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("{half"), 0o600))
	require.NoError(t, os.Chmod(path, 0o200))
	fw := newClaimTestWriter(t, dir)
	require.NoError(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))

	require.NoError(t, os.Chmod(path, 0o600))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(data), "{half\n{"), "got %.20q", data)
}

// After a failed sync the disk may have taken only a part of the last line.
func TestFileWriter_SyncFails_NextEventStartsANewLine(t *testing.T) {
	fw := newClaimTestWriter(t, t.TempDir())
	r := breakSync(t, fw)
	require.Error(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	require.Error(t, fw.writeBatch(context.Background(), []FinalAuditEvent{makeTestFinalEvent()}))
	fw.mu.Lock()
	fw.closeCurrent()
	fw.mu.Unlock()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	assert.Contains(t, string(data), "}\n\n{")
}
