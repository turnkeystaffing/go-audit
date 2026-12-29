package audit

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"encoding/json"
)

// FileWriter implements AuditWriter for file-based audit logging with rotation.
// This is a NON-CRITICAL writer - failures will be logged but not block operations.
type FileWriter struct {
	directory     string
	rotation      string // daily, hourly, size
	maxSize       int64
	log           *slog.Logger
	currentFile   *os.File
	currentPath   string // path currentFile was opened at
	currentSize   int64
	currentDate   string
	lastStart     int64 // the time in the last file name (size rotation)
	tornLine      bool  // the open file may end with a half-written line (see endsTorn)
	mu            sync.Mutex
	lastHealthAt  time.Time        // last successful health check timestamp
	lastHealthErr error            // cached health check result
	now           func() time.Time // the clock rotation reads (time.Now; pinned in tests)
}

// NewFileWriter creates a new file-based audit writer.
func NewFileWriter(directory, rotation string, maxSize int64, log *slog.Logger) (*FileWriter, error) {
	if log == nil {
		panic("audit: logger is required")
	}
	if directory == "" {
		return nil, fmt.Errorf("directory is required")
	}

	// Create directory if it doesn't exist
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, fmt.Errorf("failed to create directory: %w", err)
	}

	return &FileWriter{
		directory: directory,
		rotation:  rotation,
		maxSize:   maxSize,
		log:       log,
		now:       time.Now,
	}, nil
}

// WriteBatch writes audit events to file with rotation.
// This is a non-critical writer - always returns nil and logs errors internally.
func (w *FileWriter) WriteBatch(ctx context.Context, events []FinalAuditEvent) error {
	_ = w.writeBatch(ctx, events)
	return nil
}

// partialWriteError says that only some events of a batch may not be in the file.
type partialWriteError struct {
	lost int
	err  error // the first one
}

func (e *partialWriteError) Error() string { return e.err.Error() }
func (e *partialWriteError) Unwrap() error { return e.err }

// writeBatch is WriteBatch with the outcome: it returns the first error of an event that may not
// be in the file, in a partialWriteError when others are. The router needs it, as the file is
// often an event's last place (see deliver). After a failed sync the events may be in the file all the same; one that is also sent another
// way is stored once.
func (w *FileWriter) writeBatch(_ context.Context, events []FinalAuditEvent) error {
	if len(events) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	start := time.Now()
	successCount := 0 // events written, less those of a failed sync
	unsynced := 0     // events in the open file since its last sync
	var firstErr error
	failed := func(err error) {
		if firstErr == nil {
			firstErr = err
		}
	}
	sync := func() {
		if err := w.currentFile.Sync(); err != nil {
			w.invalidateHealthCache()
			w.log.Error("Failed to sync audit log file",
				"error", err)
			failed(fmt.Errorf("file writer: sync file: %w", err))
			w.tornLine = true // the disk may have taken only a part
			successCount -= unsynced
		}
		unsynced = 0
	}

	// Ensure file is open and check rotation
	if err := w.ensureFile(); err != nil {
		w.invalidateHealthCache()
		w.log.Error("Failed to ensure audit log file",
			"error", err)
		return fmt.Errorf("file writer: open file: %w", err)
	}

	for _, event := range events {
		eventJSON, err := json.Marshal(event)
		if err != nil {
			w.log.Error("Failed to marshal audit event to JSON",
				"error", err,
				"event_id", event.ID)
			failed(fmt.Errorf("file writer: marshal event: %w", err))
			continue
		}

		if w.currentFile == nil { // the event before this one filled the file
			if err := w.ensureFile(); err != nil {
				w.invalidateHealthCache()
				w.log.Error("Failed to ensure audit log file after rotation",
					"error", err)
				failed(fmt.Errorf("file writer: open file: %w", err))
				continue
			}
		}

		// Write JSON line to file
		line := string(eventJSON) + "\n"
		if w.tornLine {
			line = "\n" + line // keeps the event readable; the replay sets the half line before it aside
		}
		n, err := w.currentFile.WriteString(line)
		w.tornLine = err != nil
		if err != nil {
			w.invalidateHealthCache()
			w.log.Error("Failed to write audit event to file",
				"error", err,
				"event_id", event.ID)
			failed(fmt.Errorf("file writer: write event: %w", err))
			continue
		}

		w.currentSize += int64(n)
		successCount++
		unsynced++

		// Check size rotation: the next event opens a new file
		if w.rotation == "size" && w.currentSize >= w.maxSize {
			sync()
			w.closeCurrent()
		}
	}

	// Sync to disk
	if w.currentFile != nil {
		sync()
	}

	w.log.Debug("Wrote audit events to file",
		"batch_size", len(events),
		"success_count", successCount,
		"duration_ms", time.Since(start).Milliseconds())

	if firstErr != nil && successCount > 0 {
		return &partialWriteError{lost: len(events) - successCount, err: firstErr}
	}
	return firstErr
}

// filePath is the file for a date. With size rotation a day has several, each named after the time it
// was started (audit-<date>.<unix nanos>.jsonl): the names sort in the order the files were written
// in (see replayOrderKey), and a name is never used again after the replayer took its file.
func (w *FileWriter) filePath(date string) string {
	if w.rotation == "size" {
		w.lastStart = max(time.Now().UnixNano(), w.lastStart+1) // the clock may have been set back
		date = fmt.Sprintf("%s.%d", date, w.lastStart)
	}
	return filepath.Join(w.directory, fmt.Sprintf("audit-%s.jsonl", date))
}

// ensureFile opens the current log file or creates a new one.
func (w *FileWriter) ensureFile() error {
	now := w.now()
	var dateFormat string

	switch w.rotation {
	case "hourly":
		dateFormat = now.Format("2006-01-02-15")
	case "daily":
		dateFormat = now.Format("2006-01-02")
	case "size":
		dateFormat = now.Format("2006-01-02")
	default:
		dateFormat = now.Format("2006-01-02")
	}

	// Check if rotation needed (date changed)
	if w.currentFile != nil && w.currentDate != dateFormat {
		w.closeCurrent()
	}

	// Reopen when the open file is gone from its path (it was removed or renamed, e.g. by a
	// FileReplayer not wired to this writer): writing on would put events into a file nobody
	// can read (AIN-347 AC-26).
	if w.currentFile != nil && w.openFileGone() {
		w.closeCurrent()
	}

	// Open file if not already open
	if w.currentFile == nil {
		filename := w.filePath(dateFormat)
		f, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return fmt.Errorf("failed to open audit log file: %w", err)
		}

		// Get current file size
		stat, err := f.Stat()
		if err != nil {
			f.Close()
			return fmt.Errorf("failed to stat audit log file: %w", err)
		}

		w.currentFile = f
		w.currentPath = filename
		w.currentSize = stat.Size()
		w.currentDate = dateFormat
		w.tornLine = w.currentSize > 0 && endsTorn(filename, w.currentSize)
	}

	return nil
}

// endsTorn reports whether a file of the given size doesn't end with a line break: a crash or a
// full disk left half a line. An event appended to it would be unreadable for the replay, which
// sets such a line aside (AIN-356). A file that can't be read counts as torn:
// an empty line does no harm.
func endsTorn(path string, size int64) bool {
	f, err := os.Open(path)
	if err != nil {
		return true
	}
	defer f.Close()
	last := make([]byte, 1)
	_, err = f.ReadAt(last, size-1)
	return err != nil || last[0] != '\n'
}

// openFileGone reports whether currentPath no longer names currentFile: nothing is there, or
// another file is. A path that can't be checked (permissions, a mount error) is not gone: the
// open file still takes writes, and reopening it would fail and lose the batch (mu must be
// held, with a file open).
func (w *FileWriter) openFileGone() bool {
	onDisk, err := os.Stat(w.currentPath)
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	open, err := w.currentFile.Stat()
	return err != nil || !os.SameFile(onDisk, open)
}

// closeCurrent closes the open file (rotation, a claim, a file gone from its path), logging a
// close error; ensureFile opens the next file either way (mu must be held, with a file open).
func (w *FileWriter) closeCurrent() {
	if err := w.currentFile.Close(); err != nil {
		w.log.Error("Failed to close audit log file", "error", err)
	}
	w.currentFile = nil
	w.currentPath = ""
	w.currentSize = 0
}

// claimFile claims path for a FileReplayer (see claimIdleFile). When path is the file this writer
// has open, the writer closes it, all under its lock, so no batch can be written into dest after
// the replayer has read it; the next batch opens a new file at path (AIN-347 AC-26). It is closed
// after the rename: a failed claim leaves the writer its open file. The file is recognised by its
// name (both use one directory), not by a file system check, which could fail and leave dest open
// here; closing it needlessly only means a reopen.
func (w *FileWriter) claimFile(path, dest string, minAge time.Duration) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := claimIdleFile(path, dest, minAge); err != nil {
		return err
	}
	if w.currentFile != nil && filepath.Base(path) == filepath.Base(w.currentPath) {
		w.closeCurrent()
	}
	return nil
}

// Shutdown flushes all pending events and closes the file.
func (w *FileWriter) Shutdown(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.currentFile != nil {
		if err := w.currentFile.Sync(); err != nil {
			w.log.Error("Failed to sync audit log file on shutdown",
				"error", err)
		}
		if err := w.currentFile.Close(); err != nil {
			w.log.Error("Failed to close audit log file on shutdown",
				"error", err)
		}
		w.currentFile = nil
		w.currentPath = ""
	}

	w.log.Info("FileWriter shutdown complete")
	return nil
}

// invalidateHealthCache forces the next Health() call to perform a real check.
// Called when WriteBatch encounters I/O errors (mu must already be held).
func (w *FileWriter) invalidateHealthCache() {
	w.lastHealthAt = time.Time{}
}

// Health checks file system availability and writability.
// Results are cached for 30 seconds to avoid repeated disk I/O on frequent health checks.
// The cache is invalidated on write errors so failures are reported promptly.
func (w *FileWriter) Health(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	const healthCacheTTL = 30 * time.Second
	if time.Since(w.lastHealthAt) < healthCacheTTL {
		return w.lastHealthErr
	}

	// Check directory exists and is writable
	testFile := filepath.Join(w.directory, ".health_check")
	f, err := os.Create(testFile)
	if err != nil {
		w.lastHealthAt = time.Now()
		w.lastHealthErr = fmt.Errorf("file directory not writable: %w", err)
		return w.lastHealthErr
	}
	f.Close()
	os.Remove(testFile)

	w.lastHealthAt = time.Now()
	w.lastHealthErr = nil
	return nil
}

// Name returns the unique identifier for this writer.
func (w *FileWriter) Name() string {
	return "file"
}

var _ AuditWriter = (*FileWriter)(nil)
