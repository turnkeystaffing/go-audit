package audit

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// FileReplayConfig configures the FileReplayer for replaying buffered JSONL files via HTTPWriter.
// Per P3 (hardening): this config is component-specific, separate from AuditConfig (pipeline config).
type FileReplayConfig struct {
	Directory     string        // Directory to scan for JSONL files (must match FileWriter output)
	CheckInterval time.Duration // How often to check service health (default: 30s)
	BatchSize     int           // Events per request to the audit service (default: 100)
	MaxBackoff    time.Duration // Maximum backoff for recovery polling (default: 5m)
}

// DefaultFileReplayConfig returns a FileReplayConfig with sensible defaults.
// Directory must be set by the caller.
func DefaultFileReplayConfig(directory string) FileReplayConfig {
	return FileReplayConfig{
		Directory:     directory,
		CheckInterval: 30 * time.Second,
		BatchSize:     100,
		MaxBackoff:    5 * time.Minute,
	}
}

// Validate checks the FileReplayConfig and applies defaults for zero values.
func (c *FileReplayConfig) Validate() error {
	if c.Directory == "" {
		return fmt.Errorf("file replayer: directory is required")
	}

	if c.CheckInterval < 0 {
		return fmt.Errorf("file replayer: check interval must not be negative")
	}
	if c.CheckInterval == 0 {
		c.CheckInterval = 30 * time.Second
	}

	if c.BatchSize < 0 {
		return fmt.Errorf("file replayer: batch size must not be negative")
	}
	if c.BatchSize == 0 {
		c.BatchSize = 100
	}

	if c.MaxBackoff < 0 {
		return fmt.Errorf("file replayer: max backoff must not be negative")
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = 5 * time.Minute
	}

	return nil
}

// calcBackoff computes exponential backoff: base * 2^attempt, capped at max.
// Same algorithm as HTTPWriter.backoffDelay().
func calcBackoff(base, max time.Duration, attempt int) time.Duration {
	delay := base
	for i := 0; i < attempt; i++ {
		delay *= 2
		if delay > max {
			return max
		}
	}
	return delay
}

// FileReplayer is a background goroutine that reads JSONL files written by FileWriter
// and replays them via HTTPWriter when the audit service recovers. Before reading a file it
// claims it: it renames it to <name>.replay-<unix nanos>.jsonl, through the FileWriter when
// one is wired (NewProducerRouter does), so the writer starts a new file for later events and
// only the claimed file is removed after its events are sent (AIN-347 AC-26). A claimed file
// left by a stopped replay is replayed under its claimed name on the next run. A run that fails
// inside a file leaves its position, and the next run continues there (AIN-356); the position is
// in memory, so a new process sends the file from the top, and the audit service stores a
// repeated event once. A line that can't be delivered (over maxReplayLineSize, not an event, or
// refused by the audit service) is set aside in .failed when its file is done, and the events around
// it are sent. Only a file that can't be read counts toward quarantine in .failed; no answer of the
// audit service does (see replayFiles: file, local and path failures).
// It does NOT implement AuditWriter — it is a lifecycle component with Start()/Shutdown().
type FileReplayer struct {
	httpWriter     *HTTPWriter
	directory      string
	checkInterval  time.Duration
	batchSize      int
	maxBackoff     time.Duration
	maxFileRetries int // default: 10 — poison pill prevention
	log            *slog.Logger
	writer         *FileWriter // the FileWriter writing to directory; claims go through it (nil: plain rename)

	lifecycle   sync.Mutex // held by Start and Shutdown while they change the next three
	stopCh      chan struct{}
	doneCh      chan struct{} // closed when the replay goroutine has ended; nil before the first Start
	running     atomic.Bool
	fileRetries map[string]int            // in-memory retry counter per filename
	positions   map[string]replayPosition // how far each claimed file was sent, by filename
	progressed  bool                      // the current run got a batch through

	batchPause   time.Duration // from the answer to a batch to the next batch (see sendBatch)
	lastAnswerAt time.Time     // when the last batch was answered, in any file or run

	now   func() time.Time                     // the clock batchPause reads (time.Now; tests control it)
	after func(time.Duration) <-chan time.Time // waits for batchPause and between runs (time.After; tests control it)

	open   func(path string) (*os.File, error) // opens a file to read it (os.Open; tests make reading fail)
	remove func(path string) error             // removes a sent file (os.Remove; tests make it fail)
}

const defaultMaxFileRetries = 10

// replayBatchPause keeps a replay at 60 batches per minute or less. The audit service takes 100
// per minute by default (its batch_rate_limit_per_minute), so live events still get through
// (AIN-356). The limit is per client: producers that share a client ID share it, and when several
// of them replay at once they can reach it. Live events then take the router's fallback path.
const replayBatchPause = time.Second

// NewFileReplayer creates a new FileReplayer that replays buffered JSONL files via HTTPWriter.
// A replayer built here claims files with a plain rename, and the FileWriter only notices at
// its next batch: a batch being written at that moment can still land in a claimed file. When a
// FileWriter writes to the same directory, build both through NewProducerRouter, which wires
// the claim through the writer's lock. Use one directory per producer: replayers or writers of
// other processes on the same directory are not coordinated.
func NewFileReplayer(cfg FileReplayConfig, httpWriter *HTTPWriter, log *slog.Logger) (*FileReplayer, error) {
	if log == nil {
		panic("audit: logger is required")
	}
	if httpWriter == nil {
		panic("audit: http writer is required")
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &FileReplayer{
		httpWriter:     httpWriter,
		directory:      cfg.Directory,
		checkInterval:  cfg.CheckInterval,
		batchSize:      cfg.BatchSize,
		maxBackoff:     cfg.MaxBackoff,
		maxFileRetries: defaultMaxFileRetries,
		log:            log,
		fileRetries:    make(map[string]int),
		positions:      make(map[string]replayPosition),
		batchPause:     replayBatchPause,
		now:            time.Now,
		after:          time.After,
		open:           os.Open,
		remove:         os.Remove,
	}, nil
}

// Start begins the background replay goroutine. After a Shutdown that timed out it returns an error
// until the old goroutine has ended: two would send the same file.
func (fr *FileReplayer) Start(ctx context.Context) error {
	fr.lifecycle.Lock()
	defer fr.lifecycle.Unlock()
	if fr.running.Load() {
		return fmt.Errorf("file replayer: already running")
	}
	if fr.doneCh != nil {
		select {
		case <-fr.doneCh:
		default:
			return fmt.Errorf("file replayer: still stopping")
		}
	}
	fr.running.Store(true)

	fr.stopCh = make(chan struct{})
	fr.doneCh = make(chan struct{})

	go fr.runLoop(ctx)

	fr.log.Info("file replayer started",
		"directory", fr.directory,
		"check_interval", fr.checkInterval,
		"batch_size", fr.batchSize)

	return nil
}

// runLoop is the background goroutine that polls HTTPWriter health and replays files on recovery.
func (fr *FileReplayer) runLoop(ctx context.Context) {
	defer close(fr.doneCh)
	defer func() {
		if recovered := recover(); recovered != nil {
			fr.log.Error("file replayer: goroutine panicked",
				"panic", recovered,
				"stack", string(debug.Stack()))
		}
	}()

	attempt := 0

	for {
		delay := calcBackoff(fr.checkInterval, fr.maxBackoff, attempt)

		select {
		case <-fr.stopCh:
			fr.log.Info("file replayer: stop signal received")
			return
		case <-ctx.Done():
			fr.log.Info("file replayer: context canceled")
			return
		case <-fr.after(delay):
		}

		// Check health — note: HTTPWriter.Health() caches results for 30s.
		// Recovery detection latency = backoff_delay + up to 30s cache staleness.
		// Cache is invalidated when the request for a batch fails, so normal operation is unaffected.
		if err := fr.httpWriter.Health(ctx); err != nil {
			attempt++
			fr.log.Debug("file replayer: service unhealthy, backing off",
				"attempt", attempt,
				"next_delay", calcBackoff(fr.checkInterval, fr.maxBackoff, attempt))
			continue
		}

		// Service healthy — attempt replay
		if err := fr.replayFiles(ctx); err != nil {
			if errors.Is(err, errReplayStopped) {
				fr.log.Info("file replayer: stop signal received during a replay")
				return
			}
			attempt++
			if fr.progressed {
				attempt = 0 // the audit service takes batches: don't wait longer each time
			}
			fr.log.Warn("file replayer: replay failed, backing off",
				"error", err,
				"attempt", attempt)
			continue
		}

		// Success — reset backoff
		attempt = 0
	}
}

// replayFiles scans the directory for JSONL files and replays them in chronological order.
func (fr *FileReplayer) replayFiles(ctx context.Context) error {
	fr.progressed = false
	entries, err := os.ReadDir(fr.directory)
	if err != nil {
		return fmt.Errorf(replayerErrPrefix+"read directory: %w", err)
	}

	// Filter and sort JSONL files chronologically (oldest first, see replayOrderKey)
	var files []string

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}

		files = append(files, entry.Name())
	}

	// Oldest first: by name, which includes the date; for the same date, files claimed earlier
	// (older events, left by a failed or stopped replay) before the unclaimed file.
	sort.Slice(files, func(i, j int) bool {
		return replayOrderKey(files[i]) < replayOrderKey(files[j])
	})

	// A claimed file someone removed is not replayed any more: forget its position
	maps.DeleteFunc(fr.positions, func(name string, _ replayPosition) bool {
		return !slices.Contains(files, name)
	})

	var stuck stuckFiles // files this run couldn't replay and went past
	for _, scanned := range files {
		// Check for a shutdown or a canceled context before processing each file
		if err := fr.stopped(ctx); err != nil {
			return withStuck(err, stuck)
		}

		// A file that can't be claimed (its age can't be read, or the file system refuses the
		// rename: permissions, name length) is skipped for this run, not counted: the failure is
		// the environment's, not the file's, and the writer reuses the unclaimed name. Its
		// events stay on disk and the claim is tried again on the next run; the files
		// after it are still replayed. The run returns an error (one for all stuck files),
		// so the loop backs off.
		name, err := fr.takeFile(scanned)
		switch {
		case errors.Is(err, errActiveFile):
			fr.log.Debug("file replayer: skipping active file", "file", scanned, "reason", err)
			continue
		case errors.Is(err, fs.ErrNotExist):
			continue // gone since the scan
		case err != nil:
			fr.log.Warn("file replayer: file claim failed",
				"file", scanned,
				"error", err)
			stuck.add(fmt.Errorf("claim file: %w", err))
			continue
		}
		filePath := filepath.Join(fr.directory, name)

		// Poison pill check: only claimed files are counted and quarantined, and only for
		// failures of the file itself (see fileFailure). A claimed name is unique and the
		// writer never writes to it.
		if fr.fileRetries[name] >= fr.maxFileRetries {
			fr.log.Error("file replayer: file exceeded max retries, moving to .failed",
				"file", name,
				"retries", fr.fileRetries[name])
			if err := fr.moveToFailed(filePath); err != nil {
				fr.log.Error("file replayer: failed to move file",
					"file", name,
					"error", err)
				stuck.add(fmt.Errorf("quarantine file: %w", err))
				continue // still counted: skipped on later runs, the move is tried again
			}
			delete(fr.fileRetries, name)
			delete(fr.positions, name)
			continue
		}

		// Three outcomes (see fileFailure, localFailure): a file the replayer can't read is
		// counted and the run goes on; a failure local to this file (open, remove) is skipped,
		// not counted, and the run goes on; anything else is a failure of the path to the audit
		// service: the run stops, so later files don't resend their batches into it. No answer of
		// the audit service counts against a file: the service (get-native-platform's audit
		// ingestion) refuses a batch as a whole only when it is malformed, empty, or over its
		// max_batch_size or body limit. A body over the limit can come from one file's events: that
		// file and all files after it then wait at the longest backoff until the limit or BatchSize
		// is changed, and none is quarantined. A 202 can still refuse single events: HTTPWriter
		// logs them, and they are set aside (see setAside), not sent again.
		if err := fr.replayFile(ctx, filePath); err != nil {
			switch {
			case isFileFailure(err):
				fr.fileRetries[name]++
				fr.logReplayFailure(name, err, true)
				stuck.add(err)
				continue
			case isLocalFailure(err):
				fr.logReplayFailure(name, err, false)
				stuck.add(err)
				continue
			}
			if !errors.Is(err, errReplayStopped) {
				fr.logReplayFailure(name, err, false)
			}
			return withStuck(err, stuck)
		}

		// Successful replay — clear retry counter and position
		delete(fr.fileRetries, name)
		delete(fr.positions, name)
	}

	return stuck.err()
}

// stuckFiles sums up the files a run couldn't replay and went past: a claim or quarantine the
// file system refused, a file failure (counted), or a local failure. One error for all of
// them, so a directory full of stuck files doesn't make one error line per file.
type stuckFiles struct {
	count int
	first error
}

func (s *stuckFiles) add(err error) {
	if s.count == 0 {
		s.first = err
	}
	s.count++
}

func (s *stuckFiles) err() error {
	if s.count == 0 {
		return nil
	}
	return &stuckError{count: s.count, first: s.first}
}

// replayerErrPrefix starts the errors a replay run returns, except for a canceled context
// and errReplayStopped.
const replayerErrPrefix = "file replayer: "

// stuckError names the first cause once, without its own replayerErrPrefix.
type stuckError struct {
	count int
	first error
}

func (e *stuckError) Error() string {
	return fmt.Sprintf(replayerErrPrefix+"%d file(s) could not be replayed this run, first: %s",
		e.count, strings.TrimPrefix(e.first.Error(), replayerErrPrefix))
}

func (e *stuckError) Unwrap() error { return e.first }

// withStuck returns err, with the summary of the files the run went past when there are any.
func withStuck(err error, stuck stuckFiles) error {
	if stuckErr := stuck.err(); stuckErr != nil {
		return fmt.Errorf("%w; %w", err, stuckErr)
	}
	return err
}

// maxReplayLineSize is the longest JSONL line FileReplayer reads (1 MiB, newline included); it bounds
// replay memory. RedisQueueConsumer's limit is this plus 1 KiB for the service stamp
// (maxQueuedEventSize, redis_queue_consumer.go).
const maxReplayLineSize = 1 << 20

// replayPosition is where the next run continues in a claimed file: after the last batch the
// audit service answered with 202. It holds only for the file it was read from. Nothing here
// writes to a claimed file, but a person may repair or replace one: then it is sent from the top.
type replayPosition struct {
	file   fs.FileInfo // the file as it was opened
	offset int64       // bytes sent
	line   int         // lines read up to offset
	events int         // events sent
	aside  []lineSpan  // lines up to offset that couldn't be delivered (see setAside)
	sent   bool        // the whole file is sent, only its removal is left
}

// lineSpan is where a line, or several in a row, are in their file.
type lineSpan struct {
	offset, length int64
	lines          int
}

// addSpan adds a span, joined to the last one when it follows it directly: a file full of unreadable
// lines takes one span, not one per line.
func addSpan(spans []lineSpan, span lineSpan) []lineSpan {
	if last := len(spans) - 1; last >= 0 && spans[last].offset+spans[last].length == span.offset {
		spans[last].length += span.length
		spans[last].lines += span.lines
		return spans
	}
	return append(spans, span)
}

// holdsFor says whether info describes the file the position belongs to, unchanged.
func (p replayPosition) holdsFor(info fs.FileInfo) bool {
	return os.SameFile(p.file, info) && p.file.Size() == info.Size() && p.file.ModTime().Equal(info.ModTime())
}

// replayFile reads a single JSONL file from its position, deserializes events, and sends them
// via HTTPWriter. A file that is sent but couldn't be removed is only removed.
func (fr *FileReplayer) replayFile(ctx context.Context, filePath string) error {
	name := filepath.Base(filePath)
	pos, known := fr.positions[name]
	if known && pos.sent {
		return fr.removeSent(filePath, pos)
	}

	f, err := fr.open(filePath)
	if err != nil {
		return &localFailure{err: fmt.Errorf(replayerErrPrefix+"open file: %w", err)}
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return &localFailure{err: fmt.Errorf(replayerErrPrefix+"stat file: %w", err)}
	}
	if !known || !pos.holdsFor(info) {
		pos = replayPosition{file: info}
	}
	if _, err := f.Seek(pos.offset, io.SeekStart); err != nil {
		return &localFailure{err: fmt.Errorf(replayerErrPrefix+"seek file: %w", err)}
	}

	reader := bufio.NewReaderSize(f, 64*1024)
	read := pos.offset // end of the last line read; the reader itself reads ahead
	var batch []FinalAuditEvent
	var spans []lineSpan // where the batch's events are
	var aside []lineSpan // unreadable lines since the last batch sent
	lineNum := pos.line

	keep := func() {
		if isClaimedReplayFile(name) {
			fr.positions[name] = pos
		}
	}
	send := func() error {
		refused, err := fr.sendBatch(ctx, batch)
		if err != nil {
			return err
		}
		for _, i := range refused {
			aside = addSpan(aside, spans[i])
		}
		pos.offset, pos.line, pos.events = read, lineNum, pos.events+len(batch)-len(refused)
		pos.aside = append(pos.aside, aside...)
		keep()
		fr.log.Debug("file replayer: batch replayed",
			"file", name,
			"batch_size", len(batch))
		batch, spans, aside = batch[:0], spans[:0], nil
		return nil
	}

	for atEOF := false; !atEOF; {
		raw, length, err := readLine(reader)
		if err != nil && !errors.Is(err, io.EOF) {
			return &fileFailure{err: fmt.Errorf(replayerErrPrefix+"read file: %w", err)}
		}
		atEOF = err != nil
		if length == 0 {
			break
		}
		span := lineSpan{offset: read, length: length, lines: 1}
		read += length
		lineNum++

		if length > maxReplayLineSize {
			fr.log.Error("file replayer: line too long, setting it aside",
				"file", name,
				"line", lineNum,
				"length", length)
			aside = addSpan(aside, span)
			continue
		}
		line := bytes.TrimSpace(raw)

		// Skip empty lines
		if len(line) == 0 {
			if last := len(aside) - 1; last >= 0 && aside[last].offset+aside[last].length == span.offset {
				aside[last].length += length // so the unreadable line after it joins the same span
			}
			continue
		}

		// Deserialize using json.Unmarshal (NOT encode.FromJson — Design Decision #7, G6)
		var event FinalAuditEvent
		err = json.Unmarshal(line, &event)
		if err == nil && event.Action == "" {
			err = errors.New("not an audit event") // such as null; Log takes no event without an action
		}
		if err != nil {
			fr.log.Error("file replayer: malformed JSON line, setting it aside",
				"file", name,
				"line", lineNum,
				"error", err)
			aside = addSpan(aside, span)
			continue
		}

		batch, spans = append(batch, event), append(spans, span)

		// Send batch when full
		if len(batch) >= fr.batchSize {
			if err := send(); err != nil {
				return err
			}
		}
	}

	// Send remaining events
	if len(batch) > 0 {
		if err := send(); err != nil {
			return err
		}
	}

	// All events sent — delete file
	pos.aside = append(pos.aside, aside...)
	pos.sent = true
	keep()
	return fr.removeSent(filePath, pos)
}

// readLine reads up to and including the next line break and returns the line and its length. A line
// over maxReplayLineSize is read to its end but not returned, so it takes no memory. At the end of the
// file err is io.EOF, with a last line without a line break if there is one.
func readLine(r *bufio.Reader) (line []byte, length int64, err error) {
	for {
		part, err := r.ReadSlice('\n')
		length += int64(len(part))
		if length <= maxReplayLineSize {
			line = append(line, part...)
		} else {
			line = nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, length, err
		}
	}
}

// setAside copies lines that couldn't be delivered (too long, not an event, or refused by the audit
// service) into a file of their own in .failed before their file is removed, so nothing is lost and
// the events around them are still sent (AIN-356 AC-13). The copy is named after its source and its
// content: a new process that replays the source again writes the same file, not a second one, and
// never overwrites other lines.
func (fr *FileReplayer) setAside(filePath string, pos replayPosition) (err error) {
	src, err := fr.open(filePath)
	if err != nil {
		return err
	}
	defer src.Close()
	unchanged := func() error {
		info, err := src.Stat()
		if err == nil && !pos.holdsFor(info) {
			err = errFileChanged
		}
		return err
	}
	if err := unchanged(); err != nil {
		return err
	}
	tmp, err := fr.failedPath(filePath, ".lines.tmp")
	if err != nil {
		return err
	}
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	hash := sha256.New()
	lines := 0
	copyLines := func(to io.Writer) error {
		// in the file's order, and without anything between them, so the batches don't change the copy
		spans := slices.SortedFunc(slices.Values(pos.aside), func(a, b lineSpan) int { return cmp.Compare(a.offset, b.offset) })
		for _, span := range spans {
			lines += span.lines
			if _, err := io.CopyN(to, io.NewSectionReader(src, span.offset, span.length), span.length); err != nil {
				return err
			}
		}
		return nil
	}
	err = copyLines(io.MultiWriter(out, hash))
	if err == nil {
		err = out.Sync()
	}
	err = errors.Join(err, out.Close())
	if err == nil {
		err = unchanged()
	}
	dest := ""
	if err == nil {
		dest, err = fr.failedPath(filePath, fmt.Sprintf(".lines.%x", hash.Sum(nil)[:8]))
	}
	if err == nil {
		err = os.Rename(tmp, dest)
	}
	if err != nil {
		_ = os.Remove(tmp) // the next run writes it again
		return err
	}
	fr.log.Error("file replayer: lines that can't be delivered set aside",
		"file", filepath.Base(filePath),
		"lines", lines,
		"in", dest)
	return nil
}

// errFileChanged says a file is no longer the one that was read.
var errFileChanged = errors.New(replayerErrPrefix + "file changed during its replay")

// removeSent removes a file whose events are all sent, after setting aside its lines that couldn't be
// delivered, unless it is no longer the file that was read: then its events may be new ones, and the
// next run sends it from the top. A change in the instant between the check and the removal is not
// seen.
func (fr *FileReplayer) removeSent(filePath string, pos replayPosition) error {
	name := filepath.Base(filePath)
	unchanged := func() error {
		info, err := os.Stat(filePath)
		if err != nil {
			return fmt.Errorf(replayerErrPrefix+"stat sent file: %w", err)
		}
		if !pos.holdsFor(info) {
			delete(fr.positions, name)
			return errFileChanged
		}
		return nil
	}
	if err := unchanged(); err != nil {
		return &localFailure{err: err}
	}
	if len(pos.aside) > 0 {
		if err := fr.setAside(filePath, pos); err != nil {
			return &localFailure{err: fmt.Errorf(replayerErrPrefix+"set lines aside: %w", err)}
		}
		if err := unchanged(); err != nil { // the copy took time
			return &localFailure{err: err}
		}
		pos.aside = nil // once, also when the removal fails
		if isClaimedReplayFile(name) {
			fr.positions[name] = pos
		}
	}
	if err := fr.remove(filePath); err != nil {
		return &localFailure{err: fmt.Errorf(replayerErrPrefix+"remove file: %w", err)}
	}

	fr.log.Info("file replayer: file replayed and deleted",
		"file", filepath.Base(filePath),
		"events", pos.events)

	return nil
}

// errReplayStopped ends a run at a Shutdown. The file stays on disk for the next start.
var errReplayStopped = errors.New("replay stopped")

// stopped returns errReplayStopped after a Shutdown, or the context's error.
func (fr *FileReplayer) stopped(ctx context.Context) error {
	select {
	case <-fr.stopCh:
		return errReplayStopped
	default:
		return ctx.Err()
	}
}

// sendBatch sends one batch, at least batchPause after the answer to the one before it. It makes
// one request: a batch that fails is tried again on the next run, since quick retries would take
// the rate limit from live events (AIN-356). It returns the indexes of the events the audit service
// refused.
func (fr *FileReplayer) sendBatch(ctx context.Context, batch []FinalAuditEvent) (refused []int, err error) {
	if !fr.lastAnswerAt.IsZero() {
		if pause := fr.batchPause - fr.now().Sub(fr.lastAnswerAt); pause > 0 {
			select {
			case <-fr.stopCh:
			case <-ctx.Done():
			case <-fr.after(pause):
			}
		}
	}
	if err := fr.stopped(ctx); err != nil {
		return nil, err
	}

	refused, err = fr.httpWriter.writeBatchOnce(ctx, batch)
	fr.lastAnswerAt = fr.now()
	if err != nil {
		return nil, writeBatchError(err)
	}
	fr.progressed = true
	return refused, nil
}

// logReplayFailure logs a failed replay; counted says whether it counts toward
// maxFileRetries (with the file's count so far).
func (fr *FileReplayer) logReplayFailure(name string, err error, counted bool) {
	attrs := []any{"file", name, "error", err, "counted", counted}
	if counted {
		attrs = append(attrs, "retry_count", fr.fileRetries[name])
	}
	fr.log.Warn("file replayer: file replay failed", attrs...)
}

// fileFailure marks a replay error caused by the file itself: reading it fails. Only these count
// toward maxFileRetries and quarantine.
type fileFailure struct{ err error }

func (e *fileFailure) Error() string { return e.err.Error() }
func (e *fileFailure) Unwrap() error { return e.err }

func isFileFailure(err error) bool {
	var ff *fileFailure
	return errors.As(err, &ff)
}

// localFailure marks a replay error local to one file that doesn't say anything about its
// events: it can't be opened, can't be removed (or its undeliverable lines set aside) after its
// events were sent, or was changed
// meanwhile. Not counted; the file is skipped for the run (a sent file that can't be removed is
// only removed next run, a changed one is sent from the top).
type localFailure struct{ err error }

func (e *localFailure) Error() string { return e.err.Error() }
func (e *localFailure) Unwrap() error { return e.err }

func isLocalFailure(err error) bool {
	var lf *localFailure
	return errors.As(err, &lf)
}

// writeBatchError wraps an error from sending a batch. It is never a file failure (see replayFiles). A 400
// or 413 most likely means the batch is over the audit service's max_batch_size or a body
// limit: the replayer chose the batch size, so the error names it.
func writeBatchError(err error) error {
	var se *statusError
	if errors.As(err, &se) && (se.code == http.StatusBadRequest || se.code == http.StatusRequestEntityTooLarge) {
		return fmt.Errorf(replayerErrPrefix+"write batch (check FileReplayConfig.BatchSize against the audit service's max_batch_size and body limit): %w", err)
	}
	return fmt.Errorf(replayerErrPrefix+"write batch: %w", err)
}

// claimedReplayMarker marks a file name the replayer has claimed (see FileReplayer).
const claimedReplayMarker = ".replay-"

func isClaimedReplayFile(name string) bool {
	return strings.Contains(name, claimedReplayMarker)
}

// replayOrderKey sorts a file by its unclaimed stem, then claimed files (by claim time) before
// the unclaimed one: "\x00" sorts before the "\x01" of an unclaimed file.
func replayOrderKey(name string) string {
	stem := strings.TrimSuffix(name, ".jsonl")
	if i := strings.Index(stem, claimedReplayMarker); i >= 0 {
		return stem[:i] + "\x00" + stem[i+len(claimedReplayMarker):] // claim times have 19 digits until 2286
	}
	return stem + "\x01"
}

// claimedReplayName is the name a file is claimed under: audit-2026-01-01.jsonl becomes
// audit-2026-01-01.replay-<unix nanos>.jsonl, still a .jsonl file the next scan picks up.
func claimedReplayName(name string) string {
	return fmt.Sprintf("%s%s%d.jsonl", strings.TrimSuffix(name, ".jsonl"), claimedReplayMarker, time.Now().UnixNano())
}

// activeFileAge is how long a file must be unmodified before it is replayed (G17): the writer,
// or someone copying a file back into the directory, may still be writing to a younger one.
const activeFileAge = 60 * time.Second

// errActiveFile says a file was modified within activeFileAge, or is dated in the future (the
// clock was ahead): then it waits until the clock catches up.
var errActiveFile = errors.New("file is active")

// checkIdle returns errActiveFile when path was modified less than minAge ago.
func checkIdle(path string, minAge time.Duration) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if time.Since(info.ModTime()) < minAge {
		return fmt.Errorf("%w: modified %s", errActiveFile, info.ModTime().Format(time.RFC3339))
	}
	return nil
}

// claimIdleFile renames path to dest when it is idle (checkIdle).
func claimIdleFile(path, dest string, minAge time.Duration) error {
	if err := checkIdle(path, minAge); err != nil {
		return err
	}
	return os.Rename(path, dest)
}

// takeFile claims a file found by the scan and returns its claimed name (its own name when it
// was claimed before). The file's age is read at the claim, under the writer's lock, not at the
// scan: the writer may have written to it again while the run replayed the files before it. So a
// claimed file is activeFileAge old, and one left by a crash isn't skipped as active on the next
// run (AIN-347 AC-26).
func (fr *FileReplayer) takeFile(name string) (string, error) {
	path := filepath.Join(fr.directory, name)
	if isClaimedReplayFile(name) {
		return name, checkIdle(path, activeFileAge)
	}
	claimed := claimedReplayName(name)
	return claimed, fr.claimFile(path, filepath.Join(fr.directory, claimed))
}

// claimFile claims path as dest, through the FileWriter when one is wired.
func (fr *FileReplayer) claimFile(path, dest string) error {
	if fr.writer != nil {
		return fr.writer.claimFile(path, dest, activeFileAge)
	}
	return claimIdleFile(path, dest, activeFileAge)
}

// moveToFailed moves a file to a .failed subdirectory for poison pill quarantine.
func (fr *FileReplayer) moveToFailed(filePath string) error {
	dest, err := fr.failedPath(filePath, fmt.Sprintf(".%d", time.Now().UnixNano())) // a new name
	if err != nil {
		return err
	}
	return os.Rename(filePath, dest) // a claimed file: the writer never writes to it
}

// failedPath creates the .failed subdirectory and returns the path in it for filePath, with label
// before the extension.
// Note: MkdirAll uses 0700 for new directories. If .failed/ already exists with
// different permissions, MkdirAll succeeds without changing them. This is acceptable
// because the parent directory is also 0700, limiting exposure.
func (fr *FileReplayer) failedPath(filePath, label string) (string, error) {
	failedDir := filepath.Join(fr.directory, ".failed")
	if err := os.MkdirAll(failedDir, 0700); err != nil {
		return "", fmt.Errorf("create .failed directory: %w", err)
	}
	base := filepath.Base(filePath)
	ext := filepath.Ext(base)
	name := strings.TrimSuffix(base, ext)
	return filepath.Join(failedDir, name+label+ext), nil
}

// Shutdown gracefully stops the FileReplayer. A replay in progress stops after the request it is
// sending. Its file stays on disk for the next start, unless that request completed it (AIN-356).
// A new process sends the file from the top; the same FileReplayer, started again, continues at its
// position. Shutdown can be called again: it waits until the replay has ended or ctx is over.
func (fr *FileReplayer) Shutdown(ctx context.Context) error {
	fr.lifecycle.Lock()
	if fr.running.CompareAndSwap(true, false) {
		close(fr.stopCh)
	}
	done := fr.doneCh
	fr.lifecycle.Unlock()
	if done == nil {
		return nil // never started
	}
	select {
	case <-done: // stopped already, whatever ctx says
		return nil
	default:
	}

	select {
	case <-done:
	case <-ctx.Done():
		fr.log.Warn("file replayer: shutdown context expired")
		return ctx.Err()
	}

	fr.log.Info("file replayer: shutdown complete")
	return nil
}
