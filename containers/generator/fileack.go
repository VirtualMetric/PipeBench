package main

// file_ack mode: the http_ack client, appending its lines to files instead of
// posting them over HTTP, for the cases where a director reads those files with
// its file device.
//
// Each line is the http_ack line, "CONN=<id> SEQ=<n> TS=<unix nanos> " with
// padding, and " TRY=<k>" with GENERATOR_MARK_TRIES. Each worker writes to a file
// of its own: GENERATOR_TARGET with the worker's CONN id before its extension, as
// the file mode names its files (/data/input.log becomes /data/input-0.log). A
// worker appends each batch of GENERATOR_HTTP_BATCH lines in one write, each line
// ending with a newline, and moves on to the next batch once the write returned.
// A line is in the file once its write returns: a reader on the same machine
// reads the file through the same kernel, so the generator does not wait for the
// disk. So the lines that a worker counts as acknowledged are SEQ 0 to acked-1 of
// its CONN id, as in http_ack, and the harness judges loss and repeats by them in
// the same way.
//
// A write that failed can have written a part of its batch, which a reader may
// read at once. The worker never cuts the file back, because a file that shrinks
// is a truncated file to a reader. It writes the rest of the batch first when the
// batch comes again, under the next try, so the file only grows and holds each
// line once.
//
// GENERATOR_FILE_ROTATE_EVERY, a duration, rotates each worker's file that often,
// between two batches, as logrotate does:
//
//   - GENERATOR_FILE_ROTATE_MODE "create", the default, renames the file to
//     <file>.<n>, where n counts the file's rotations from 1, and writes on to a
//     new file under the old name.
//   - "copytruncate" copies the file to <file>.<n>, truncates it, and writes on to
//     it from its start.
//
// The generator removes no rotated file, so a reader that reads every one of them
// misses no line. It logs each rotation, and its summary counts them: a run that
// was asked to rotate and rotated nothing fails. A worker writes nothing while it rotates its file, so a
// rotation loses no line. With logrotate's copytruncate, a line that the program
// writes between the copy and the truncate is lost.

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// writeFileAck writes a batch's lines to a worker's file. A test puts a write
// that fails part-way in its place.
var writeFileAck = func(f *os.File, lines []byte) (int, error) { return f.Write(lines) }

// openFileAckPath opens a worker's file to append to. A test puts an open that
// fails in its place.
var openFileAckPath = func(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
}

// fileAckRotations counts the rotations of every file of this run, and
// fileAckRotationAsked says that the run was asked to rotate its files. The
// summary reports both, and the harness fails a run that was asked to rotate and
// rotated nothing, as after a misspelt setting.
var (
	fileAckRotations     atomic.Int64
	fileAckRotationAsked atomic.Bool
	fileAckRotationMode  atomic.Value
)

// fileAckFile is the file of one file_ack worker.
type fileAckFile struct {
	path string
	// f is the file, open to append to, or nil when a rotation could not open
	// the new file: the next write opens it
	f *os.File

	// rest is the part of a batch that a failed write did not write, which the
	// worker writes before anything else (write), and seq the batch's first
	// line number
	rest []byte
	seq  string

	// mode and every say how the file is rotated, and next when it is next
	mode  string
	every time.Duration
	next  time.Time
	// rotations counts the file's rotations
	rotations int
}

// fileAckPath is the file that the worker with CONN id conn writes to, for the
// target path.
func fileAckPath(target string, conn int) string {
	stem, ext := splitFileTarget(target)
	return fmt.Sprintf("%s-%d%s", stem, conn, ext)
}

// fileAckRotation is how file_ack rotates its files: the mode, and how often. An
// every of 0 rotates nothing. A mode without an interval is refused: the files
// would never rotate, and a case that asked for it would pass without one.
func fileAckRotation() (mode string, every time.Duration, err error) {
	asked := strings.TrimSpace(os.Getenv("GENERATOR_FILE_ROTATE_MODE"))
	mode = strings.ToLower(getEnv("GENERATOR_FILE_ROTATE_MODE", "create"))
	if mode != "create" && mode != "copytruncate" {
		return "", 0, fmt.Errorf("GENERATOR_FILE_ROTATE_MODE must be create or copytruncate, got %q", mode)
	}
	value := strings.TrimSpace(os.Getenv("GENERATOR_FILE_ROTATE_EVERY"))
	if value == "" {
		if asked != "" {
			return "", 0, fmt.Errorf("GENERATOR_FILE_ROTATE_MODE is %q, but GENERATOR_FILE_ROTATE_EVERY is not set, so the files would never rotate", asked)
		}
		return mode, 0, nil
	}
	every, err = time.ParseDuration(value)
	if err != nil || every < 0 {
		return "", 0, fmt.Errorf("GENERATOR_FILE_ROTATE_EVERY must be a duration of 0 or more, got %q", value)
	}

	return mode, every, nil
}

// appendToFiles has each slot append its batches to a file of its own, in place
// of posting them. It answers the function that closes the files.
func appendToFiles(cfg config, slots []*ackSlot) (func(), error) {
	mode, every, err := fileAckRotation()
	if err != nil {
		return nil, fmt.Errorf("file_ack: %w", err)
	}
	fileAckRotations.Store(0)
	fileAckRotationAsked.Store(every > 0)
	fileAckRotationMode.Store("")
	if every > 0 {
		fileAckRotationMode.Store(mode)
	}

	files := make([]*fileAckFile, 0, len(slots))
	closeAll := func() {
		for _, file := range files {
			file.close()
		}
	}
	for _, slot := range slots {
		file, err := openFileAck(fileAckPath(cfg.Target, slot.conn), mode, every)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("file_ack: %w", err)
		}
		files = append(files, file)
		slot.post = func(_, _ string, body []byte) (int, error) {
			return file.write(body)
		}
	}

	return closeAll, nil
}

// openFileAck opens path to append to, as a file that rotates by mode every so
// often.
func openFileAck(path, mode string, every time.Duration) (*fileAckFile, error) {
	file := &fileAckFile{path: path, mode: mode, every: every}
	if err := file.open(); err != nil {
		return nil, err
	}
	if every > 0 {
		file.next = time.Now().Add(every)
	}

	return file, nil
}

// open opens the file at its path to append to.
func (w *fileAckFile) open() error {
	f, err := openFileAckPath(w.path)
	if err != nil {
		return fmt.Errorf("open %s: %w", w.path, err)
	}
	w.f = f

	return nil
}

// close writes the rest of a batch that a failed write left, so that the file
// ends with a whole line, and closes the file. Those lines were not counted: the
// run ended before their batch was acknowledged.
func (w *fileAckFile) close() {
	if w.f == nil {
		return
	}
	if len(w.rest) > 0 {
		_, _ = writeFileAck(w.f, w.rest)
		w.rest = nil
	}
	_ = w.f.Close()
	w.f = nil
}

// write appends the lines of body to the file, and answers 200 once the file
// holds them, as a post that was answered 2xx. It answers the error otherwise,
// which the generator does not count, and the generator sends the batch again
// under the next try.
//
// A write that fails part-way is not cut back: a reader may have read the lines
// that it wrote, and a file that shrinks is a truncated file to a reader, which
// reads it again from its start. The worker keeps the part that it did not write,
// and writes it first when the batch comes again, so the file only grows, and
// holds each line of the batch once, under the try mark of its first write. The
// batch that comes again is the same lines under the next try mark, so only its
// first line number is checked. A rotation that is due waits until the batch is
// whole, and a file that a rotation could not open is opened first.
func (w *fileAckFile) write(body []byte) (int, error) {
	if w.f == nil {
		if err := w.open(); err != nil {
			return 0, err
		}
	}

	if len(w.rest) > 0 {
		if seq := ackLineSeq(body); seq != w.seq {
			return 0, fmt.Errorf("write %s: the batch of line %s came while the rest of the batch of line %s waits to be written", w.path, seq, w.seq)
		}
		n, err := writeFileAck(w.f, w.rest)
		w.rest = w.rest[n:]
		if err != nil {
			return 0, fmt.Errorf("write %s: %w", w.path, err)
		}
		w.rest = nil

		return 200, nil
	}

	if w.every > 0 && !time.Now().Before(w.next) {
		if err := w.rotate(); err != nil {
			return 0, err
		}
	}

	lines := body
	if len(lines) == 0 || lines[len(lines)-1] != '\n' {
		lines = append(append(make([]byte, 0, len(body)+1), body...), '\n')
	}
	n, err := writeFileAck(w.f, lines)
	if err != nil {
		if n > 0 {
			w.rest = append([]byte(nil), lines[n:]...)
			w.seq = ackLineSeq(body)
		}
		return 0, fmt.Errorf("write %s: %w", w.path, err)
	}

	return 200, nil
}

// ackLineSeq is the line number of the first line of an ack batch, or "".
func ackLineSeq(body []byte) string {
	m := ackLinePosition.FindSubmatch(body)
	if m == nil {
		return ""
	}

	return string(m[2])
}

// rotate rotates the file by its mode, to <file>.<n>, and says so. A rotation that
// fails leaves the file as it was, and the next write tries the rotation again. A
// create rotation that renamed the file and could not open the new one leaves no
// file open, and the next write opens it.
func (w *fileAckFile) rotate() error {
	rotated := fmt.Sprintf("%s.%d", w.path, w.rotations+1)

	if w.mode == "copytruncate" {
		if err := copyFile(w.path, rotated); err != nil {
			_ = os.Remove(rotated)
			return fmt.Errorf("rotate %s: %w", w.path, err)
		}
		// By its path, as in write. A copy of a file that stays whole would
		// hold its lines twice, so it goes
		if err := os.Truncate(w.path, 0); err != nil {
			_ = os.Remove(rotated)
			return fmt.Errorf("rotate %s: truncate: %w", w.path, err)
		}
		w.rotated(rotated)

		return nil
	}

	// The handle goes whatever Close answers: a closed file is no use to the
	// next write, which opens the file again
	err := w.f.Close()
	w.f = nil
	if err != nil {
		return fmt.Errorf("rotate %s: close: %w", w.path, err)
	}
	if err := os.Rename(w.path, rotated); err != nil {
		// The file stays where it was, open again to append to
		return errors.Join(fmt.Errorf("rotate %s: %w", w.path, err), w.open())
	}
	w.rotated(rotated)

	return w.open()
}

// rotated counts a rotation of the file to path, says so, and sets when the file
// is next rotated. A rotation that failed before it moved the file sets nothing,
// so the next write tries it again. One that moved the file and could not open
// the new one is done: the next write opens the file, and does not rotate the
// empty file again.
func (w *fileAckFile) rotated(path string) {
	w.next = time.Now().Add(w.every)
	w.rotations++
	fileAckRotations.Add(1)
	fmt.Fprintf(os.Stderr, "file_ack: rotated %s to %s (%s)\n", w.path, path, w.mode)
}

// copyFile copies the file at from to a new file at to.
func copyFile(from, to string) error {
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close()

	dst, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		return err
	}

	return dst.Close()
}
