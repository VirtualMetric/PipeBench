package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"
)

// runFileAck runs file_ack into dir for duration, at rate lines a second for each
// of conns workers, with lines of lineSize bytes.
func runFileAck(t *testing.T, dir string, rate, conns, lineSize int, duration time.Duration) (int64, *ackResult) {
	t.Helper()

	t.Setenv("GENERATOR_MARK_TRIES", "true")
	t.Setenv("GENERATOR_HTTP_BATCH", "4")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")
	cfg := config{
		Mode: "file_ack", Target: filepath.Join(dir, "input.log"),
		Rate: rate, Duration: duration, LineSize: lineSize, Connections: conns,
	}
	acked, _, err := runHTTPAck(cfg, &sendClock{})
	if err != nil {
		t.Fatalf("runHTTPAck: %v", err)
	}
	if lastAckResult == nil {
		t.Fatal("no summary")
	}

	return acked, lastAckResult
}

// filesHeld answers how many times each line, by CONN id and SEQ, is in the files
// of dir, and the files' names. It fails the test on a line that is not an ack
// line, as a part of a line would be.
func filesHeld(t *testing.T, dir string) (map[string]int, []string) {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	lines := map[string]int{}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if len(data) > 0 && data[len(data)-1] != '\n' {
			t.Errorf("file %s does not end with a newline", entry.Name())
		}
		for _, line := range bytes.Split(data, []byte{'\n'}) {
			if len(line) == 0 {
				continue
			}
			m := ackLinePosition.FindSubmatch(line)
			if m == nil {
				t.Fatalf("a line of %s is not an ack line: %q", entry.Name(), line)
			}
			lines[string(m[1])+"/"+string(m[2])]++
		}
	}
	sort.Strings(names)

	return lines, names
}

// checkFilesHoldAcked fails the test unless every acknowledged line is in the
// files once, and they hold no other line, but the lines of a batch that a write
// failed part-way through when the run ended: the worker writes the rest of that
// batch as it closes its file, so the file ends with a whole line.
func checkFilesHoldAcked(t *testing.T, dir string, acked int64, res *ackResult) []string {
	t.Helper()

	lines, names := filesHeld(t, dir)
	var counted, after int64
	for conn, n := range res.AckedPerConn {
		counted += n
		for seq := range n {
			key := conn + "/" + strconv.FormatInt(seq, 10)
			if lines[key] != 1 {
				t.Errorf("acknowledged line %s is in the files %d times, want once", key, lines[key])
			}
		}
		for seq := n; lines[conn+"/"+strconv.FormatInt(seq, 10)] > 0; seq++ {
			if held := lines[conn+"/"+strconv.FormatInt(seq, 10)]; held != 1 {
				t.Errorf("line %s/%d, after the acknowledged ones, is in the files %d times", conn, seq, held)
			}
			after++
		}
	}
	if counted != acked || int64(len(lines)) != acked+after {
		t.Fatalf("the summary counts %d acknowledged lines, the run %d, and the files hold %d", counted, acked, len(lines))
	}
	if after > 0 && res.LinesUnacked == 0 {
		t.Fatalf("the files hold %d lines after the acknowledged ones, and no batch was left unacknowledged", after)
	}

	return names
}

// failSomeWrites makes two writes in every five fail, one right after the other,
// after each wrote half of what it was given and three bytes, which is in the
// middle of a line. So the write of the rest of a batch fails too, now and then.
// It fails the test when a write finds the file smaller than the write before it
// left it, other than empty after a rotation: a cut-back. It answers how many
// writes failed.
func failSomeWrites(t *testing.T) func() int {
	t.Helper()

	calls, failed := 0, 0
	sizes := map[string]int64{}
	previous := writeFileAck
	writeFileAck = func(f *os.File, lines []byte) (int, error) {
		calls++
		if info, err := f.Stat(); err == nil {
			if last, ok := sizes[f.Name()]; ok && info.Size() < last && info.Size() > 0 {
				t.Errorf("%s shrank from %d to %d bytes between two writes", f.Name(), last, info.Size())
			}
		}
		var n int
		var err error
		if (calls%5 == 0 || calls%5 == 1) && len(lines) > 8 {
			failed++
			n, _ = f.Write(lines[:len(lines)/2+3])
			err = errors.New("the disk is full")
		} else {
			n, err = f.Write(lines)
		}
		if info, statErr := f.Stat(); statErr == nil {
			sizes[f.Name()] = info.Size()
		}
		return n, err
	}
	t.Cleanup(func() { writeFileAck = previous })

	return func() int { return failed }
}

// file_ack appends each worker's batches to a file of its own, named as the file
// mode names its files, and counts a line once its write returned. Each CONN id's
// acknowledged lines are then exactly SEQ 0 to acked-1, each in its file once, so
// the harness can judge a subject that reads the files as it judges one that takes
// http_ack posts.
func TestFileAckAppendsEachWorkersLinesToAFileOfItsOwn(t *testing.T) {
	dir := t.TempDir()
	acked, res := runFileAck(t, dir, 400, 2, 64, 300*time.Millisecond)
	if acked == 0 || res.LinesAcked != acked {
		t.Fatalf("acked %d, summary %+v", acked, res)
	}
	if res.LinesUnacked != 0 || res.Failures != 0 {
		t.Fatalf("unacknowledged %d, failures %d", res.LinesUnacked, res.Failures)
	}
	if len(res.Targets) != 1 || res.Targets[0] != "file:"+filepath.Join(dir, "input.log") {
		t.Fatalf("targets = %v, want the files' path", res.Targets)
	}

	names := checkFilesHoldAcked(t, dir, acked, res)
	if got := len(names); got != 2 || names[0] != "input-0.log" || names[1] != "input-1.log" {
		t.Fatalf("files = %v, want input-0.log and input-1.log", names)
	}
}

// A rotation renames a worker's file, or copies and truncates it, between two
// batches. Every acknowledged line is then in exactly one of the files, once,
// and the rotated files are kept.
func TestFileAckRotatesItsFilesWithoutLosingALine(t *testing.T) {
	for _, mode := range []string{"create", "copytruncate"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("GENERATOR_FILE_ROTATE_MODE", mode)
			t.Setenv("GENERATOR_FILE_ROTATE_EVERY", "100ms")

			acked, res := runFileAck(t, dir, 400, 1, 64, 450*time.Millisecond)
			if acked == 0 || res.Failures != 0 {
				t.Fatalf("acked %d, failures %d, last error in %+v", acked, res.Failures, res)
			}

			names := checkFilesHoldAcked(t, dir, acked, res)
			if len(names) < 4 || names[0] != "input-0.log" || names[1] != "input-0.log.1" {
				t.Fatalf("files = %v, want input-0.log and at least three rotated files", names)
			}
			if !res.RotationAsked || res.Rotations != int64(len(names)-1) || res.RotationMode != mode {
				t.Fatalf("the summary says rotation asked %v, %d rotations by %q, and there are %d rotated files by %s", res.RotationAsked, res.Rotations, res.RotationMode, len(names)-1, mode)
			}
		})
	}
}

// A rotation mode or interval that the generator does not know fails the run
// at its start, rather than writing files that the case did not ask for. So does
// a mode without an interval, which would rotate nothing.
func TestFileAckRefusesAnUnknownRotation(t *testing.T) {
	for _, c := range []struct{ mode, every string }{{"rename", "1s"}, {"create", "often"}, {"create", "-1s"}, {"copytruncate", ""}, {"create", ""}} {
		t.Setenv("GENERATOR_FILE_ROTATE_MODE", c.mode)
		t.Setenv("GENERATOR_FILE_ROTATE_EVERY", c.every)
		if _, _, err := fileAckRotation(); err == nil {
			t.Errorf("mode %q every %q: no error", c.mode, c.every)
		}
	}
}

// A write that fails part-way, in the middle of a line, leaves the first part of
// its batch in the file, which a reader may read at once. The worker never cuts
// the file back, because a reader takes a file that shrank for a truncated one
// and reads it again from its start. It writes the rest of the batch when the
// batch comes again, so the file only grows, and holds every acknowledged line
// once and no part of a line. Under rotation too, which the rest of a batch waits
// for, so that no line is split between two files.
func TestFileAckFinishesAFailedWriteInsteadOfCuttingItBack(t *testing.T) {
	for _, mode := range []string{"", "create", "copytruncate"} {
		t.Run("rotation "+mode, func(t *testing.T) {
			dir := t.TempDir()
			failed := failSomeWrites(t)
			t.Setenv("GENERATOR_RETRY_BACKOFF", "5ms")
			if mode != "" {
				t.Setenv("GENERATOR_FILE_ROTATE_MODE", mode)
				t.Setenv("GENERATOR_FILE_ROTATE_EVERY", "30ms")
			}

			acked, res := runFileAck(t, dir, 400, 1, 64, 400*time.Millisecond)
			if failed() == 0 || res.Failures == 0 {
				t.Fatal("no write failed, so the test shows nothing")
			}
			if mode != "" && res.Rotations == 0 {
				t.Fatal("no file rotated, so the test shows nothing")
			}
			checkFilesHoldAcked(t, dir, acked, res)
		})
	}
}

// A worker counts a batch as acknowledged only when the file holds its lines: a
// reader can read them as soon as the write is answered.
func TestFileAckAFileHoldsABatchOnceItsWriteIsAnswered(t *testing.T) {
	dir := t.TempDir()
	slots := []*ackSlot{{conn: 0}}
	closeAll, err := appendToFiles(config{Target: filepath.Join(dir, "input.log")}, slots)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()

	var want []byte
	for i := range 3 {
		body := []byte("CONN=0 SEQ=" + strconv.Itoa(i) + " TS=1 TRY=1 pad")
		code, err := slots[0].post("", "", body)
		if err != nil || code != 200 {
			t.Fatalf("post %d: %d %v", i, code, err)
		}
		want = append(append(want, body...), '\n')
		got, _ := os.ReadFile(filepath.Join(dir, "input-0.log"))
		if !bytes.Equal(got, want) {
			t.Fatalf("after the write of batch %d was answered, the file holds %q, want %q", i, got, want)
		}
	}
}

// A create rotation whose new file can't be opened leaves the worker with no file
// open, and the next write opens it, rather than failing on the closed file for
// the rest of the run. The rotation is done: the next write does not rotate again,
// which would rename the new file over <file>.1 and lose the lines it holds.
func TestFileAckOpensTheFileThatARotationCouldNotOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "in.log")
	w, err := openFileAck(path, "create", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	if code, err := w.write([]byte("CONN=0 SEQ=0 TS=1 TRY=1 x")); err != nil || code != 200 {
		t.Fatalf("the first write: %d %v", code, err)
	}
	w.next = time.Now()

	previous := openFileAckPath
	openFileAckPath = func(string) (*os.File, error) { return nil, errors.New("too many open files") }
	t.Cleanup(func() { openFileAckPath = previous })
	if _, err := w.write([]byte("CONN=0 SEQ=1 TS=1 TRY=1 x")); err == nil {
		t.Fatal("the write whose rotation could not open the new file answered no error")
	}
	openFileAckPath = previous

	if code, err := w.write([]byte("CONN=0 SEQ=1 TS=1 TRY=2 x")); err != nil || code != 200 {
		t.Fatalf("the write after the failed open: %d %v", code, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "CONN=0 SEQ=1 TS=1 TRY=2 x\n" {
		t.Fatalf("the new file holds %q, %v", got, err)
	}
	if got, err := os.ReadFile(path + ".1"); err != nil || string(got) != "CONN=0 SEQ=0 TS=1 TRY=1 x\n" {
		t.Fatalf("the rotated file holds %q, %v, want the line written before the rotation", got, err)
	}
	if _, err := os.Stat(path + ".2"); err == nil || w.rotations != 1 {
		t.Fatalf("the file was rotated %d times, want once", w.rotations)
	}
}

// A create rotation whose Close fails drops the handle all the same, and the next
// write opens the file again, rather than failing on the closed file for the rest
// of the run.
func TestFileAckOpensTheFileAgainAfterARotationWhoseCloseFailed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "in.log")
	w, err := openFileAck(path, "create", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)

	// A file that is closed already answers Close with an error
	_ = w.f.Close()
	w.next = time.Now()
	if _, err := w.write([]byte("CONN=0 SEQ=0 TS=1 TRY=1 x")); err == nil {
		t.Fatal("the write whose rotation could not close the file answered no error")
	}
	if code, err := w.write([]byte("CONN=0 SEQ=0 TS=1 TRY=2 x")); err != nil || code != 200 {
		t.Fatalf("the write after the failed close: %d %v", code, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "CONN=0 SEQ=0 TS=1 TRY=2 x\n" {
		t.Fatalf("the file holds %q, %v", got, err)
	}
}

// A run that ends while the rest of a batch waits to be written writes it as the
// worker closes its file, so that the file ends with a whole line. A reader
// would otherwise wait for the end of that line for good, or read a part of it.
func TestFileAckEndsItsFileWithAWholeLineWhenItCloses(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "in.log")
	w, err := openFileAck(path, "create", 0)
	if err != nil {
		t.Fatal(err)
	}
	previous := writeFileAck
	writeFileAck = func(f *os.File, lines []byte) (int, error) {
		n, _ := f.Write(lines[:5])
		return n, errors.New("the disk is full")
	}
	if _, err := w.write([]byte("CONN=0 SEQ=4 TS=1 TRY=1 x")); err == nil {
		t.Fatal("the failed write answered no error")
	}
	writeFileAck = previous

	w.close()
	got, _ := os.ReadFile(path)
	if string(got) != "CONN=0 SEQ=4 TS=1 TRY=1 x\n" {
		t.Fatalf("the closed file holds %q", got)
	}
}

// The write of the rest of a batch can fail too. The batch is acknowledged only
// once all of it is in the file, and the file then holds it once.
func TestFileAckAcknowledgesABatchOnlyOnceItsRestIsWritten(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "in.log")
	w, err := openFileAck(path, "create", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	body := []byte("CONN=0 SEQ=4 TS=1 TRY=1 xxxxxxxxxxxxxxxxxxxx\nCONN=0 SEQ=5 TS=1 TRY=1 yyyyyyyyyyyyyyyyyyyy")
	calls := 0
	previous := writeFileAck
	writeFileAck = func(f *os.File, lines []byte) (int, error) {
		calls++
		if calls <= 2 {
			n, _ := f.Write(lines[:len(lines)/2])
			return n, errors.New("the disk is full")
		}
		return f.Write(lines)
	}
	t.Cleanup(func() { writeFileAck = previous })

	for i, want := range []bool{false, false, true} {
		code, err := w.write(body)
		if acked := err == nil && code == 200; acked != want {
			t.Fatalf("write %d: acknowledged %v (%d, %v), want %v", i+1, acked, code, err, want)
		}
	}
	if got, _ := os.ReadFile(path); string(got) != string(body)+"\n" {
		t.Fatalf("the file holds %q, want the batch once", got)
	}
}

// The batch that comes again after a failed write is the same batch: a batch of
// other lines while the rest of one waits is refused, rather than taken for it.
func TestFileAckRefusesAnotherBatchWhileTheRestOfOneWaits(t *testing.T) {
	dir := t.TempDir()
	w, err := openFileAck(filepath.Join(dir, "in.log"), "create", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	previous := writeFileAck
	writeFileAck = func(f *os.File, lines []byte) (int, error) {
		n, _ := f.Write(lines[:5])
		return n, errors.New("the disk is full")
	}
	if _, err := w.write([]byte("CONN=0 SEQ=4 TS=1 TRY=1 x")); err == nil {
		t.Fatal("the failed write answered no error")
	}
	writeFileAck = previous

	if _, err := w.write([]byte("CONN=0 SEQ=8 TS=1 TRY=1 x")); err == nil {
		t.Fatal("a batch of other lines was taken while the rest of one waited")
	}
	if code, err := w.write([]byte("CONN=0 SEQ=4 TS=1 TRY=2 x")); err != nil || code != 200 {
		t.Fatalf("the batch again: %d %v", code, err)
	}
	got, _ := os.ReadFile(filepath.Join(dir, "in.log"))
	if string(got) != "CONN=0 SEQ=4 TS=1 TRY=1 x\n" {
		t.Fatalf("the file holds %q", got)
	}
}
