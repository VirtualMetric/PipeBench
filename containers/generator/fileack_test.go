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
// files once, and they hold no other line.
func checkFilesHoldAcked(t *testing.T, dir string, acked int64, res *ackResult) []string {
	t.Helper()

	lines, names := filesHeld(t, dir)
	var counted int64
	for conn, n := range res.AckedPerConn {
		counted += n
		for seq := range n {
			key := conn + "/" + strconv.FormatInt(seq, 10)
			if lines[key] != 1 {
				t.Errorf("acknowledged line %s is in the files %d times, want once", key, lines[key])
			}
		}
	}
	if counted != acked || int64(len(lines)) != acked {
		t.Fatalf("the summary counts %d acknowledged lines, the run %d, and the files hold %d", counted, acked, len(lines))
	}

	return names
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
		})
	}
}

// A rotation mode or interval that the generator does not know fails the run
// at its start, rather than writing files that the case did not ask for.
func TestFileAckRefusesAnUnknownRotation(t *testing.T) {
	for _, c := range []struct{ mode, every string }{{"rename", ""}, {"create", "often"}, {"create", "-1s"}} {
		t.Setenv("GENERATOR_FILE_ROTATE_MODE", c.mode)
		t.Setenv("GENERATOR_FILE_ROTATE_EVERY", c.every)
		if _, _, err := fileAckRotation(); err == nil {
			t.Errorf("mode %q every %q: no error", c.mode, c.every)
		}
	}
}

// A write that fails part-way leaves a part of a line in the file. The worker
// cuts the file back to where the batch started before it writes the batch again,
// under the next try, so the file holds every acknowledged line once and no part
// of a line.
func TestFileAckCutsAFailedWriteBack(t *testing.T) {
	dir := t.TempDir()
	calls := 0
	previous := writeFileAck
	writeFileAck = func(f *os.File, lines []byte) (int, error) {
		calls++
		if calls%3 == 0 {
			n, _ := f.Write(lines[:len(lines)/2])
			return n, errors.New("the disk is full")
		}
		return f.Write(lines)
	}
	t.Cleanup(func() { writeFileAck = previous })
	t.Setenv("GENERATOR_RETRY_BACKOFF", "5ms")

	acked, res := runFileAck(t, dir, 400, 1, 64, 300*time.Millisecond)
	if res.Failures == 0 {
		t.Fatal("no write failed, so the test shows nothing")
	}
	checkFilesHoldAcked(t, dir, acked, res)
}
