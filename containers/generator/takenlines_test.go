package main

import (
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// limitedWriter takes at most room bytes in all, and then fails each write with
// os.ErrDeadlineExceeded, as a connection whose write deadline fired does.
type limitedWriter struct {
	room int
	got  []byte
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	n := min(len(p), w.room)
	w.room -= n
	w.got = append(w.got, p[:n]...)
	if n < len(p) {
		return n, os.ErrDeadlineExceeded
	}
	return n, nil
}

// takenLines counts only the whole lines that a writer took, and their bytes. A
// line that the writer took only part of counts once the writer takes its end.
func TestTakenLinesCountsOnlyWholeLines(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writes []string
		room   int
		lines  int64
		bytes  int64
	}{
		{"everything taken", []string{"aa\nbbb\n", "c\n"}, 100, 3, 9},
		{"cut inside a line", []string{"aa\nbbb\nccc\n"}, 5, 1, 3},
		{"cut right after a line", []string{"aa\nbbb\nccc\n"}, 7, 2, 7},
		{"a line taken across writes", []string{"aa\nbb", "b\ncc"}, 100, 2, 7},
		{"nothing taken", []string{"aa\n"}, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &limitedWriter{room: tc.room}
			taken := &takenLines{w: w}
			for _, s := range tc.writes {
				if _, err := taken.Write([]byte(s)); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("write: %v", err)
				}
			}
			if taken.lines != tc.lines || taken.bytes != tc.bytes {
				t.Fatalf("counted %d lines of %d bytes, want %d lines of %d bytes (the writer took %q)",
					taken.lines, taken.bytes, tc.lines, tc.bytes, w.got)
			}
			if whole := strings.LastIndexByte(string(w.got), '\n') + 1; int64(whole) != taken.bytes {
				t.Fatalf("counted %d bytes, but the whole lines that the writer took hold %d", taken.bytes, whole)
			}
		})
	}
}

// TestATCPSenderCountsOnlyTheLinesTheConnectionTook has a subject that reads
// nothing until after the generator's write deadline has fired, and then reads
// every line to the end of the stream. When the deadline fires, the generator
// still holds lines in its send buffer that the connection never took. They
// must not count as sent: the generator counted them before, and the subject
// was charged with losing lines that it never got. The lines that the generator
// counts must be exactly the whole lines that the subject read.
func TestATCPSenderCountsOnlyTheLinesTheConnectionTook(t *testing.T) {
	for _, tc := range []struct {
		name        string
		connections int
		reconnect   bool
	}{
		{"one connection", 1, false},
		{"two connections", 2, false},
		{"two connections that reconnect", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			// The write deadline fires 5 seconds after the run's 1 second, and
			// the subject reads nothing until 2 seconds after that
			s := listenPausing(t, ln, 8*time.Second, 0)
			cfg := config{
				Mode:        "tcp",
				Target:      ln.Addr().String(),
				LineSize:    64,
				Format:      "raw",
				Sequenced:   true,
				Connections: tc.connections,
				Reconnect:   tc.reconnect,
				Duration:    time.Second,
				CloseWait:   30 * time.Second,
			}

			sent, _, err := runTCP(cfg, &sendClock{})
			read, _, errs := s.close()
			if err != nil {
				t.Fatalf("runTCP: %v", err)
			}
			if len(errs) > 0 {
				t.Fatalf("the subject's reads ended with %v", errs)
			}
			if sent == 0 {
				t.Fatal("the generator sent no line")
			}
			if sent != read {
				t.Fatalf("the generator counted %d lines as sent, but the subject read %d whole lines", sent, read)
			}
		})
	}
}
