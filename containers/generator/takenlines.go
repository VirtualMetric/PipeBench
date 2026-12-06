package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
)

// takenLines counts what a connection took: the whole lines, and their bytes.
//
// The generator writes its lines through a buffer. It used to count a line as
// sent once the line was in the buffer. When a connection ended with lines
// still in the buffer, for example when the write deadline fired at the end of
// the run, those lines counted as sent although the subject never got them,
// and the subject was charged with losing them. So the generator now counts
// only the lines that the connection took. A line that the connection took only
// part of does not count: the subject cannot have it whole.
//
// Every line that the generator writes ends with one '\n' and holds no other.
type takenLines struct {
	w io.Writer

	// lines is how many whole lines the connection took, and bytes how many
	// bytes they hold
	lines int64
	bytes int64
	// partial is how many bytes the connection took of a line whose end it
	// has not taken yet
	partial int64
}

func (t *takenLines) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if n < 0 || n > len(p) {
		// A writer that breaks the io.Writer contract: count nothing
		return n, err
	}

	taken := p[:n]
	if k := bytes.Count(taken, []byte{'\n'}); k > 0 {
		end := bytes.LastIndexByte(taken, '\n') + 1
		t.lines += int64(k)
		t.bytes += t.partial + int64(end)
		t.partial = int64(n - end)
	} else {
		t.partial += int64(n)
	}
	return n, err
}

// noteUnsent logs, for connection id, the lines that the generator wrote but
// the connection did not take. They do not count as sent.
func noteUnsent(id int, written int64, taken *takenLines) {
	if unsent := written - taken.lines; unsent > 0 {
		fmt.Fprintf(os.Stderr, "generator: connection %d: %d lines were still in the send buffer when the connection ended, so they do not count as sent\n",
			id, unsent)
	}
}
