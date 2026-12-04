package main

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// The Elastic Beats send events with the Beats protocol (lumberjack version 2)
// when their output is output.logstash. In tcp mode the receiver recognises it
// by the first bytes of a connection, reads each event as one line, and
// acknowledges every batch. Without the acknowledgements a Beat stops sending
// after its first batch.
//
// The frames are:
//
//	'2' 'W' count              the number of events in the next batch
//	'2' 'J' seq length json    one event, as JSON
//	'2' 'C' length data        zlib-compressed frames
//
// and the receiver answers '2' 'A' seq for the last event it has read.

// beatsHeadLen is how many bytes of a connection isBeats needs.
const beatsHeadLen = 6

// maxBeatsWindow is the largest batch a Beats window frame may announce for the
// connection to count as Beats. Beats send batches of a few thousand events.
// A text line that starts with "2W" has a printable byte, at least 0x20, where
// the count's highest byte is, so its "count" is far above this.
const maxBeatsWindow = 1 << 24

// isBeats reports whether a connection's first beatsHeadLen bytes open a Beats
// stream: a Beat starts every batch, the first one included, with a window
// frame. Any other start, a text line that begins with "2J" or "2C" among them,
// is read as lines.
func isBeats(head []byte) bool {
	return len(head) >= beatsHeadLen && head[0] == '2' && head[1] == 'W' &&
		binary.BigEndian.Uint32(head[2:6]) <= maxBeatsWindow
}

// startsBeats reports whether the connection behind r opens a Beats stream,
// without consuming anything. It waits for all beatsHeadLen bytes only when
// the connection starts with "2W": any other start is read as lines at once,
// so a short line on a connection that stays open is not held back.
func startsBeats(r *bufio.Reader) bool {
	if b, err := r.Peek(1); err != nil || b[0] != '2' {
		return false
	}
	if b, err := r.Peek(2); err != nil || b[1] != 'W' {
		return false
	}
	head, err := r.Peek(beatsHeadLen)
	return err == nil && isBeats(head)
}

// maxBeatsFrame bounds one frame's length, so a broken connection cannot make
// the receiver allocate without limit.
const maxBeatsFrame = 64 << 20

// readBeats reads Beats frames from r until the connection ends. It hands each
// event to onEvent and writes an acknowledgement to w after each batch of
// events.
func readBeats(r *bufio.Reader, w io.Writer, onEvent func([]byte)) error {
	for {
		last, events, err := readBeatsFrame(r, onEvent, false)
		if err != nil {
			// io.EOF means the connection ended between frames. A connection
			// that ends inside a frame returns io.ErrUnexpectedEOF instead.
			if err == io.EOF {
				return nil
			}
			return err
		}
		if events > 0 {
			ack := [6]byte{'2', 'A'}
			binary.BigEndian.PutUint32(ack[2:], last)
			if _, err := w.Write(ack[:]); err != nil {
				return fmt.Errorf("beats: acknowledging: %w", err)
			}
		}
	}
}

// readBeatsFrame reads one frame. It returns the sequence number of the last
// event the frame held and how many events it held. It returns io.EOF only
// when r ends before the frame starts; r ending inside the frame is
// io.ErrUnexpectedEOF. compressed says that the frame comes from inside a
// compressed frame, which may not hold another: Beats never sends one, and
// each level would decompress the next without limit.
func readBeatsFrame(r *bufio.Reader, onEvent func([]byte), compressed bool) (uint32, int, error) {
	var head [2]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, 0, err
	}
	if head[0] != '2' {
		return 0, 0, fmt.Errorf("beats: protocol version %q, want '2'", head[0])
	}
	switch head[1] {
	case 'W':
		_, err := readUint32(r)
		return 0, 0, insideFrame(err)
	case 'J':
		seq, err := readUint32(r)
		if err != nil {
			return 0, 0, insideFrame(err)
		}
		payload, err := readBeatsPayload(r)
		if err != nil {
			return 0, 0, insideFrame(err)
		}
		onEvent(payload)
		return seq, 1, nil
	case 'C':
		if compressed {
			return 0, 0, errors.New("beats: a compressed frame inside a compressed frame")
		}
		data, err := readBeatsPayload(r)
		if err != nil {
			return 0, 0, insideFrame(err)
		}
		zr, err := zlib.NewReader(bytes.NewReader(data))
		if err != nil {
			return 0, 0, fmt.Errorf("beats: compressed frame: %w", insideFrame(err))
		}
		defer zr.Close()
		inner := bufio.NewReader(zr)
		var last uint32
		total := 0
		for {
			seq, n, err := readBeatsFrame(inner, onEvent, true)
			// The compressed data may end between frames, and only there.
			if err == io.EOF {
				return last, total, nil
			}
			if err != nil {
				return last, total, err
			}
			if n > 0 {
				last = seq
				total += n
			}
		}
	default:
		return 0, 0, fmt.Errorf("beats: unknown frame type %q", head[1])
	}
}

// insideFrame turns io.EOF into io.ErrUnexpectedEOF, for a read that began
// after a frame's first bytes, so that a frame cut short is reported.
func insideFrame(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func readUint32(r io.Reader) (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b[:]), nil
}

// readBeatsPayload reads a length and that many bytes.
func readBeatsPayload(r io.Reader) ([]byte, error) {
	n, err := readUint32(r)
	if err != nil {
		return nil, err
	}
	if n > maxBeatsFrame {
		return nil, fmt.Errorf("beats: frame of %d bytes is over the limit of %d", n, maxBeatsFrame)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
