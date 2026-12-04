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
// by the first two bytes of a connection, reads each event as one line, and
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

// isBeats reports whether a connection's first two bytes open a Beats frame.
func isBeats(head []byte) bool {
	return len(head) == 2 && head[0] == '2' && (head[1] == 'W' || head[1] == 'J' || head[1] == 'C')
}

// maxBeatsFrame bounds one frame's length, so a broken connection cannot make
// the receiver allocate without limit.
const maxBeatsFrame = 64 << 20

// readBeats reads Beats frames from r until the connection ends. It hands each
// event to onEvent and writes an acknowledgement to w after each batch of
// events.
func readBeats(r *bufio.Reader, w io.Writer, onEvent func([]byte)) error {
	for {
		last, events, err := readBeatsFrame(r, onEvent)
		if err != nil {
			if errors.Is(err, io.EOF) {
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
// event the frame held and how many events it held.
func readBeatsFrame(r *bufio.Reader, onEvent func([]byte)) (uint32, int, error) {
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
		return 0, 0, err
	case 'J':
		seq, err := readUint32(r)
		if err != nil {
			return 0, 0, err
		}
		payload, err := readBeatsPayload(r)
		if err != nil {
			return 0, 0, err
		}
		onEvent(payload)
		return seq, 1, nil
	case 'C':
		data, err := readBeatsPayload(r)
		if err != nil {
			return 0, 0, err
		}
		zr, err := zlib.NewReader(bytes.NewReader(data))
		if err != nil {
			return 0, 0, fmt.Errorf("beats: compressed frame: %w", err)
		}
		defer zr.Close()
		inner := bufio.NewReader(zr)
		var last uint32
		total := 0
		for {
			seq, n, err := readBeatsFrame(inner, onEvent)
			if errors.Is(err, io.EOF) {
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
