package main

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

func beatsJSON(seq uint32, payload string) []byte {
	b := []byte{'2', 'J'}
	b = binary.BigEndian.AppendUint32(b, seq)
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
	return append(b, payload...)
}

func beatsWindow(n uint32) []byte {
	return binary.BigEndian.AppendUint32([]byte{'2', 'W'}, n)
}

func beatsCompressed(t *testing.T, frames ...[]byte) []byte {
	t.Helper()
	var z bytes.Buffer
	zw := zlib.NewWriter(&z)
	for _, f := range frames {
		if _, err := zw.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	b := []byte{'2', 'C'}
	b = binary.BigEndian.AppendUint32(b, uint32(z.Len()))
	return append(b, z.Bytes()...)
}

// A batch the way Filebeat sends it: a window, then the events compressed.
// Every event is read, and the batch is acknowledged with its last sequence.
func TestReadBeatsReadsACompressedBatchAndAcknowledgesIt(t *testing.T) {
	var in bytes.Buffer
	in.Write(beatsWindow(3))
	in.Write(beatsCompressed(t,
		beatsJSON(1, `{"message":"EVT-1"}`),
		beatsJSON(2, `{"message":"EVT-2"}`),
		beatsJSON(3, `{"message":"EVT-3"}`),
	))
	in.Write(beatsWindow(1))
	in.Write(beatsJSON(1, `{"message":"EVT-4"}`))

	var events []string
	var acks bytes.Buffer
	if err := readBeats(bufio.NewReader(&in), &acks, func(e []byte) { events = append(events, string(e)) }); err != nil {
		t.Fatalf("readBeats: %v", err)
	}
	if got := strings.Join(events, ","); got != `{"message":"EVT-1"},{"message":"EVT-2"},{"message":"EVT-3"},{"message":"EVT-4"}` {
		t.Fatalf("events = %s", got)
	}
	want := append([]byte{'2', 'A', 0, 0, 0, 3}, '2', 'A', 0, 0, 0, 1)
	if !bytes.Equal(acks.Bytes(), want) {
		t.Fatalf("acknowledgements = %v, want %v", acks.Bytes(), want)
	}
}

// A Beats stream starts with a window frame. Text lines that start with the
// same two bytes, or with those of another frame type, are lines.
func TestIsBeatsTellsFramesFromLines(t *testing.T) {
	for head, want := range map[string]bool{
		string(beatsWindow(3)):    true,
		string(beatsWindow(2048)): true,
		"2Wait for it\n":          false,
		"2W\n2W\n":                false,
		"2Cpu load=1\n":           false,
		"2J" + "\x00\x00\x00\x01": false,
		`{"message":"a"}`:         false,
		"<13>Dec  4":              false,
		"2026-12-04":              false,
		"2W\x00\x00":              false,
	} {
		if got := isBeats([]byte(head)); got != want {
			t.Errorf("isBeats(%q) = %v, want %v", head, got, want)
		}
	}
}

// A connection that ends inside a frame reports it, while one that ends
// between frames does not. The same holds inside a compressed frame.
func TestReadBeatsReportsAFrameCutShort(t *testing.T) {
	event := beatsJSON(1, `{"message":"EVT-1"}`)
	for name, in := range map[string][]byte{
		"after the frame type":             {'2', 'J'},
		"inside the payload":               event[:len(event)-3],
		"inside a window frame":            beatsWindow(1)[:4],
		"inside a compressed frame":        beatsCompressed(t, event)[:9],
		"inside a frame it compresses":     beatsCompressed(t, event[:len(event)-3]),
		"inside a frame after a whole one": append(beatsCompressed(t, event), '2', 'J', 0),
	} {
		err := readBeats(bufio.NewReader(bytes.NewReader(in)), &bytes.Buffer{}, func([]byte) {})
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%s: readBeats = %v, want io.ErrUnexpectedEOF", name, err)
		}
	}
}

// Beats never puts a compressed frame inside another, and allowing it would let
// one connection decompress without limit.
func TestReadBeatsRefusesACompressedFrameInsideAnother(t *testing.T) {
	in := beatsCompressed(t, beatsCompressed(t, beatsJSON(1, `{"message":"EVT-1"}`)))
	err := readBeats(bufio.NewReader(bytes.NewReader(in)), &bytes.Buffer{}, func([]byte) {})
	if err == nil || !strings.Contains(err.Error(), "inside a compressed frame") {
		t.Fatalf("readBeats = %v, want an error about a compressed frame inside another", err)
	}
}

func TestReadBeatsRefusesAnOversizedFrame(t *testing.T) {
	in := []byte{'2', 'J', 0, 0, 0, 1}
	in = binary.BigEndian.AppendUint32(in, maxBeatsFrame+1)
	err := readBeats(bufio.NewReader(bytes.NewReader(in)), &bytes.Buffer{}, func([]byte) {})
	if err == nil || !strings.Contains(err.Error(), "over the limit") {
		t.Fatalf("readBeats = %v, want an error about the limit", err)
	}
}
