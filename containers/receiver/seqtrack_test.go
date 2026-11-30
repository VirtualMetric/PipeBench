package main

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestParseSeqLine(t *testing.T) {
	cases := []struct {
		line          string
		conn, seq, ts int64
		ok            bool
	}{
		{"CONN=3 SEQ=17 TS=1700000000000000000 abc", 3, 17, 1700000000000000000, true},
		{"<14>Oct 23 host: CONN=0 SEQ=5 xyz", 0, 5, 0, true},
		{"CONN=1 SEQ= 5", 0, 0, 0, false},
		{"no sequence here", 0, 0, 0, false},
	}
	for _, c := range cases {
		conn, seq, ts, ok := parseSeqLine([]byte(c.line))
		if ok != c.ok || conn != c.conn || seq != c.seq || ts != c.ts {
			t.Errorf("parseSeqLine(%q) = %d %d %d %v, want %d %d %d %v", c.line, conn, seq, ts, ok, c.conn, c.seq, c.ts, c.ok)
		}
	}
}

// TestSeqTrackerCheck covers the loss verdict: acknowledged lines that never
// arrived are missing, a line seen twice is a duplicate, and lines past the
// acknowledged count are extra, not loss.
func TestSeqTrackerCheck(t *testing.T) {
	tr := newSeqTracker(1)
	now := time.Now().UnixNano()
	sent := now - int64(50*time.Millisecond)
	for seq := 0; seq < 100; seq++ {
		if seq >= 40 && seq <= 44 {
			continue // lost
		}
		tr.record([]byte(fmt.Sprintf("CONN=0 SEQ=%d TS=%d pad", seq, sent)), now)
	}
	tr.record([]byte(fmt.Sprintf("CONN=0 SEQ=7 TS=%d pad", sent)), now)   // duplicate
	tr.record([]byte(fmt.Sprintf("CONN=0 SEQ=100 TS=%d pad", sent)), now) // past the acked count
	tr.record([]byte("garbage"), now)

	got := tr.check(map[int64]int64{0: 100, 1: 10}, 20)
	if got.Acked != 110 || got.ReceivedAcked != 95 || got.Missing != 15 {
		t.Fatalf("check: acked %d received %d missing %d, want 110 95 15", got.Acked, got.ReceivedAcked, got.Missing)
	}
	if got.Duplicates != 1 || got.Extra != 1 || got.Unparsed != 1 {
		t.Fatalf("check: dups %d extra %d unparsed %d, want 1 1 1", got.Duplicates, got.Extra, got.Unparsed)
	}
	c0 := got.Conns["0"]
	if len(c0.MissingRanges) != 1 || c0.MissingRanges[0] != [2]int64{40, 44} {
		t.Fatalf("conn 0 missing ranges: %v", c0.MissingRanges)
	}
	if c1 := got.Conns["1"]; c1.Missing != 10 || len(c1.MissingRanges) != 1 || c1.MissingRanges[0] != [2]int64{0, 9} {
		t.Fatalf("conn 1 (nothing arrived): %+v", c1)
	}
}

// TestSeqTrackerLatencyWindow checks that latency counts first arrivals only
// and can be limited to the lines sent in a window.
func TestSeqTrackerLatencyWindow(t *testing.T) {
	tr := newSeqTracker(1)
	base := time.Now().UnixNano()
	for i := range 10 {
		sent := base + int64(i)*int64(time.Second)
		lat := int64(10 * time.Millisecond)
		if i == 5 {
			lat = int64(4 * time.Second)
		}
		line := []byte(fmt.Sprintf("CONN=0 SEQ=%d TS=%d x", i, sent))
		tr.record(line, sent+lat)
		tr.record(line, sent+lat+int64(time.Minute)) // a late duplicate must not count
	}
	all := tr.latency(0, 0)
	if all.Count != 10 || all.MaxMs != 4000 {
		t.Fatalf("whole run: count %d max %.1f, want 10 and 4000", all.Count, all.MaxMs)
	}
	win := tr.latency(base+int64(6*time.Second), 0)
	if win.Count != 4 || win.MaxMs != 10 {
		t.Fatalf("window: count %d max %.1f, want 4 and 10", win.Count, win.MaxMs)
	}
	tl := tr.timeline()
	var unique, every int32
	for i := range tl.Unique {
		unique += tl.Unique[i]
		every += tl.All[i]
	}
	if unique != 10 || every != 20 {
		t.Fatalf("timeline: unique %d all %d, want 10 and 20", unique, every)
	}
}

// TestSeqTrackerDuplicates checks that a line that arrives again is listed
// with its send time, its first arrival and the arrival of the copy.
func TestSeqTrackerDuplicates(t *testing.T) {
	tr := newSeqTracker(1)
	sent := time.Unix(1000, 0).UnixNano()
	first := sent + int64(200*time.Millisecond)
	again := sent + int64(2*time.Minute)
	for seq := 0; seq < 10; seq++ {
		tr.record([]byte(fmt.Sprintf("CONN=2 SEQ=%d TS=%d pad", seq, sent)), first)
	}
	tr.record([]byte(fmt.Sprintf("CONN=2 SEQ=7 TS=%d pad", sent)), again)

	d := tr.duplicates()
	if d.Count != 1 || len(d.Samples) != 1 || d.Truncated {
		t.Fatalf("duplicates = %+v, want one sample", d)
	}
	s := d.Samples[0]
	if s.Conn != 2 || s.Seq != 7 || s.SentNs != sent || s.FirstNs != first || s.AtNs != again {
		t.Fatalf("sample = %+v, want conn 2 seq 7 sent %d first %d at %d", s, sent, first, again)
	}
}

// TestHTTPInputsTrackSequences checks that lines that reach the receiver over
// HTTP count as arrived, as lines over TCP do: through the HTTP receive mode
// (plain and ES /_bulk bodies) and through the always-on HTTP data endpoint.
func TestHTTPInputsTrackSequences(t *testing.T) {
	saved := seqTrack
	t.Cleanup(func() { seqTrack = saved })

	post := func(h http.Handler, path, body string) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s answered %d", path, rec.Code)
		}
	}
	ts := time.Now().UnixNano()
	line := func(conn, seq int) string { return fmt.Sprintf("CONN=%d SEQ=%d TS=%d pad", conn, seq, ts) }

	for name, h := range map[string]func() http.Handler{
		"receive mode":  func() http.Handler { return newHTTPReceiveHandler(config{}, &counters{}, newValidator()) },
		"data endpoint": func() http.Handler { return newHTTPDataHandler(config{}, &counters{}, newValidator()) },
	} {
		t.Run(name, func(t *testing.T) {
			seqTrack = newSeqTracker(1)
			handler := h()
			post(handler, "/", line(0, 0)+"\n"+line(0, 1)+"\n")
			post(handler, "/logs/_bulk", `{"create":{}}`+"\n"+line(0, 2)+"\n"+`{"create":{}}`+"\n"+line(0, 3)+"\n")
			c := seqTrack.check(map[int64]int64{0: 4}, 5)
			if c.Missing != 0 || c.Unique != 4 {
				t.Fatalf("after 4 tracked lines over HTTP: %+v", c)
			}
		})
	}
}

func TestParseAckedParam(t *testing.T) {
	got, err := parseAckedParam("0:12, 3:0,")
	if err != nil || len(got) != 2 || got[0] != 12 || got[3] != 0 {
		t.Fatalf("parseAckedParam: %v %v", got, err)
	}
	if _, err := parseAckedParam("x"); err == nil {
		t.Fatalf("parseAckedParam accepted an entry without a colon")
	}
}

// TestSeqTrackerSkipsACutLine: a record that arrives without its head is a
// distinct line to the hash check, so a loss counted as sent minus distinct
// lines comes out at 0. The tracker finds no sequence number in it: one
// record is missing and one line is unparsed.
func TestSeqTrackerSkipsACutLine(t *testing.T) {
	lines := []string{
		"CONN=0 SEQ=0 aaaaaaaaaaaaaaaaaaaaaaaa",
		"CONN=0 SEQ=1 bbbbbbbbbbbbbbbbbbbbbbbb",
		"cccccccccccc", // the tail of SEQ=2, whose head never arrived
	}
	val := newValidator()
	tr := newSeqTracker(1)
	now := time.Now().UnixNano()
	for _, l := range lines {
		val.recordLine([]byte(l), config{ValidateDedup: true})
		tr.record([]byte(l), now)
	}
	if unique, _ := val.dedupStats(); unique != 3 {
		t.Fatalf("hash check: %d distinct lines, want 3: the cut line counts as a record there", unique)
	}
	got := tr.check(map[int64]int64{0: 3}, 5)
	if got.Unique != 2 || got.Missing != 1 || got.Unparsed != 1 {
		t.Errorf("tracker: unique %d missing %d unparsed %d, want 2 1 1", got.Unique, got.Missing, got.Unparsed)
	}
}

// TestACutPieceIsNotTheRecord: a connection that ends inside a line leaves a piece of
// it. The piece carries the record's number here, and still the record has not arrived:
// it counts as missing until it arrives whole, and it is on no count that a case with
// no sequence numbers reads either: the lines received and the distinct lines. A line
// that has its newline and no number is not a piece, and stays on the count of garbled
// lines.
func TestACutPieceIsNotTheRecord(t *testing.T) {
	old := seqTrack
	seqTrack = newSeqTracker(1)
	cutLines.Store(0)
	t.Cleanup(func() {
		seqTrack = old
		cutLines.Store(0)
	})

	cnt := &counters{}
	val := newValidator()
	receive := func(data string) {
		t.Helper()
		sender, conn := net.Pipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			handleConn(conn, cnt.newShard(), val, config{ValidateDedup: true})
		}()
		if _, err := sender.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		sender.Close()
		<-done
	}
	state := func() seqCheck { return seqTrack.check(map[int64]int64{7: 2}, 5) }

	receive("CONN=7 SEQ=0 TS=1 aaaa\nCONN=7 SEQ=1 TS=2 bb")
	if got := state(); got.Unique != 1 || got.Missing != 1 || got.Cut != 1 || got.Unparsed != 0 {
		t.Fatalf("after the piece: unique %d missing %d cut %d unparsed %d, want 1 1 1 0: the record's only trace is a piece", got.Unique, got.Missing, got.Cut, got.Unparsed)
	}
	lines, _, _, _ := cnt.totals()
	unique, _ := val.dedupStats()
	if lines != 1 || unique != 1 || cutLines.Load() != 1 {
		t.Fatalf("after the piece: %d lines, %d distinct lines, %d cut lines, want 1 1 1: counted as a line, the piece would hide the lost record", lines, unique, cutLines.Load())
	}

	receive("CONN=7 SEQ=1 TS=2 bbbb\n")
	if got := state(); got.Unique != 2 || got.Missing != 0 || got.Duplicates != 0 || got.Cut != 1 {
		t.Fatalf("after the whole record: unique %d missing %d duplicates %d cut %d, want 2 0 0 1", got.Unique, got.Missing, got.Duplicates, got.Cut)
	}
	lines, _, _, _ = cnt.totals()
	unique, _ = val.dedupStats()
	if lines != 2 || unique != 2 {
		t.Fatalf("after the whole record: %d lines, %d distinct lines, want 2 2", lines, unique)
	}

	receive("CONN=")
	if got := state(); got.Cut != 2 || got.Unparsed != 0 {
		t.Fatalf("after a piece with no number: cut %d unparsed %d, want 2 0", got.Cut, got.Unparsed)
	}

	receive("no number, with its newline\n")
	if got := state(); got.Cut != 2 || got.Unparsed != 1 {
		t.Fatalf("after a garbled line: cut %d unparsed %d, want 2 1", got.Cut, got.Unparsed)
	}
}

// A blank line is not a record, so it never reaches the sequence check, where it
// would count as a line without a sequence number, which a case that allows none
// fails on. The TCP receiver and both HTTP endpoints still count it as a line, with
// its bytes, as before, so the throughput that a benchmark measures is unchanged.
func TestABlankLineIsNotARecord(t *testing.T) {
	old := seqTrack
	t.Cleanup(func() { seqTrack = old })
	const body = "CONN=7 SEQ=0 TS=1 aaaa\n\n  \r\nCONN=7 SEQ=1 TS=2 bbbb\n\n"
	check := func(t *testing.T, cnt *counters, wantLines, wantBytes int64) {
		t.Helper()
		got := seqTrack.check(map[int64]int64{7: 2}, 5)
		if got.Unique != 2 || got.Missing != 0 || got.Unparsed != 0 || got.Cut != 0 {
			t.Errorf("unique %d missing %d unparsed %d cut %d, want 2 0 0 0", got.Unique, got.Missing, got.Unparsed, got.Cut)
		}
		if lines, bytes, _, _ := cnt.totals(); lines != wantLines || bytes != wantBytes {
			t.Errorf("%d lines and %d bytes counted, want %d and %d", lines, bytes, wantLines, wantBytes)
		}
	}

	t.Run("tcp", func(t *testing.T) {
		seqTrack = newSeqTracker(1)
		cnt := &counters{}
		sender, conn := net.Pipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			handleConn(conn, cnt.newShard(), newValidator(), config{})
		}()
		if _, err := sender.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
		sender.Close()
		<-done
		// Five lines: the scanner drops the carriage return, and the last newline
		// ends an empty line
		check(t, cnt, 5, 51)
	})
	for name, h := range map[string]func(*counters) http.Handler{
		"http receive mode":  func(cnt *counters) http.Handler { return newHTTPReceiveHandler(config{}, cnt, newValidator()) },
		"http data endpoint": func(cnt *counters) http.Handler { return newHTTPDataHandler(config{}, cnt, newValidator()) },
	} {
		t.Run(name, func(t *testing.T) {
			seqTrack = newSeqTracker(1)
			cnt := &counters{}
			rec := httptest.NewRecorder()
			h(cnt).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
			if rec.Code != http.StatusOK {
				t.Fatalf("the post was answered %d", rec.Code)
			}
			// Four lines: the handlers trim the newlines at the end of the body
			check(t, cnt, 4, 51)
		})
	}
}

// TestSeqCountsKeepTheHashCountsForLinesWithoutASequence: the tracker is on
// for every scenario case. Rows from a database carry no sequence number, so
// the tracker counts no line, and its zeros must not replace the hash-based
// counts, which see a row that arrived twice.
func TestSeqCountsKeepTheHashCountsForLinesWithoutASequence(t *testing.T) {
	val := newValidator()
	tr := newSeqTracker(1)
	now := time.Now().UnixNano()
	for _, l := range []string{"evt-1 collected", "evt-2 collected", "evt-1 collected"} {
		val.recordLine([]byte(l), config{ValidateDedup: true})
		tr.record([]byte(l), now)
	}
	seqUnique, _ := tr.counts()
	if seqCountsWin(seqUnique, true) {
		t.Fatalf("the tracker's counts (%d distinct) replaced the hash-based ones for lines without a sequence", seqUnique)
	}
	if _, dups := val.dedupStats(); dups != 1 {
		t.Fatalf("hash check: %d duplicates, want 1", dups)
	}
	// Sequenced lines: the tracker's counts win.
	tr.record([]byte("CONN=0 SEQ=0 aaaa"), now)
	if seqUnique, _ := tr.counts(); !seqCountsWin(seqUnique, true) {
		t.Fatalf("the tracker's counts lost to the hash-based ones after it counted a sequenced line")
	}
	// Without the hash-based check there is nothing else to report.
	if !seqCountsWin(0, false) {
		t.Fatalf("the tracker's counts must be reported when no hash-based check runs")
	}
}

// The latency summary gives the quantiles in microseconds too, with p90 and p99.9.
func TestSeqTrackerLatencyInMicroseconds(t *testing.T) {
	tr := newSeqTracker(1)
	base := time.Now().UnixNano()
	for i := range 1000 {
		sent := base + int64(i)*int64(time.Millisecond)
		line := []byte(fmt.Sprintf("CONN=0 SEQ=%d TS=%d x", i, sent))
		tr.record(line, sent+int64(i+1)*int64(time.Microsecond))
	}
	got := tr.latency(0, 0)
	if got.Count != 1000 || got.P50Us != 501 || got.P90Us != 901 || got.P99Us != 991 || got.P999Us != 1000 || got.MaxUs != 1000 {
		t.Fatalf("the summary is %+v, want p50 501, p90 901, p99 991, p99.9 1000 and max 1000 µs", got)
	}
	if got.P99Ms != 0.991 {
		t.Fatalf("p99 is %v ms, want 0.991", got.P99Ms)
	}
}

// A tracker that samples keeps the latency of one line in N, the lines whose
// SEQ is a multiple of N, and still counts every line as arrived, so that the
// loss check stays exact (RECEIVER_LATENCY_SAMPLE_EVERY).
func TestSeqTrackerKeepsOneLatencySampleInN(t *testing.T) {
	tr := newSeqTracker(10)
	now := time.Now().UnixNano()
	sent := now - int64(20*time.Millisecond)
	for seq := 0; seq < 100; seq++ {
		tr.record([]byte(fmt.Sprintf("CONN=0 SEQ=%d TS=%d pad", seq, sent)), now)
	}

	if unique, dups := tr.counts(); unique != 100 || dups != 0 {
		t.Fatalf("counts = %d unique, %d duplicates, want 100 and 0", unique, dups)
	}
	if got := tr.check(map[int64]int64{0: 100}, 20); got.Missing != 0 || got.ReceivedAcked != 100 {
		t.Fatalf("check: received %d, missing %d, want 100 and 0", got.ReceivedAcked, got.Missing)
	}
	ls := tr.latency(0, 0)
	if ls.Count != 10 || ls.SampleEvery != 10 {
		t.Fatalf("latency: %d samples, sample_every %d, want 10 and 10", ls.Count, ls.SampleEvery)
	}
	if ls.P50Ms != 20 {
		t.Fatalf("latency p50 = %v ms, want 20", ls.P50Ms)
	}

	// Without sampling, every line has a sample and the answer names none
	every := newSeqTracker(1)
	for seq := 0; seq < 100; seq++ {
		every.record([]byte(fmt.Sprintf("CONN=0 SEQ=%d TS=%d pad", seq, sent)), now)
	}
	if ls := every.latency(0, 0); ls.Count != 100 || ls.SampleEvery != 0 {
		t.Fatalf("latency without sampling: %d samples, sample_every %d, want 100 and 0", ls.Count, ls.SampleEvery)
	}
}

// TestADuplicateIsARepeatOrAResendByItsTry checks how the tracker splits the
// lines that arrived again: a copy of a try that arrived is the subject's
// repeat, and a try that had not arrived is the client's resend.
func TestADuplicateIsARepeatOrAResendByItsTry(t *testing.T) {
	tr := newSeqTracker(1)
	at := int64(1_000)
	feed := func(line string) {
		at++
		tr.record([]byte(line), at)
	}
	feed("CONN=0 SEQ=0 TS=5 TRY=1 a") // first arrival
	feed("CONN=0 SEQ=0 TS=5 TRY=2 a") // the client sent it again: a resend
	feed("CONN=0 SEQ=0 TS=5 TRY=1 a") // the subject delivered try 1 again: a repeat
	feed("CONN=0 SEQ=0 TS=5 TRY=2 a") // and try 2 again: a repeat
	feed("CONN=0 SEQ=1 TS=6 TRY=3 b") // first arrival, of the third try
	feed("CONN=0 SEQ=1 TS=6 TRY=1 b") // the first try arrives late: a resend
	feed("CONN=0 SEQ=1 TS=6 TRY=3 b") // a repeat of try 3
	feed("CONN=1 SEQ=0 TS=7 c")       // a line without a mark
	feed("CONN=1 SEQ=0 TS=7 c")       // a duplicate that is neither

	got := tr.check(map[int64]int64{0: 2, 1: 1}, 5)
	if got.Duplicates != 6 || got.Repeats != 3 || got.Resends != 2 || !got.TriesMarked || got.Missing != 0 {
		t.Fatalf("duplicates %d, repeats %d, resends %d, marked %v, missing %d; want 6, 3, 2, true, 0",
			got.Duplicates, got.Repeats, got.Resends, got.TriesMarked, got.Missing)
	}
	kinds := map[string]int{}
	for _, d := range tr.duplicates().Samples {
		kinds[d.Kind]++
	}
	// The line whose first copy was its third try: try 1 came late, from the
	// client, and try 3 came again, from the subject
	var seq1 []string
	for _, d := range tr.duplicates().Samples {
		if d.Conn == 0 && d.Seq == 1 {
			seq1 = append(seq1, d.Kind)
		}
	}
	if strings.Join(seq1, ",") != "resend,repeat" {
		t.Errorf("SEQ 1 arrived again as %v, want a resend and then a repeat", seq1)
	}
	if kinds["repeat"] != 3 || kinds["resend"] != 2 || kinds[""] != 1 {
		t.Errorf("the duplicates list says %v", kinds)
	}
}

// TestLinesWithoutMarksSayNothingOfTries checks that an old generator's lines
// leave the split empty.
func TestLinesWithoutMarksSayNothingOfTries(t *testing.T) {
	tr := newSeqTracker(1)
	tr.record([]byte("CONN=0 SEQ=0 TS=5 x"), 10)
	tr.record([]byte("CONN=0 SEQ=0 TS=5 x"), 11)
	if got := tr.check(map[int64]int64{0: 1}, 5); got.Duplicates != 1 || got.Repeats != 0 || got.Resends != 0 || got.TriesMarked {
		t.Errorf("%+v", got)
	}
}

// TestADuplicateSaysWhichPostsBroughtItsCopies checks RECEIVER_TRACK_POSTS:
// /duplicates names, for each line that came again, the post that first
// brought it and the post of the copy, with each post's sender, so a case with
// several subject nodes can tell which node sent each copy (VM-8884). Lines
// that came once name no post, and a tracker without the setting names none.
func TestADuplicateSaysWhichPostsBroughtItsCopies(t *testing.T) {
	saved := seqTrack
	t.Cleanup(func() { seqTrack = saved })
	line := func(seq int) string { return fmt.Sprintf("CONN=0 SEQ=%d TS=%d TRY=1 pad", seq, 100+seq) }
	post := func(h http.Handler, from, path, body string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.RemoteAddr = from
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s answered %d", path, rec.Code)
		}
	}

	savedPosts := trackPosts
	t.Cleanup(func() { trackPosts = savedPosts })
	seqTrack = newSeqTracker(1)
	seqTrack.trackPostsToo()
	trackPosts = true
	h := newHTTPReceiveHandler(config{}, &counters{}, newValidator())
	post(h, "192.0.2.2:4100", "/", line(0)+"\n"+line(1)+"\n"+line(2)+"\n")              // post 1, node 2
	post(h, "192.0.2.1:4200", "/", line(3)+"\n")                                        // post 2, node 1
	post(h, "192.0.2.1:4200", "/", line(1)+"\n"+line(2)+"\n"+line(3)+"\n"+line(4)+"\n") // post 3, node 1
	post(h, "192.0.2.3:4300", "/logs/_bulk", `{"create":{}}`+"\n"+line(2)+"\n")         // post 4, node 3

	d := seqTrack.duplicates()
	want := []origin{
		{FirstPost: 1, Post: 3, Kind: "repeat", Lines: 2},
		{FirstPost: 2, Post: 3, Kind: "repeat", Lines: 1},
		{FirstPost: 1, Post: 4, Kind: "repeat", Lines: 1},
	}
	if fmt.Sprint(d.Origins) != fmt.Sprint(want) {
		t.Fatalf("origins %+v, want %+v", d.Origins, want)
	}
	from := map[int64]string{}
	for _, p := range d.Posts {
		from[p.ID] = p.From
		if p.ID == 3 && (p.Lines != 4 || p.Again != 3 || p.MinSentNs != 101 || p.MaxSentNs != 104) {
			t.Errorf("post 3 is %+v, want 4 lines, 3 again, sent 101 to 104", p)
		}
	}
	if fmt.Sprint(from) != "map[1:192.0.2.2 2:192.0.2.1 3:192.0.2.1 4:192.0.2.3]" {
		t.Errorf("the posts came from %v", from)
	}
	for _, s := range d.Samples {
		if s.Post == 0 || s.FirstPost == 0 {
			t.Errorf("a sample names no post: %+v", s)
		}
	}

	seqTrack = newSeqTracker(1)
	trackPosts = false
	h = newHTTPReceiveHandler(config{}, &counters{}, newValidator())
	post(h, "192.0.2.2:4100", "/", line(0)+"\n")
	post(h, "192.0.2.1:4200", "/", line(0)+"\n")
	if d := seqTrack.duplicates(); d.Count != 1 || len(d.Origins) != 0 || len(d.Posts) != 0 {
		t.Errorf("without RECEIVER_TRACK_POSTS, /duplicates says %+v", d)
	}
}

// TestPostsPastTheLimitBringLinesWithNoPost checks that the receiver numbers at
// most maxPosts posts. A later post brings its lines with no post: a copy in one
// counts as a duplicate and names no pair, and /duplicates counts the post as
// untracked, so a reader can tell that the pairs do not cover every duplicate.
func TestPostsPastTheLimitBringLinesWithNoPost(t *testing.T) {
	tr := newSeqTracker(1)
	tr.trackPostsToo()
	line := []byte("CONN=0 SEQ=0 TS=100 TRY=1")
	tr.recordIn(line, 2, tr.openPost("192.0.2.1", 1))
	for i := 1; i < maxPosts; i++ {
		tr.openPost("192.0.2.1", 3)
	}
	late := tr.openPost("192.0.2.2", 4)
	tr.recordIn(line, 5, late)
	d := tr.duplicates()
	if late != 0 || d.Count != 1 || len(d.Origins) != 0 || d.PostsUntracked != 1 || !d.TracksPosts {
		t.Fatalf("a post past the limit is %d; count %d, origins %+v, untracked %d, tracks posts %v",
			late, d.Count, d.Origins, d.PostsUntracked, d.TracksPosts)
	}
}

// TestDuplicatesWithoutTheSettingSayWhatTheySaidBefore checks that, without
// RECEIVER_TRACK_POSTS, /duplicates names no post and no pair, as before posts
// were tracked.
func TestDuplicatesWithoutTheSettingSayWhatTheySaidBefore(t *testing.T) {
	tr := newSeqTracker(1)
	for range 2 {
		tr.recordIn([]byte("CONN=0 SEQ=0 TS=100 TRY=1"), 5, tr.openPost("192.0.2.1", 1))
	}
	b, err := json.Marshal(tr.duplicates())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"post", "first_post", "origins", "posts", "posts_untracked", "tracks_posts"} {
		if strings.Contains(string(b), `"`+key+`"`) {
			t.Errorf("/duplicates names %q without the setting: %s", key, b)
		}
	}
}

// Each missing range carries when the generator sent the last line before it and the first line
// after it that arrived, so that a reader can tell which disruption lost the lines: they were sent
// between the two. Where every line is sampled, those are the lines right beside the range. Where
// only some are, they are the nearest sampled ones, and a range with no sampled line on one side
// has 0 there. The lines arrive in a shuffled order, as lines from several nodes do, so the nearest
// line on each side must be found by its SEQ, not by when it arrived.
func TestEachMissingRangeCarriesTheSendTimesAroundIt(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	sentOf := func(seq int) int64 { return base + int64(seq)*int64(time.Millisecond) }
	rng := rand.New(rand.NewPCG(1, 2))
	feed := func(tr *seqTracker, lost func(seq int) bool) {
		for _, seq := range rng.Perm(100) {
			if !lost(seq) {
				tr.record([]byte(fmt.Sprintf("CONN=0 SEQ=%d TS=%d pad", seq, sentOf(seq))), time.Now().UnixNano())
			}
		}
	}
	twoGaps := func(seq int) bool { return (seq >= 40 && seq <= 44) || (seq >= 70 && seq <= 71) }

	tr := newSeqTracker(1)
	feed(tr, twoGaps)
	c0 := tr.check(map[int64]int64{0: 100}, 20).Conns["0"]
	want := [][2]int64{{sentOf(39), sentOf(45)}, {sentOf(69), sentOf(72)}}
	if fmt.Sprint(c0.MissingSentNs) != fmt.Sprint(want) {
		t.Fatalf("send times around %v: %v, want %v", c0.MissingRanges, c0.MissingSentNs, want)
	}

	// every 10th line sampled: the nearest sampled lines, 30 and 50, then 60 and 80
	tr = newSeqTracker(10)
	feed(tr, twoGaps)
	c0 = tr.check(map[int64]int64{0: 100}, 20).Conns["0"]
	want = [][2]int64{{sentOf(30), sentOf(50)}, {sentOf(60), sentOf(80)}}
	if fmt.Sprint(c0.MissingSentNs) != fmt.Sprint(want) {
		t.Fatalf("send times with every 10th line sampled: %v, want %v", c0.MissingSentNs, want)
	}

	// the first lines are lost: nothing arrived before the range
	tr = newSeqTracker(1)
	feed(tr, func(seq int) bool { return seq <= 2 || (seq >= 50 && seq <= 52) })
	c0 = tr.check(map[int64]int64{0: 100}, 20).Conns["0"]
	want = [][2]int64{{0, sentOf(3)}, {sentOf(49), sentOf(53)}}
	if fmt.Sprint(c0.MissingSentNs) != fmt.Sprint(want) {
		t.Fatalf("send times of a range at the start: %v, want 0 and the line after it, then %v", c0.MissingSentNs, want[1])
	}

	// the lines up to the end are lost: nothing arrived after the range
	tr = newSeqTracker(1)
	feed(tr, func(seq int) bool { return seq >= 90 })
	c0 = tr.check(map[int64]int64{0: 100}, 20).Conns["0"]
	if fmt.Sprint(c0.MissingSentNs) != fmt.Sprint([][2]int64{{sentOf(89), 0}}) {
		t.Fatalf("send times of a range at the end: %v, want the line before it and 0", c0.MissingSentNs)
	}
}
