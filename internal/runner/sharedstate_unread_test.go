package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// An outage stream whose receiver can't be read 15 seconds into the outage, or
// at its end, fails the case, and the reason names the stream and the
// receiver. Before, a count that could not be read was taken as 0: a stream
// unread at the baseline then grew by every record it had ever got, and passed.
func TestAnOutageStreamWhoseCountCantBeReadFailsTheCase(t *testing.T) {
	gone := errors.New("receiver syslog: receiver metrics not available after 5s")
	ended := time.Now()
	for _, c := range []struct {
		name         string
		base         *outageBaseline
		during       map[string]int64
		duringUnread map[string]error
		want         string
	}{
		{"unread at the baseline", &outageBaseline{at: ended.Add(-30 * time.Second), counts: map[string]int64{}, unread: map[string]error{"syslog": gone}},
			map[string]int64{"syslog": 5000}, nil, "stream syslog: its count could not be read 15s into the outage"},
		{"unread at the end", &outageBaseline{at: ended.Add(-30 * time.Second), counts: map[string]int64{"syslog": 4000}},
			map[string]int64{}, map[string]error{"syslog": gone}, "stream syslog: its count could not be read at the end of the outage"},
		{"read at both ends", &outageBaseline{at: ended.Add(-30 * time.Second), counts: map[string]int64{"syslog": 4000}},
			map[string]int64{"syslog": 5000}, nil, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			run := &ssRun{tc: &config.TestCase{}, measures: map[string]any{}, ss: &config.SharedStateConfig{
				OutageStreams: []string{"syslog"}, Streams: []config.SharedStateStream{{Receiver: "syslog", Generator: "syslog"}}}}
			run.judgeOutageStreams(c.base, c.during, c.duringUnread, ended)
			if c.want == "" {
				if len(run.errs) != 0 {
					t.Fatalf("errs %q, want none", run.errs)
				}
				return
			}
			if len(run.errs) != 1 || !strings.Contains(run.errs[0], c.want) || !strings.Contains(run.errs[0], "receiver metrics not available") {
				t.Fatalf("errs %q, want one that says %q and why", run.errs, c.want)
			}
			if g, ok := run.measures["outage_stream_growth"].(map[string]int64); ok && g["syslog"] != 0 {
				t.Fatalf("growth %v: a stream with a count at one end only has no growth", g)
			}
		})
	}
}

// Delivery resumed after an outage only for a stream whose count was read
// before and after the wait and grew. A stream that can't be read at either end
// fails, and so does one that did not grow. A stream whose generator stopped,
// or that may get nothing, is not judged.
func TestDeliveryResumesOnlyOnCountsThatWereRead(t *testing.T) {
	gone := errors.New("receiver a: receiver metrics not available after 5s")
	streams := []config.SharedStateStream{
		{Name: "grew", Generator: "g1"},
		{Name: "unread_before", Generator: "g2"},
		{Name: "unread_after", Generator: "g3"},
		{Name: "flat", Generator: "g4"},
		{Name: "stopped_sender", Generator: "stopped"},
		{Name: "nothing", Generator: "g5", ExpectNothing: true},
	}
	before := map[string]int64{"grew": 10, "unread_after": 10, "flat": 10, "stopped_sender": 10}
	after := map[string]int64{"grew": 20, "unread_before": 900, "flat": 10, "stopped_sender": 10, "nothing": 0}
	got := resumeProblems(streams, before, map[string]error{"unread_before": gone, "nothing": gone},
		after, map[string]error{"unread_after": gone, "stopped_sender": gone}, func(g string) bool { return g != "stopped" })
	want := []string{
		"stream unread_before: its count could not be read once the replicas settled after the outage",
		"stream unread_after: its count could not be read 20s after the replicas settled",
		"stream flat did not resume after the outage",
	}
	if len(got) != len(want) {
		t.Fatalf("problems %q, want %d", got, len(want))
	}
	for i, w := range want {
		if !strings.Contains(got[i], w) {
			t.Errorf("problem %d is %q, want it to say %q", i, got[i], w)
		}
	}
}

// A replica whose /scale never answered in any read of scale_backlog fails the
// action by name, with the last error. Judged with the others, it read as a
// replica that reported a backlog of 0.
func TestScaleBacklogNamesAReplicaThatNeverAnswered(t *testing.T) {
	answered := map[string]ssScale{"subject-1": scaleAnswer(44, 14), "subject-3": scaleAnswer(45, 15)}
	lastErr := map[string]error{"subject-2": errors.New("exit status 1: wget: can't connect to remote host"), "subject-3": errors.New("timeout")}
	got := scaleUnread([]string{"subject-1", "subject-2", "subject-3"}, answered, lastErr)
	if len(got) != 1 || !strings.Contains(got["subject-2"], "/scale on subject-2 never answered, so its backlog count is not known: exit status 1") {
		t.Fatalf("unread %q, want subject-2 alone, which never answered", got)
	}
}

// A shared-state stream whose receiver answers the sequence check during the
// drain, and then stops answering before the drain ends, fails the case and
// names the receiver. Before, its last answer was judged as its final count,
// and here the stream passed.
func TestASharedStateReceiverThatStopsAnsweringFailsItsStream(t *testing.T) {
	shortenAfterDrainRetry(t, 300*time.Millisecond)
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reads.Add(1) > 1 {
			http.Error(w, "the receiver is gone", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(seqCheckResult{Acked: 10, ReceivedAcked: 10, Unique: 10, TriesMarked: true})
	}))
	t.Cleanup(srv.Close)
	run := &ssRun{r: &Runner{ctx: context.Background()}, deadline: time.Now().Add(time.Second),
		ss: &config.SharedStateConfig{}, measures: map[string]any{}, perReceiver: map[string]int64{}}
	genOut := `{"lines_sent": 10, "ack": {"lines_acked": 10, "lines_unacked": 0, "acked_per_conn": {"0": 10}}}`
	counts := run.checkAckedStream(config.SharedStateStream{Name: "syslog", Receiver: "a"}, genOut, portOf(srv), 10)
	want := "stream syslog: receiver a stopped answering the sequence check before the drain ended, so the loss is unknown"
	if counts != nil || len(run.errs) != 1 || !strings.Contains(run.errs[0], want) {
		t.Fatalf("counts %v and errs %q, want no counts and one failure that says %q", counts, run.errs, want)
	}
}

// The shared-state drain does not take a receiver that it can't read for a
// quiet one. Before, a failed read counted as no change, so a receiver that did
// not answer for the quiet time ended the drain early.
func TestTheSharedStateDrainDoesNotTakeAnUnreadableReceiverForAQuietOne(t *testing.T) {
	gone := errors.New("receiver metrics not available after 5s")
	read := func(id string) (int64, error) {
		if id == "b" {
			return 0, gone
		}
		return 100, nil
	}
	start := time.Now()
	unread := settleReceivers(context.Background(), []string{"a", "b"}, read, 50*time.Millisecond, 10*time.Millisecond, start.Add(400*time.Millisecond))
	if took := time.Since(start); took < 350*time.Millisecond {
		t.Fatalf("the drain ended after %s, before its deadline, on a receiver it could not read", took)
	}
	if len(unread) != 1 || unread["b"] != gone {
		t.Fatalf("unread %v, want receiver b", unread)
	}

	// Once every receiver answers and nothing changes, the drain ends after the
	// quiet time, as before.
	var calls atomic.Int64
	read = func(id string) (int64, error) {
		if id == "b" && calls.Add(1) <= 3 {
			return 0, gone
		}
		return 100, nil
	}
	start = time.Now()
	unread = settleReceivers(context.Background(), []string{"a", "b"}, read, 50*time.Millisecond, 10*time.Millisecond, start.Add(5*time.Second))
	if took := time.Since(start); took > 2*time.Second || len(unread) != 0 {
		t.Fatalf("the drain took %s and left %v unread, want it to end after the quiet time with every receiver read", took, unread)
	}
}

// scale_backlog leaves a replica that never answered /scale out of the
// shortfalls, and fails it by name instead. When the loaded replica never
// answered, nothing else is judged.
func TestScaleBacklogLeavesAReplicaThatNeverAnsweredOutOfItsShortfalls(t *testing.T) {
	gone := errors.New("exit status 1: wget: can't connect to remote host")
	last := map[string]ssScale{"subject-2": scaleAnswer(20, 20), "subject-3": scaleAnswer(45, 15)}
	shares := map[string]scaleShare{"subject-2": scaleShare{}.with(scaleAnswer(20, 20)), "subject-3": scaleShare{}.with(scaleAnswer(45, 15))}
	got := scaleVerdict("subject-2", []string{"subject-1", "subject-2", "subject-3"}, last, shares, map[string]error{"subject-1": gone}, 0.5, 30*time.Second)
	if len(got) != 1 || !strings.Contains(got[0], "/scale on subject-1 never answered, so its backlog count is not known") {
		t.Fatalf("reasons %q, want only subject-1, which never answered", got)
	}

	got = scaleVerdict("subject-2", []string{"subject-2", "subject-3"}, map[string]ssScale{"subject-3": scaleAnswer(45, 15)},
		map[string]scaleShare{"subject-3": scaleShare{}.with(scaleAnswer(45, 15))}, map[string]error{"subject-2": gone}, 0.5, 30*time.Second)
	if len(got) != 1 || !strings.Contains(got[0], "/scale on subject-2 never answered") {
		t.Fatalf("reasons %q, want only the loaded replica, which never answered", got)
	}
}

// A stream whose receiver can't be read while the case waits for its baseline
// fails with a reason that says so. Before, it said that the receiver held 0
// records.
func TestABaselineThatCantBeReadSaysSo(t *testing.T) {
	st := config.SharedStateStream{Name: "syslog", Receiver: "a"}
	gone := errors.New("receiver metrics not available after 5s")
	_, why := waitStreamBaseline(context.Background(), st, func() (int64, error) { return 0, gone }, 100, time.Now().Add(50*time.Millisecond), 10*time.Millisecond)
	if !strings.Contains(why, "stream syslog: could not read the count of receiver a, so it is not known whether it reached its baseline of 100") || strings.Contains(why, "holds") {
		t.Fatalf("reason %q, want one that says the count could not be read", why)
	}
	_, why = waitStreamBaseline(context.Background(), st, func() (int64, error) { return 40, nil }, 100, time.Now().Add(50*time.Millisecond), 10*time.Millisecond)
	if !strings.Contains(why, "stream syslog: the receiver holds 40 records, below its baseline of 100") {
		t.Fatalf("reason %q, want the count below the baseline", why)
	}
	if have, why := waitStreamBaseline(context.Background(), st, func() (int64, error) { return 120, nil }, 100, time.Now().Add(50*time.Millisecond), 10*time.Millisecond); why != "" || have != 120 {
		t.Fatalf("have %d and reason %q, want the baseline reached", have, why)
	}
}

// When a shared-state stream's drain ends on a failed read, the receiver gets
// more tries before its counts are taken as out of date. A receiver that misses
// the read at the end of the drain and answers a second later is no reason to
// fail the stream.
func TestASharedStateDrainThatEndsOnAFailedReadTriesTheReceiverAgain(t *testing.T) {
	shortenAfterDrainRetry(t, 3*time.Second)
	drainEnd := time.Now().Add(100 * time.Millisecond)
	read := func(ctx context.Context) (seqCheckResult, error) {
		now := time.Now()
		switch {
		case now.Before(drainEnd.Add(-50 * time.Millisecond)):
			return seqCheckResult{Acked: 10, ReceivedAcked: 5, Missing: 5}, nil
		case now.Before(drainEnd.Add(500 * time.Millisecond)):
			return seqCheckResult{}, errors.New("restarting")
		}
		return seqCheckResult{Acked: 10, ReceivedAcked: 10}, nil
	}
	check, checked, err := drainAckedReceiver(context.Background(), read, drainEnd, time.Now().Add(time.Minute), time.Minute, 20*time.Millisecond)
	if err != nil || !checked || check.Missing != 0 || check.ReceivedAcked != 10 {
		t.Fatalf("check %+v, checked %v, error %v; want the answer read after the drain", check, checked, err)
	}
}

// The tries after a shared-state stream's drain end at the run's deadline. A
// run whose deadline has passed when the drain ends gets none, and one whose
// deadline passes during the tries stops trying then.
func TestASharedStateDrainGetsNoTriesPastTheRunsDeadline(t *testing.T) {
	shortenAfterDrainRetry(t, 3*time.Second)
	for _, c := range []struct {
		name     string
		deadline time.Duration
	}{
		{"the deadline passed when the drain ended", 100 * time.Millisecond},
		{"the deadline passes during the tries", 600 * time.Millisecond},
	} {
		t.Run(c.name, func(t *testing.T) {
			start := time.Now()
			drainEnd := start.Add(100 * time.Millisecond)
			read := func(ctx context.Context) (seqCheckResult, error) {
				if time.Now().Before(drainEnd.Add(-50 * time.Millisecond)) {
					return seqCheckResult{Acked: 10, ReceivedAcked: 5, Missing: 5}, nil
				}
				return seqCheckResult{}, errors.New("the receiver is gone")
			}
			_, checked, err := drainAckedReceiver(context.Background(), read, drainEnd, start.Add(c.deadline), time.Minute, 20*time.Millisecond)
			took := time.Since(start)
			if !checked || err == nil || err.Error() != "the receiver is gone" || took > c.deadline+500*time.Millisecond {
				t.Fatalf("checked %v, error %v after %s; want the out-of-date answer by the deadline, with the last read's error", checked, err, took)
			}
		})
	}
}
