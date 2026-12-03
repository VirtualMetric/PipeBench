package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// shortenAfterDrainRetry makes the reads after the drain give up after d, for
// the length of the test.
func shortenAfterDrainRetry(t *testing.T, d time.Duration) {
	t.Helper()
	was := afterDrainRetry
	afterDrainRetry = d
	t.Cleanup(func() { afterDrainRetry = was })
}

// shortenReceiverReadLimit makes one read of a receiver's counts give up after
// d, for the length of the test.
func shortenReceiverReadLimit(t *testing.T, d time.Duration) {
	t.Helper()
	was := receiverReadLimit
	receiverReadLimit = d
	t.Cleanup(func() { receiverReadLimit = was })
}

// portOf is the local port that a test server listens on.
func portOf(srv *httptest.Server) int {
	return srv.Listener.Addr().(*net.TCPAddr).Port
}

// containsAll reports whether s holds every one of parts.
func containsAll(s string, parts ...string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
}

// A receiver that answers the sequence check during the drain and then stops
// answering before the drain ends fails the run, and the reason names it. Its
// last answer leaves out whatever arrived after it. Before, the run judged that
// answer as the receiver's final count: here the subject's repeats looked like
// 0 and the run passed max_repeats 0.
func TestAReceiverThatStopsAnsweringBeforeTheDrainEndsFailsTheRun(t *testing.T) {
	shortenAfterDrainRetry(t, 300*time.Millisecond)
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			_, _ = w.Write([]byte(`{"lines_received": 10}`))
		case "/seqcheck":
			if reads.Add(1) > 1 {
				http.Error(w, "the receiver is gone", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(seqCheckResult{Acked: 10, ReceivedAcked: 10, Unique: 10, TriesMarked: true})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	zero := int64(0)
	sr := &scenarioRun{
		ctx: context.Background(), r: &Runner{ctx: context.Background()}, probe: &clusterProbe{},
		sc:       &config.ScenarioConfig{DrainQuietSeconds: 1, Expect: config.ScenarioExpect{MaxLoss: &zero, MaxRepeats: &zero}},
		measures: map[string]float64{}, counts: map[string]int64{},
	}
	res, err := sr.checkReceiver(scenarioReceiver{Port: portOf(srv)}, map[string]int64{"0": 10}, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if reads.Load() < 2 {
		t.Fatalf("the drain read the receiver %d times, want it to have tried again after the first answer", reads.Load())
	}
	rep := scenarioReport{}
	takeWorstReceiver(&rep, []receiverResult{res})
	rep, v := sr.judgeAfterDrain(rep, nil, []receiverResult{res})
	if v.passed {
		t.Fatalf("the run passed on the receiver's last answer before it stopped answering: %q", v.reasons)
	}
	want := []string{"the receiver last answered the sequence check at", "stopped answering before the drain ended, so its loss is unknown", "the receiver is gone"}
	if len(v.reasons) != 1 || !containsAll(v.reasons[0], want...) {
		t.Fatalf("reasons %q, want one that says %q", v.reasons, want)
	}
	// The JSON report carries the reason too, and with one receiver its counts
	// say that they are from the last answer.
	out, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "stopped answering before the drain ended") {
		t.Fatalf("the report does not say why the run failed: %s", out)
	}
	if !strings.Contains(string(out), `"unread":"the counts are from its last answer at`) {
		t.Fatalf("the report does not say that its counts are out of date: %s", out)
	}
}

// A count_pending count that can't be read after the drain fails the run,
// whether or not the step sets a min, and the reason names the step and the
// receiver. Before, it was a note and the run passed. A soft step keeps it a
// note.
func TestACountPendingThatCantBeReadAfterTheDrainFailsTheRun(t *testing.T) {
	shortenAfterDrainRetry(t, 50*time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"count": 100}`))
	}))
	port := portOf(srv)
	sr := &scenarioRun{
		ctx: context.Background(), probe: &clusterProbe{}, sc: &config.ScenarioConfig{},
		receivers: []scenarioReceiver{{ID: "a", Port: port}}, recvPort: port,
		measures: map[string]float64{}, counts: map[string]int64{},
		marks: []scenarioMark{{Label: "kill_2", At: time.Now()}},
	}
	for i, st := range []config.ScenarioStep{
		{Do: "count_pending", SentBefore: "kill_2", Record: "pending_after_kill_2"},
		{Do: "count_pending", SentBefore: "kill_2", Record: "pending_soft", Soft: true},
	} {
		if ok, detail, err := sr.doStep(5+i, st, &scenarioStepReport{}); err != nil || !ok {
			t.Fatalf("step %d failed: %v %s", 5+i, err, detail)
		}
	}
	// The receiver's container is gone by the end of the drain.
	srv.Close()

	_, v := sr.judgeAfterDrain(scenarioReport{}, nil, []receiverResult{{ID: "a", Checked: true}})
	if v.passed {
		t.Fatalf("the run passed with a count it could not read after the drain; notes %q", sr.notes)
	}
	want := []string{"step 5 (count_pending pending_after_kill_2)", "could not read the counts of receiver a after the drain"}
	if len(v.reasons) != 1 || !containsAll(v.reasons[0], want...) {
		t.Fatalf("reasons %q, want one that says %q", v.reasons, want)
	}
	if len(sr.notes) != 1 || !strings.Contains(sr.notes[0], "step 6 (count_pending pending_soft)") {
		t.Fatalf("notes %q, want the soft step's count as a note", sr.notes)
	}
}

// A receiver that does not answer for a moment after the drain is read again
// before the run gives up on it: a receiver that does not answer for a few
// seconds is normal.
func TestACountAfterTheDrainIsReadAgainBeforeTheRunGivesUp(t *testing.T) {
	shortenAfterDrainRetry(t, 10*time.Second)
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reads.Add(1) <= 2 {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"count": 140}`))
	}))
	t.Cleanup(srv.Close)
	sr := &scenarioRun{ctx: context.Background(), recvPort: portOf(srv),
		pending: []pendingCount{{Name: "pending_after_kill_2", Mark: "kill_2", Arrived: 100}}}
	sr.countPendingAfterDrain()
	if len(sr.failures) != 0 || len(sr.notes) != 0 {
		t.Fatalf("failures %q and notes %q, want the count read on the third try", sr.failures, sr.notes)
	}
	if p := sr.pending[0]; p.ArrivedLater == nil || *p.ArrivedLater != 40 {
		t.Fatalf("arrived later %v, want 40", p.ArrivedLater)
	}
}

// A wait_delivery step that runs out says which receiver it could not read,
// instead of saying that no line arrived there. A receiver that answered with
// too few lines is still named as one where no line arrived.
func TestWaitDeliveryNamesAReceiverItCantRead(t *testing.T) {
	var a atomic.Int64
	a.Store(deliveryLines)
	sr := &scenarioRun{ctx: context.Background(), measures: map[string]float64{}, lastDisruption: time.Now()}
	sr.receivers = []scenarioReceiver{fakeLatencyReceiver(t, "a", &a), {ID: "b", Port: closedPort(t)}}
	ok, detail, err := sr.doStep(3, config.ScenarioStep{Do: "wait_delivery", Within: "1s"}, &scenarioStepReport{})
	if err != nil || ok || !strings.HasPrefix(detail, "could not read the counts of receiver b (") ||
		!strings.Contains(detail, "so it is not known whether lines sent after the disruption arrived there within 1s") ||
		strings.Contains(detail, "no line sent") || strings.Contains(detail, "receiver a") {
		t.Fatalf("ok %v, %q, %v; want a failure that says receiver b's counts could not be read, and nothing else", ok, detail, err)
	}

	var c atomic.Int64
	sr.receivers = append(sr.receivers, fakeLatencyReceiver(t, "c", &c))
	ok, detail, err = sr.doStep(3, config.ScenarioStep{Do: "wait_delivery", Within: "1s"}, &scenarioStepReport{})
	want := []string{"no line sent after the disruption arrived at receiver c within 1s; could not read the counts of receiver b ("}
	if err != nil || ok || !containsAll(detail, want...) {
		t.Fatalf("ok %v, %q, %v; want a failure that names both", ok, detail, err)
	}
}

// An expect_delivery_stops step that can't read the receiver says so. Before,
// it said that lines kept arriving, the last some 290 years ago.
func TestExpectDeliveryStopsSaysWhenItCantReadTheReceiver(t *testing.T) {
	sr := &scenarioRun{ctx: context.Background(), measures: map[string]float64{}, counts: map[string]int64{},
		recvPort: closedPort(t), lastDisruption: time.Now()}
	ok, detail, err := sr.doStep(4, config.ScenarioStep{Do: "expect_delivery_stops", Within: "0s", For: "1s"}, &scenarioStepReport{})
	if err != nil || ok || !strings.Contains(detail, "could not read the arrivals at the receiver, so it is not known whether deliveries stopped") {
		t.Fatalf("ok %v, %q, %v; want a failure that says the receiver could not be read", ok, detail, err)
	}
}

// When the drain ends on a failed read, the receiver gets the same tries as the
// reads after the drain before the run gives up on it. A receiver that misses
// one read just as the drain ends is no reason to fail a run.
func TestADrainThatEndsOnAFailedReadTriesTheReceiverAgain(t *testing.T) {
	shortenAfterDrainRetry(t, 3*time.Second)
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			_, _ = w.Write([]byte(`{"lines_received": 10}`))
		case "/seqcheck":
			if reads.Add(1) == 2 {
				http.Error(w, "restarting", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(seqCheckResult{Acked: 10, ReceivedAcked: 10, Unique: 10, TriesMarked: true})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	sr := &scenarioRun{ctx: context.Background(), r: &Runner{ctx: context.Background()}, sc: &config.ScenarioConfig{DrainQuietSeconds: 1}}
	res, err := sr.checkReceiver(scenarioReceiver{Port: portOf(srv)}, map[string]int64{"0": 10}, time.Now().Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(sr.failures) != 0 || res.Unread != "" || !res.Checked {
		t.Fatalf("failures %q, unread %q: want the receiver's answer after the drain to count", sr.failures, res.Unread)
	}
	if reads.Load() < 3 {
		t.Fatalf("the receiver was read %d times, want a read after the one that failed", reads.Load())
	}
}

// A receiver that takes the connection and never answers gets several tries
// after the drain, not one try that lasts the whole wait.
func TestAReceiverThatHangsGetsSeveralTriesAfterTheDrain(t *testing.T) {
	shortenAfterDrainRetry(t, 3*time.Second)
	shortenReceiverReadLimit(t, 300*time.Millisecond)
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reads.Add(1) == 1 {
			select {
			case <-r.Context().Done():
			case <-time.After(15 * time.Second):
			}
			return
		}
		_, _ = w.Write([]byte(`{"count": 140}`))
	}))
	t.Cleanup(srv.Close)
	sr := &scenarioRun{ctx: context.Background(), recvPort: portOf(srv),
		pending: []pendingCount{{Name: "pending_after_kill_2", Mark: "kill_2", Arrived: 100}}}
	sr.countPendingAfterDrain()
	if len(sr.failures) != 0 {
		t.Fatalf("failures %q, want the count read on the second try", sr.failures)
	}
	if p := sr.pending[0]; p.ArrivedLater == nil || *p.ArrivedLater != 40 {
		t.Fatalf("arrived later %v, want 40", p.ArrivedLater)
	}
}

// A receiver that answers slowly, as one with many lines does, counts as read
// after the drain. Its answer takes longer than the 3 seconds that one try had
// at first, and less than receiverReadLimit. The test keeps the default limits.
func TestASlowReceiverCountsAsReadAfterTheDrain(t *testing.T) {
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		select {
		case <-r.Context().Done():
			return
		case <-time.After(3500 * time.Millisecond):
		}
		_, _ = w.Write([]byte(`{"count": 140}`))
	}))
	t.Cleanup(srv.Close)
	sr := &scenarioRun{ctx: context.Background(), recvPort: portOf(srv),
		pending: []pendingCount{{Name: "pending_after_kill_2", Mark: "kill_2", Arrived: 100}}}
	sr.countPendingAfterDrain()
	if len(sr.failures) != 0 || reads.Load() != 1 {
		t.Fatalf("failures %q after %d reads, want the slow answer read once", sr.failures, reads.Load())
	}
	if p := sr.pending[0]; p.ArrivedLater == nil || *p.ArrivedLater != 40 {
		t.Fatalf("arrived later %v, want 40", p.ArrivedLater)
	}
}

// The expect_arrived counts and the receiver_refuse counts after the drain get
// the same tries as the other reads after the drain. Before, one failed read
// failed the run.
func TestTheOtherCountsAfterTheDrainAreReadAgainBeforeTheRunGivesUp(t *testing.T) {
	shortenAfterDrainRetry(t, 5*time.Second)
	var latencyReads, metricsReads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latency":
			if latencyReads.Add(1) <= 2 {
				http.Error(w, "starting", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"count": 50}`))
		case "/metrics":
			if metricsReads.Add(1) <= 2 {
				http.Error(w, "starting", http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"refused_requests": 5}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	ten := int64(10)
	sr := &scenarioRun{ctx: context.Background(), probe: &clusterProbe{}, sc: &config.ScenarioConfig{},
		measures: map[string]float64{}, counts: map[string]int64{},
		arrived: []arrivedCheck{{Name: "after_cut", SentAfter: "cut", SentBefore: "back", Min: &ten, port: portOf(srv)}},
		refused: []scenarioRefusal{{step: 2, receiver: scenarioReceiver{Port: portOf(srv)}, least: 1}}}
	_, v := sr.judgeAfterDrain(scenarioReport{}, nil, []receiverResult{{Checked: true}})
	if !v.passed {
		t.Fatalf("reasons %q, want both counts read on the third try", v.reasons)
	}
	if c := sr.arrived[0].Arrived; c == nil || *c != 50 {
		t.Fatalf("arrived %v, want 50", c)
	}
}

// A receiver that answered the sequence check, and whose line count can't be
// read after the drain, gets a note: the report shows that count, and no limit
// judges it. A run without load notes it too when no limit judges its counts,
// instead of showing a silent 0.
func TestAReceivedCountThatCantBeReadGetsANote(t *testing.T) {
	shortenAfterDrainRetry(t, 300*time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(seqCheckResult{Acked: 10, ReceivedAcked: 10, Unique: 10})
	}))
	t.Cleanup(srv.Close)
	sr := &scenarioRun{ctx: context.Background(), r: &Runner{ctx: context.Background()}, sc: &config.ScenarioConfig{}}
	if _, err := sr.checkReceiver(scenarioReceiver{ID: "a", Port: portOf(srv)}, map[string]int64{"0": 10}, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if len(sr.failures) != 0 || len(sr.notes) != 1 || !strings.Contains(sr.notes[0], "could not read how many lines receiver a received after the drain, so the report shows 0") {
		t.Fatalf("failures %q and notes %q, want one note about the line count", sr.failures, sr.notes)
	}

	reasons, notes := withoutLoadVerdict(scenarioReport{}, config.ScenarioExpect{}, false, errors.New("receiver metrics not available after 10s"))
	if len(reasons) != 0 || len(notes) != 1 || !strings.Contains(notes[0], "could not read the receiver's counts at the end of the run, so the report shows 0 lines received") {
		t.Fatalf("reasons %q and notes %q, want one note about the counts", reasons, notes)
	}
}

// A receiver whose counts are from its last answer before it stopped answering
// fails the run once, for that. It is not judged on those counts as well, which
// would add reasons that the first one says are not known.
func TestAReceiverWithAnOutOfDateAnswerIsNotJudgedOnIt(t *testing.T) {
	zero, one := int64(0), int64(1)
	stale := "the counts are from its last answer at 10:00:00.000 UTC, and it did not answer after that: 503"
	ex := config.ScenarioExpect{MaxLoss: &zero, MaxRepeats: &zero, Receivers: map[string]config.ScenarioReceiverExpect{
		"a": {MinLoss: &one, CountedLoss: &config.CountedLoss{Pattern: `lost=(\d+)`}},
	}}
	unanswered := "receiver a last answered the sequence check at 10:00:00.000 UTC and stopped answering before the drain ended, so its loss is unknown: 503"

	// Several receivers
	results := []receiverResult{
		{ID: "a", Checked: true, Unread: stale, Missing: 40, Duplicates: 3, SeqCheck: &seqCheckResult{Missing: 40, Unparsed: 2}},
		{ID: "b", Checked: true, TriesMarked: true, SeqCheck: &seqCheckResult{}},
	}
	sr := &scenarioRun{probe: &clusterProbe{}, sc: &config.ScenarioConfig{Expect: ex}, failures: []string{unanswered},
		measures: map[string]float64{}, counts: map[string]int64{}}
	rep := scenarioReport{Receivers: results}
	takeWorstReceiver(&rep, results)
	if _, v := sr.judgeAfterDrain(rep, nil, results); len(v.reasons) != 1 || v.reasons[0] != unanswered {
		t.Fatalf("with several receivers: reasons %q, want only the one that says receiver a stopped answering", v.reasons)
	}

	// One receiver
	results = results[:1]
	results[0].ID = ""
	sr = &scenarioRun{probe: &clusterProbe{}, sc: &config.ScenarioConfig{Expect: config.ScenarioExpect{MaxLoss: &zero, MaxDuplicates: &zero, MaxRepeats: &zero}},
		failures: []string{unanswered}, measures: map[string]float64{}, counts: map[string]int64{}}
	rep = scenarioReport{}
	takeWorstReceiver(&rep, results)
	if _, v := sr.judgeAfterDrain(rep, nil, results); len(v.reasons) != 1 || v.reasons[0] != unanswered {
		t.Fatalf("with one receiver: reasons %q, want only the one that says the receiver stopped answering", v.reasons)
	}
}

// A receiver that stopped answering comes first among the receivers whose
// counts the report shows, as one that never answered does: its loss is not
// known.
func TestAReceiverThatStoppedAnsweringIsTheWorst(t *testing.T) {
	rs := []receiverResult{{ID: "a", Checked: true, Missing: 40}, {ID: "b", Checked: true, Unread: "stale", Missing: 1}}
	if got := worstReceiver(rs); got != 1 {
		t.Fatalf("worstReceiver = %d, want receiver b, whose counts are out of date", got)
	}
}
