package runner

import (
	"context"
	"encoding/json"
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
	// The JSON report carries the reason too.
	out, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "stopped answering before the drain ended") {
		t.Fatalf("the report does not say why the run failed: %s", out)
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
// instead of saying that no line arrived there.
func TestWaitDeliveryNamesAReceiverItCantRead(t *testing.T) {
	var a atomic.Int64
	a.Store(deliveryLines)
	sr := &scenarioRun{ctx: context.Background(), measures: map[string]float64{}, lastDisruption: time.Now()}
	sr.receivers = []scenarioReceiver{fakeLatencyReceiver(t, "a", &a), {ID: "b", Port: closedPort(t)}}
	ok, detail, err := sr.doStep(3, config.ScenarioStep{Do: "wait_delivery", Within: "1s"}, &scenarioStepReport{})
	if err != nil || ok || !strings.Contains(detail, "receiver b (its counts could not be read") || strings.Contains(detail, "receiver a") {
		t.Fatalf("ok %v, %q, %v; want a failure that says receiver b's counts could not be read", ok, detail, err)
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
