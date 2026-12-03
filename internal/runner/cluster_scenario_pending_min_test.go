package runner

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// countingReceiver serves a receiver's latency query, which counts the lines
// sent before a time that have arrived: always count.
func countingReceiver(t *testing.T, count int) int {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"count": %d}`, count)
	}))
	t.Cleanup(srv.Close)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestCountPendingHoldsItsMin: a count_pending step with min fails the run
// when fewer lines than that were still on their way at the step, in the
// cluster or in the client, and a soft one leaves a note (VM-9219). The count
// can't tell which node held the lines, or whether they were confirmed.
func TestCountPendingHoldsItsMin(t *testing.T) {
	one := int64(1)
	for _, c := range []struct {
		name          string
		atEnd         int
		failures      int
		notes         int
		failureSaying string
	}{
		{"nothing was on its way", 100, 1, 1, "0 lines sent before mark \"kill_2\" were still on their way at the step, in the cluster or in the client, fewer than min 1"},
		{"as many as min were on their way", 101, 0, 0, ""},
		{"some were on their way", 140, 0, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			sr := &scenarioRun{recvPort: countingReceiver(t, c.atEnd), pending: []pendingCount{
				{Name: "pending_after_kill_2", Mark: "kill_2", Arrived: 100, Min: &one},
				{Name: "pending_after_kill_3", Mark: "kill_3", Arrived: 100, Min: &one, Soft: true},
				{Name: "pending_unjudged", Mark: "kill_3", Arrived: 100},
			}}
			sr.countPendingAfterDrain()
			if len(sr.failures) != c.failures || len(sr.notes) != c.notes {
				t.Fatalf("failures %q and notes %q, want %d and %d", sr.failures, sr.notes, c.failures, c.notes)
			}
			if c.failures > 0 && !strings.Contains(sr.failures[0], c.failureSaying) {
				t.Fatalf("failure %q, want it to say %q", sr.failures[0], c.failureSaying)
			}
			if c.notes > 0 && !strings.Contains(sr.notes[0], "pending_after_kill_3") {
				t.Fatalf("note %q, want it to name the soft count", sr.notes[0])
			}
		})
	}

	// a receiver that can't be read leaves a count with a min unknown, which
	// fails the run: the case can't say that what it needed was there
	shortenAfterDrainRetry(t, 50*time.Millisecond)
	sr := &scenarioRun{ctx: context.Background(), recvPort: closedPort(t), pending: []pendingCount{{Name: "pending_after_kill_2", Mark: "kill_2", Min: &one}}}
	sr.countPendingAfterDrain()
	if len(sr.failures) != 1 || !strings.Contains(sr.failures[0], "min 1 is not known to hold") {
		t.Fatalf("failures %q, want the count that could not be finished", sr.failures)
	}
}

// closedPort is a local port that nothing listens on.
func closedPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

// settableReceiver serves a receiver's latency query with a count that the test sets.
func settableReceiver(t *testing.T, count *atomic.Int64) int {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"count": %d}`, count.Load())
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().(*net.TCPAddr).Port
}

// The min of a count_pending step reaches the count that the drain judges (VM-9219). The audit of
// PipeBench #105 found that a step whose min was dropped passed every test, which built the counts
// by hand: min would then never be judged.
func TestACountPendingStepsMinReachesItsCount(t *testing.T) {
	var count atomic.Int64
	count.Store(100)
	sr := &scenarioRun{recvPort: settableReceiver(t, &count), counts: map[string]int64{}, measures: map[string]float64{},
		marks: []scenarioMark{{Label: "kill_2", At: time.Now()}}}
	one := int64(1)
	ok, detail, err := sr.doStep(0, config.ScenarioStep{Do: "count_pending", SentBefore: "kill_2", Record: "pending_after_kill_2", Min: &one}, &scenarioStepReport{})
	if err != nil || !ok {
		t.Fatalf("the step failed: %v %s", err, detail)
	}
	sr.countPendingAfterDrain()
	if len(sr.failures) != 1 || !strings.Contains(sr.failures[0], "pending_after_kill_2: 0 lines") {
		t.Fatalf("failures %q, want the count below the step's min", sr.failures)
	}
}

// judgeAfterDrain, the end of a run with the load, judges the count_pending floors and
// expect.min_kills_with_copy_out (VM-9219). The audit of PipeBench #105 found neither call pinned:
// the drain's count and the verdict's floor could each go, and every test passed.
func TestTheEndOfARunWithTheLoadJudgesTheStepsFloors(t *testing.T) {
	one := int64(1)
	for _, c := range []struct {
		name    string
		atEnd   int64
		found   int64
		reasons []string
	}{
		{"both floors held", 101, 1, nil},
		{"nothing on its way, and no kill that found a copy out", 100, 0, []string{"pending_after_kill_2: 0 lines", "fewer than min_kills_with_copy_out 1"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var count atomic.Int64
			count.Store(c.atEnd)
			sr := &scenarioRun{
				recvPort: settableReceiver(t, &count), probe: &clusterProbe{},
				sc:       &config.ScenarioConfig{Expect: config.ScenarioExpect{MinKillsWithCopyOut: 1}},
				counts:   map[string]int64{"kills_waiting_for_copy_out": 6, "kills_with_copy_out": c.found},
				measures: map[string]float64{},
				pending:  []pendingCount{{Name: "pending_after_kill_2", Mark: "kill_2", Arrived: 100, Min: &one}},
			}
			_, v := sr.judgeAfterDrain(scenarioReport{Counts: sr.counts}, nil, []receiverResult{{Checked: true}})
			if len(v.reasons) != len(c.reasons) {
				t.Fatalf("reasons %q, want %d", v.reasons, len(c.reasons))
			}
			for i, want := range c.reasons {
				if !strings.Contains(v.reasons[i], want) {
					t.Errorf("reason %d is %q, want it to say %q", i, v.reasons[i], want)
				}
			}
			if v.passed != (len(c.reasons) == 0) {
				t.Errorf("passed %v with reasons %q", v.passed, v.reasons)
			}
		})
	}
}
