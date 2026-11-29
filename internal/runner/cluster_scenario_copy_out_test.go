package runner

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// copyOutRounds is a cluster of three in which each node leads its own intake partition of 2
// copies, changed by always in every round. For after from the first round, every copy is
// current. From then on, edit changes the round, as a copy that leaves the in-sync set does. The
// kill's wait reads the latest round twice a second, so after must be long enough for it to read
// current rounds first. With a switch after 4 rounds, 50 ms apart, every wait found the copy never
// current, whatever else the round said, and the cases below passed for that reason alone.
func copyOutRounds(after time.Duration, edit func(r *healthRound), always ...func(r *healthRound)) func(int) healthRound {
	var start time.Time
	return func(int) healthRound {
		if start.IsZero() {
			start = time.Now()
		}
		r := twoCopiesEach()
		for _, e := range always {
			e(&r)
		}
		if time.Since(start) >= after {
			edit(&r)
		}
		return r
	}
}

// copyOut makes node n's partition lose its other copy: the leader lists the copy on node peer
// as offline or not current.
func copyOut(n int, peer string) func(r *healthRound) {
	return func(r *healthRound) {
		name := "VM_INTAKE_" + string(rune('0'+n))
		r.Nodes[n-1].Copies[name] = streamCopies{Leader: r.Nodes[n-1].Name, Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{peer}}
	}
}

// killsSent stubs docker for the test, and returns the kills that the steps sent, with when.
func killsSent(t *testing.T) func() []time.Time {
	t.Helper()
	var mu sync.Mutex
	var at []time.Time
	orig := dockerCmd
	dockerCmd = func(_ context.Context, _ time.Duration, args ...string) error {
		if len(args) > 0 && args[0] == "kill" {
			mu.Lock()
			at = append(at, time.Now())
			mu.Unlock()
		}
		return nil
	}
	t.Cleanup(func() { dockerCmd = orig })
	return func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return append([]time.Time(nil), at...)
	}
}

// A kill with wait_copy_out waits for a stream that the node leads to lose its other copy from
// the in-sync set, and kills at that moment (VM-9219). The run counts the kill and the find, and
// records how long the wait took.
func TestAKillWithWaitCopyOutKillsWhenTheOtherCopyLeavesTheSet(t *testing.T) {
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, copyOut(2, "3"))))
	start := time.Now()
	st := config.ScenarioStep{Do: "kill", Node: "2", WaitCopyOut: "5s", Record: "copy_out_2"}
	ok, detail, err := sr.doStep(0, st, &scenarioStepReport{})
	if err != nil || !ok {
		t.Fatalf("the kill failed: %v %s", err, detail)
	}
	if !strings.Contains(detail, "sent SIGKILL to node 2 when stream VM_INTAKE_2 had no current copy but its own") ||
		!strings.Contains(detail, "(the other copies: 3)") {
		t.Fatalf("detail %q does not say that the kill found the copy out of the set", detail)
	}
	kills := sent()
	// the copy leaves the set 1.5 s after the first round
	if len(kills) != 1 || kills[0].Sub(start) < 1400*time.Millisecond {
		t.Fatalf("kills %v, want one, once the copy had left the set about 1.5 s after the start", kills)
	}
	if sr.copyOutKills != 1 || sr.copyOutFound != 1 || sr.counts["kills_with_copy_out"] != 1 || sr.counts["kills_waiting_for_copy_out"] != 1 {
		t.Fatalf("counted %d kills and %d finds, counts %v; want 1 and 1", sr.copyOutKills, sr.copyOutFound, sr.counts)
	}
	if _, ok := sr.measures["copy_out_2"]; !ok {
		t.Fatalf("the wait's time was not recorded: %v", sr.measures)
	}
}

// A kill with wait_copy_out counts only a copy that left the set during the wait, under load
// alone. When the state never comes that way, it kills at the end of the wait, and counts no find
// (VM-9219):
//   - a copy that was never current in the wait, as one still catching up after its member
//     started again: a second failure, which the copies don't cover;
//   - a copy that leaves while a member is down, cut off or not healthy, or while a member says
//     that a member is behind;
//   - a copy of a stream that another node leads.
func TestAKillWithWaitCopyOutCountsOnlyACopyThatLeftTheSetUnderLoad(t *testing.T) {
	for _, c := range []struct {
		name   string
		rounds func(int) healthRound
		down   int
	}{
		{"a copy that was never current", copyOutRounds(0, copyOut(2, "3")), 0},
		{"a member says that a member is behind", copyOutRounds(1500*time.Millisecond, func(r *healthRound) {
			copyOut(2, "3")(r)
			r.Nodes[0].MembersBehind = []string{"3"}
		}), 0},
		{"a member does not answer", copyOutRounds(1500*time.Millisecond, func(r *healthRound) {
			copyOut(2, "3")(r)
			r.Nodes[2].Reachable = false
		}), 0},
		{"a member is down", copyOutRounds(1500*time.Millisecond, copyOut(2, "3")), 3},
		// node 2 holds the other copy of node 1's partition, and reports it, current at first
		{"another node's stream", copyOutRounds(1500*time.Millisecond, func(r *healthRound) {
			r.Nodes[1].Copies["VM_INTAKE_1"] = streamCopies{Leader: "1", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"2"}}
		}, func(r *healthRound) {
			r.Nodes[1].Copies["VM_INTAKE_1"] = streamCopies{Leader: "1", Desired: 2, Actual: 2}
		}), 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			sent := killsSent(t)
			sr := copiesRun(feedRounds(t, c.rounds))
			if c.down != 0 {
				sr.down[c.down] = true
			}
			ok, detail, err := sr.doStep(0, config.ScenarioStep{Do: "kill", Node: "2", WaitCopyOut: "3s", Record: "copy_out_2"}, &scenarioStepReport{})
			if err != nil || !ok {
				t.Fatalf("the kill failed: %v %s", err, detail)
			}
			if !strings.Contains(detail, "after 3s, in which no stream it leads had its other copies leave the in-sync set") {
				t.Fatalf("detail %q, want the kill at the end of the wait", detail)
			}
			if len(sent()) != 1 {
				t.Fatalf("kills %v, want the one at the end of the wait", sent())
			}
			if sr.copyOutKills != 1 || sr.copyOutFound != 0 {
				t.Fatalf("counted %d kills and %d finds, want 1 and 0", sr.copyOutKills, sr.copyOutFound)
			}
			if _, ok := sr.measures["copy_out_2"]; ok {
				t.Fatalf("a wait that found nothing recorded a time: %v", sr.measures)
			}
		})
	}
}

// A run fails when fewer of its kills found a copy out of the set than
// expect.min_kills_with_copy_out asks: it did not test a kill in that state (VM-9219).
func TestJudgeCopyOutKills(t *testing.T) {
	for _, c := range []struct {
		found, kills, least int
		fails               bool
	}{
		{0, 6, 1, true},
		{1, 6, 2, true},
		{1, 6, 1, false},
		{3, 6, 1, false},
		{0, 6, 0, false},
	} {
		reason := judgeCopyOutKills(c.found, c.kills, c.least)
		if (reason != "") != c.fails {
			t.Errorf("%d of %d kills found it, min %d: reason %q, want a failure %v", c.found, c.kills, c.least, reason, c.fails)
		}
		if c.fails && !strings.Contains(reason, "fewer than min_kills_with_copy_out") {
			t.Errorf("reason %q does not name min_kills_with_copy_out", reason)
		}
	}
}
