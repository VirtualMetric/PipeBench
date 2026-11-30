package runner

import (
	"strings"
	"testing"
	"time"
)

// A node that stops by itself after the last step fails the run: a node that is a member, and that
// no step took down or paused, whose container a round after the steps found not running. A node
// that a step only cut off still runs its container, so it counts. A node that a step took down, a
// stop before the last step ended (the steps' health checks see those), a node that is not a
// member, and a round that could not read the container's state are not counted. Before, nothing
// looked at the nodes after the last step.
func TestANodeThatStopsByItselfAfterTheLastStepFailsTheRun(t *testing.T) {
	// The rounds' times are in a zone three hours from UTC, so the check of the time below fails a
	// line that prints a round's own time also on a machine whose clock is set to UTC
	end := time.Now().In(time.FixedZone("UTC+3", 3*60*60))
	round := func(at time.Time, states ...string) healthRound {
		r := healthRound{At: at}
		for i, st := range states {
			r.Nodes = append(r.Nodes, nodeHealth{Node: i + 1, State: st})
		}
		return r
	}
	sr := &scenarioRun{
		active:       map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true},
		down:         map[int]bool{2: true},
		disconnected: map[int]bool{4: true},
		stepsEnded:   end,
	}
	rounds := []healthRound{
		round(end.Add(-time.Second), "exited", "running", "running", "running", "running", "running"),
		round(end.Add(time.Second), "running", "exited", "running", "exited", "", "exited"),
		round(end.Add(2*time.Second), "running", "exited", "exited", "exited", "", "exited"),
		round(end.Add(3*time.Second), "running", "exited", "exited", "exited", "", "exited"),
	}
	got := sr.stoppedByItself(rounds)
	if len(got) != 2 || !strings.HasPrefix(got[0], "node 4 stopped by itself: its container was exited at ") ||
		!strings.HasPrefix(got[1], "node 3 stopped by itself: its container was exited at ") {
		t.Fatalf("got %q, want node 4 (cut off) and node 3, once each", got)
	}
	if at := end.Add(time.Second).UTC().Format("15:04:05.000") + " UTC, after the last step"; !strings.Contains(got[0], at) {
		t.Fatalf("got %q, want the time in UTC, %s", got[0], at)
	}

	// before the steps have ended, nothing counts here
	sr.stepsEnded = time.Time{}
	if got := sr.stoppedByItself(rounds); len(got) != 0 {
		t.Fatalf("got %q with no end of the steps, want nothing", got)
	}
}
