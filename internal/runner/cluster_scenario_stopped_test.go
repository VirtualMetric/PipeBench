package runner

import (
	"strings"
	"testing"
	"time"
)

// A node that stops by itself after the last step fails the run: a node that is a member, and that
// no step took down, cut off or paused, whose container a round after the steps found not running.
// A node that a step took down, a stop before the last step ended (the steps' health checks see
// those), a node that is not a member, and a round that could not read the container's state are
// not counted. Before, nothing looked at the nodes after the last step.
func TestANodeThatStopsByItselfAfterTheLastStepFailsTheRun(t *testing.T) {
	end := time.Now()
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
	if len(got) != 1 || !strings.HasPrefix(got[0], "node 3 stopped by itself after the last step: its container was exited") {
		t.Fatalf("got %q, want node 3 alone, once", got)
	}

	// before the steps have ended, nothing counts here
	sr.stepsEnded = time.Time{}
	if got := sr.stoppedByItself(rounds); len(got) != 0 {
		t.Fatalf("got %q with no end of the steps, want nothing", got)
	}
}
