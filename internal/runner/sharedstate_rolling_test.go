package runner

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// fakeSteps does a rolling action's steps in the test's place, and records
// them in order.
type fakeSteps struct {
	calls []string
	// ready is what probeReady answers
	ready bool
	// short is how many rounds of copiesRound report a stream short before the
	// copies are current; -1 for every round
	short int
	run   *ssRun
}

func (f *fakeSteps) note(format string, args ...any) {
	f.calls = append(f.calls, fmt.Sprintf(format, args...))
}

func (f *fakeSteps) order() []int {
	f.note("order")
	return []int{2, 1}
}

func (f *fakeSteps) end(n int, how, _ string, _ map[string]float64) bool {
	f.note("end %d %s", n, how)
	f.run.running[n] = false
	return true
}

func (f *fakeSteps) replace(n int) bool {
	f.note("replace %d", n)
	f.run.running[n] = true
	return true
}

func (f *fakeSteps) recreate(n int) (time.Time, error) {
	f.note("recreate %d", n)
	f.run.running[n] = true
	return time.Now(), nil
}

func (f *fakeSteps) probeReady(n int, _ time.Time) (time.Time, bool) {
	f.note("ready %d", n)
	return time.Now(), f.ready
}

func (f *fakeSteps) atReady(int, time.Time) {}

func (f *fakeSteps) rejoined(n int, _ time.Time) (bool, string) {
	f.note("rejoined %d", n)
	return true, ""
}

func (f *fakeSteps) settled(what string, _ time.Time) bool {
	f.note("settled %s", what)
	return true
}

func (f *fakeSteps) copiesRound() []copiesAnswer {
	f.note("copies")
	stream := `{"name":"S","leader":"a","desired_replicas":2,"actual_replicas":2}`
	if f.short != 0 {
		if f.short > 0 {
			f.short--
		}
		stream = `{"name":"S","leader":"a","desired_replicas":2,"actual_replicas":1}`
	}
	return []copiesAnswer{{replica: "subject-1", member: "a", health: healthOfStreams("a", stream)}}
}

func (f *fakeSteps) healthAll(label string) { f.note("health %s", label) }

// rollingRun is a run of two replicas whose rolling steps the test does.
func rollingRun(ss *config.SharedStateConfig, steps *fakeSteps) *ssRun {
	run := &ssRun{
		r:        &Runner{ctx: context.Background()},
		tc:       &config.TestCase{},
		ss:       ss,
		running:  map[int]bool{1: true, 2: true},
		measures: map[string]any{},
		deadline: time.Now().Add(time.Minute),
		replicas: []ssReplica{{N: 1, Service: "subject-1"}, {N: 2, Service: "subject-2"}},
		steps:    steps,
	}
	steps.run = run
	return run
}

// TestRollingKillWaitsForTheCopiesBeforeTheNextKill: after each replacement, a
// rolling kill waits for the set to settle and then for every stream's copies
// to be current, before it ends the next replica (VM-9219). When the copies are
// not current within settle_seconds, it ends no other replica.
func TestRollingKillWaitsForTheCopiesBeforeTheNextKill(t *testing.T) {
	steps := &fakeSteps{short: 2}
	run := rollingRun(&config.SharedStateConfig{SettleSeconds: 30}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 0 {
		t.Fatalf("the rolling kill failed: %v", run.errs)
	}
	want := "order|end 2 kill|replace 2|settled after killing subject-2|copies|copies|copies|" +
		"end 1 kill|replace 1|settled after killing subject-1|copies|health after"
	if got := strings.Join(steps.calls, "|"); got != want {
		t.Fatalf("the rolling kill did\n%s\nwant\n%s", got, want)
	}

	steps = &fakeSteps{short: -1}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 1}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 1 || !strings.Contains(run.errs[0], "S has 1 current copies of 2") {
		t.Fatalf("errs = %q, want the stream that stayed short", run.errs)
	}
	if got := strings.Join(steps.calls, "|"); strings.Contains(got, "end 1") {
		t.Fatalf("the rolling kill ended the next replica while a stream was short: %s", got)
	}
}

// TestRollingKillOnReadyWaitsForReadyThenSettlesOnce: with next_on_ready_port, a
// rolling kill ends the next replica as soon as the new one answers ready, and
// only then, and settles once after the last replacement: every replica
// rejoined, the set settled, and every stream's copies current.
func TestRollingKillOnReadyWaitsForReadyThenSettlesOnce(t *testing.T) {
	steps := &fakeSteps{ready: true, short: 1}
	run := rollingRun(&config.SharedStateConfig{SettleSeconds: 30, NextOnReadyPort: 15552}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 0 {
		t.Fatalf("the rolling kill failed: %v", run.errs)
	}
	want := "order|end 2 kill|recreate 2|ready 2|end 1 kill|recreate 1|ready 1|" +
		"rejoined 1|rejoined 2|settled after the last replacement|copies|copies|health after"
	if got := strings.Join(steps.calls, "|"); got != want {
		t.Fatalf("the rolling kill did\n%s\nwant\n%s", got, want)
	}

	steps = &fakeSteps{ready: false}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 30, NextOnReadyPort: 15552}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 1 || !strings.Contains(run.errs[0], "did not answer ready on port 15552") {
		t.Fatalf("errs = %q, want the replica that never answered ready", run.errs)
	}
	if got := strings.Join(steps.calls, "|"); got != "order|end 2 kill|recreate 2|ready 2" {
		t.Fatalf("a replacement that never answered ready must end the action, it did %s", got)
	}

	steps = &fakeSteps{ready: true, short: -1}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 1, NextOnReadyPort: 15552}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 1 || !strings.Contains(run.errs[0], "after the rolling action, the streams' copies were not current") {
		t.Fatalf("errs = %q, want the copies that were not current after the last replacement", run.errs)
	}
}
