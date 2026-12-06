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
	// rounds, when set, says round by round whether copiesRound reports the
	// stream short, before short does
	rounds []bool
	// stream, when set, is the stream detail that every round reports
	stream string
	run    *ssRun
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
	if f.stream != "" {
		stream = f.stream
	} else if len(f.rounds) > 0 {
		short := f.rounds[0]
		f.rounds = f.rounds[1:]
		if short {
			stream = `{"name":"S","leader":"a","desired_replicas":2,"actual_replicas":1}`
		}
	} else if f.short != 0 {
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
// rolling kill in a mode whose replicas keep copies of the streams waits for the
// set to settle and then for every stream's copies to be current in two rounds
// of reads in a row, before it ends the next replica (VM-9219). When the copies
// are not current within settle_seconds, it ends no other replica.
func TestRollingKillWaitsForTheCopiesBeforeTheNextKill(t *testing.T) {
	steps := &fakeSteps{short: 2}
	run := rollingRun(&config.SharedStateConfig{Mode: config.SharedStateModeStoreCluster, SettleSeconds: 30}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 0 {
		t.Fatalf("the rolling kill failed: %v", run.errs)
	}
	want := "order|end 2 kill|replace 2|settled after killing subject-2|copies|copies|copies|copies|" +
		"end 1 kill|replace 1|settled after killing subject-1|copies|copies|health after"
	if got := strings.Join(steps.calls, "|"); got != want {
		t.Fatalf("the rolling kill did\n%s\nwant\n%s", got, want)
	}

	steps = &fakeSteps{short: -1}
	run = rollingRun(&config.SharedStateConfig{Mode: config.SharedStateModeStoreCluster, SettleSeconds: 1}, steps)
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
	run := rollingRun(&config.SharedStateConfig{Mode: config.SharedStateModeStoreCluster, SettleSeconds: 30, NextOnReadyPort: 15552}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 0 {
		t.Fatalf("the rolling kill failed: %v", run.errs)
	}
	want := "order|end 2 kill|recreate 2|ready 2|end 1 kill|recreate 1|ready 1|" +
		"rejoined 1|rejoined 2|settled after the last replacement|copies|copies|copies|health after"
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
	run = rollingRun(&config.SharedStateConfig{Mode: config.SharedStateModeStoreCluster, SettleSeconds: 1, NextOnReadyPort: 15552}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 1 || !strings.Contains(run.errs[0], "after the rolling action, the streams' copies were not current") {
		t.Fatalf("errs = %q, want the copies that were not current after the last replacement", run.errs)
	}
}

// TestRollingActionInAStateBusWaitsForNoCopies: each replica of a state bus
// keeps its own streams alone, so a rolling action there waits for the set to
// settle, and not for stream copies that no replica would be found leading. A
// case that sets min_copies still gets the wait.
func TestRollingActionInAStateBusWaitsForNoCopies(t *testing.T) {
	steps := &fakeSteps{short: -1}
	run := rollingRun(&config.SharedStateConfig{SettleSeconds: 1}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 0 {
		t.Fatalf("the rolling kill failed: %v", run.errs)
	}
	want := "order|end 2 kill|replace 2|settled after killing subject-2|" +
		"end 1 kill|replace 1|settled after killing subject-1|health after"
	if got := strings.Join(steps.calls, "|"); got != want {
		t.Fatalf("the rolling kill did\n%s\nwant\n%s", got, want)
	}

	steps = &fakeSteps{ready: true, short: -1}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 1, NextOnReadyPort: 15552}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 0 {
		t.Fatalf("the rolling kill on ready failed: %v", run.errs)
	}
	if got := strings.Join(steps.calls, "|"); strings.Contains(got, "copies") {
		t.Fatalf("the rolling kill on ready read the copies in a state bus: %s", got)
	}

	steps = &fakeSteps{short: -1}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 1, MinCopies: 2}, steps)
	run.rollingReplace("kill")
	if len(run.errs) != 1 || !strings.Contains(run.errs[0], "copies were not current") {
		t.Fatalf("errs = %q, want a state-bus case with min_copies to wait for the copies", run.errs)
	}
}

// TestRollingKillWantsTwoRoundsOfCurrentCopiesInARow: one round of reads that
// finds every copy current, between rounds that find a stream short, does not
// end the wait. A leader can call a copy current for a moment while the copy
// is still out of the in-sync set (the audit of virtualmetric-bench #136).
// Within settle_seconds, the wait fails when only the last round found the
// copies current.
func TestRollingKillWantsTwoRoundsOfCurrentCopiesInARow(t *testing.T) {
	steps := &fakeSteps{rounds: []bool{true, false, true, false, false}}
	run := rollingRun(&config.SharedStateConfig{SettleSeconds: 30}, steps)
	if _, short := run.waitCopiesCurrent(time.Now().Add(30 * time.Second)); len(short) != 0 {
		t.Fatalf("the wait ended short: %q", short)
	}
	if got := strings.Count(strings.Join(steps.calls, "|"), "copies"); got != 5 {
		t.Fatalf("the wait read %d rounds, want 5: the one current round between two short ones must not end it", got)
	}

	// the deadline passes during the sleep after the first round, so the second
	// round is the last
	steps = &fakeSteps{rounds: []bool{true, false}, short: -1}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 1}, steps)
	_, short := run.waitCopiesCurrent(time.Now().Add(500 * time.Millisecond))
	if len(short) != 1 || !strings.Contains(short[0], "two rounds in a row") {
		t.Fatalf("short = %q, want the wait to fail on one current round", short)
	}
}

// TestRollingKillHoldsTheStreamsToMinCopies: a rolling action's wait for the
// copies holds every stream to shared_state.min_copies, as wait_copies holds it
// to its min_copies (VM-9219). A stream that wants one copy, with that one
// current, is short of a floor of 2.
func TestRollingKillHoldsTheStreamsToMinCopies(t *testing.T) {
	one := `{"name":"S","leader":"a","desired_replicas":1,"actual_replicas":1}`
	run := rollingRun(&config.SharedStateConfig{SettleSeconds: 1, MinCopies: 2}, &fakeSteps{stream: one})
	_, short := run.waitCopiesCurrent(time.Now().Add(1500 * time.Millisecond))
	if len(short) != 1 || short[0] != "S wants 1 copies, fewer than min_copies 2" {
		t.Fatalf("short = %q, want the stream below the floor", short)
	}
	run = rollingRun(&config.SharedStateConfig{SettleSeconds: 1}, &fakeSteps{stream: one})
	if _, short := run.waitCopiesCurrent(time.Now().Add(5 * time.Second)); len(short) != 0 {
		t.Fatalf("without min_copies, the wait ended short: %q", short)
	}
}

// TestAskAgainAsksUntilTheAnswerOrTheDeadline: a check that waits for /health
// asks again until the answer is the one it wants or the deadline passes. A
// zero deadline asks once.
func TestAskAgainAsksUntilTheAnswerOrTheDeadline(t *testing.T) {
	calls := 0
	askAgain(context.Background(), time.Time{}, time.Millisecond, func() bool { calls++; return false })
	if calls != 1 {
		t.Fatalf("a zero deadline asked %d times, want once", calls)
	}

	calls = 0
	askAgain(context.Background(), time.Now().Add(time.Minute), time.Millisecond, func() bool { calls++; return calls == 3 })
	if calls != 3 {
		t.Fatalf("asked %d times, want 3: it stops at the first wanted answer", calls)
	}

	calls = 0
	start := time.Now()
	askAgain(context.Background(), time.Now().Add(50*time.Millisecond), 10*time.Millisecond, func() bool { calls++; return false })
	if calls < 2 || time.Since(start) > 5*time.Second {
		t.Fatalf("asked %d times in %s, want it to ask again until the deadline and then stop", calls, time.Since(start))
	}
}
