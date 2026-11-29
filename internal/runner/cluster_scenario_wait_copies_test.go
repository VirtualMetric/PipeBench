package runner

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// copiesNode is a running, healthy member of a cluster of three that leads the streams in copies.
func copiesNode(n int, copies map[string]streamCopies) nodeHealth {
	return nodeHealth{
		Node: n, Name: strconv.Itoa(n), State: "running", Reachable: true, Phase: "running", VMMQ: "ok",
		Clustered: true, MetaLeader: "1", ExpectedCopies: 3, Copies: copies,
	}
}

// twoCopiesEach is a round of a cluster of three in which each node leads its own intake
// partition, with both of the 2 copies that the partition wants, current. It is complete for
// copies: wanted, and short for the default, which wants a copy on each of the three members.
func twoCopiesEach() healthRound {
	r := healthRound{}
	for n := 1; n <= 3; n++ {
		r.Nodes = append(r.Nodes, copiesNode(n, map[string]streamCopies{
			"VM_INTAKE_" + strconv.Itoa(n): {Leader: strconv.Itoa(n), Desired: 2, Actual: 2},
		}))
	}
	return r
}

// feedRounds makes a probe read a new round every 50 ms, as round(i) gives it for the i-th
// read, until the test ends.
func feedRounds(t *testing.T, round func(i int) healthRound) *clusterProbe {
	t.Helper()
	p := &clusterProbe{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			r := round(i)
			r.At = time.Now()
			p.mu.Lock()
			p.rounds = append(p.rounds, r)
			p.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return p
}

func copiesRun(p *clusterProbe) *scenarioRun {
	sr := &scenarioRun{
		ctx: context.Background(), probe: p, containers: []string{"node-1", "node-2", "node-3"},
		active: map[int]bool{1: true, 2: true, 3: true}, down: map[int]bool{}, disconnected: map[int]bool{},
		measures: map[string]float64{}, counts: map[string]int64{}, links: &linkFaults{},
	}
	// a kill with wait_copy_out reads its node's /health once more before the kill: the newest round's
	sr.victimHealth = func(n int) nodeHealth {
		r, _ := p.latest()
		h, _ := r.node(n)
		return h
	}
	return sr
}

// The wait_copies step waits by the rule its copies asks for, fails with a reason when the
// copies are not there within its time, and does not count a round in which a member is not
// healthy, or a single good round between bad ones, with copies: wanted (PipeBench #100's
// audit: each of these mutations of the step passed every test).
func TestTheWaitCopiesStepWaitsForWhatItsCopiesAsks(t *testing.T) {
	wait := func(t *testing.T, round func(int) healthRound, st config.ScenarioStep) (bool, string) {
		t.Helper()
		sr := copiesRun(feedRounds(t, round))
		ok, detail, err := sr.doStep(0, st, &scenarioStepReport{})
		if err != nil {
			t.Fatal(err)
		}
		return ok, detail
	}
	all := func(int) healthRound { return twoCopiesEach() }

	if ok, detail := wait(t, all, config.ScenarioStep{Do: "wait_copies", Copies: config.StepCopiesWanted, MinCopies: 2, Within: "5s"}); !ok {
		t.Fatalf("wait_copies with copies: wanted failed on a round with both copies of every stream: %s", detail)
	}
	if ok, detail := wait(t, all, config.ScenarioStep{Do: "wait_copies", Within: "1200ms"}); ok {
		t.Fatalf("wait_copies without copies passed on a cluster of three that keeps 2 copies: %s", detail)
	}

	outOfSet := func(int) healthRound {
		r := twoCopiesEach()
		r.Nodes[1].Copies["VM_INTAKE_2"] = streamCopies{Leader: "2", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"3"}}
		return r
	}
	ok, detail := wait(t, outOfSet, config.ScenarioStep{Do: "wait_copies", Copies: config.StepCopiesWanted, Within: "1200ms"})
	if ok {
		t.Fatal("wait_copies passed while a copy was out of the in-sync set")
	}
	if !strings.Contains(detail, "within 1.2s") || !strings.Contains(detail, "VM_INTAKE_2 (n2 leads it: 2 of 2 copies, not current: 3, lag 0)") {
		t.Fatalf("detail %q does not name the stream whose copy is not current", detail)
	}

	unhealthy := func(int) healthRound {
		r := twoCopiesEach()
		r.Nodes[2].Phase = "starting"
		return r
	}
	if ok, detail := wait(t, unhealthy, config.ScenarioStep{Do: "wait_copies", Copies: config.StepCopiesWanted, Within: "1200ms"}); ok {
		t.Fatalf("wait_copies passed while a member was still starting: %s", detail)
	}
}

// twiceInARow holds once two rounds in a row satisfy ok: the same round read again counts once,
// and a round that fails starts the count again.
func TestTwiceInARow(t *testing.T) {
	good := map[time.Time]bool{}
	ok := twiceInARow(func(r healthRound) bool { return good[r.At] })
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	round := func(s int, isGood bool) healthRound {
		at := t0.Add(time.Duration(s) * time.Second)
		good[at] = isGood
		return healthRound{At: at}
	}
	steps := []struct {
		r    healthRound
		want bool
	}{
		{round(1, true), false},
		{round(1, true), false}, // the same round again
		{round(2, false), false},
		{round(3, true), false},
		{round(4, true), true},
		{round(4, true), true},
		{round(5, false), false},
		{round(6, true), false},
	}
	for i, s := range steps {
		if got := ok(s.r); got != s.want {
			t.Fatalf("read %d (round at %s): %v, want %v", i, s.r.At.Format("15:04:05"), got, s.want)
		}
	}
}

// With copies: wanted, the wait needs two rounds in a row: a single good round between bad ones
// does not end it. The probe holds each round for 600 ms, and the wait reads the newest round
// twice a second, so it reads the good round at least once.
func TestTheWaitForWantedCopiesNeedsTwoRoundsInARow(t *testing.T) {
	bad := func() healthRound {
		r := twoCopiesEach()
		r.Nodes[0].Copies["VM_INTAKE_1"] = streamCopies{Leader: "1", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"2"}}
		return r
	}
	p := &clusterProbe{}
	sr := copiesRun(p)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, r := range []healthRound{bad(), twoCopiesEach(), bad()} {
			r.At = time.Now()
			p.mu.Lock()
			p.rounds = append(p.rounds, r)
			p.mu.Unlock()
			time.Sleep(600 * time.Millisecond)
		}
	}()
	st := config.ScenarioStep{Do: "wait_copies", Copies: config.StepCopiesWanted}
	_, ok, err := sr.waitCopies(st, time.Time{}, 2400*time.Millisecond)
	<-done
	if err != nil || ok {
		t.Fatalf("one good round between bad ones ended the wait (ok %v, err %v)", ok, err)
	}
}

// A rolling_restart with wait_copies waits by the rule its copies asks for, after each node, and
// fails with the reason when the copies don't come back.
func TestTheRollingRestartWaitsForWhatItsCopiesAsks(t *testing.T) {
	origCmd := dockerCmd
	dockerCmd = func(context.Context, time.Duration, ...string) error { return nil }
	t.Cleanup(func() { dockerCmd = origCmd })

	sr := copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
	st := config.ScenarioStep{Do: "rolling_restart", WaitCopies: true, Copies: config.StepCopiesWanted, MinCopies: 2, Within: "5s"}
	if ok, detail, err := sr.doStep(0, st, &scenarioStepReport{}); err != nil || !ok {
		t.Fatalf("a rolling restart with copies: wanted failed with both copies of every stream: %v %s", err, detail)
	}

	sr = copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
	st = config.ScenarioStep{Do: "rolling_restart", WaitCopies: true, Within: "1200ms"}
	ok, detail, err := sr.doStep(0, st, &scenarioStepReport{})
	if err != nil || ok {
		t.Fatalf("a rolling restart without copies passed on a cluster of three that keeps 2 copies: %v %s", err, detail)
	}
	if !strings.Contains(detail, "did not have all their copies back within 1.2s") {
		t.Fatalf("detail %q does not say that the copies did not come back", detail)
	}
}
