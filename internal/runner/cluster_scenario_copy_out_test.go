package runner

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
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

// killWaiting runs a kill of node 2 with wait_copy_out of within, and fails the test unless the
// step itself succeeded. It returns the step's detail.
func killWaiting(t *testing.T, sr *scenarioRun, within string) string {
	t.Helper()
	ok, detail, err := sr.doStep(0, config.ScenarioStep{Do: "kill", Node: "2", WaitCopyOut: within, Record: "copy_out_2"}, &scenarioStepReport{})
	if err != nil || !ok {
		t.Fatalf("the kill failed: %v %s", err, detail)
	}
	return detail
}

// A kill with wait_copy_out waits for a stream that the node leads to lose its other copy from
// the in-sync set, and kills at that moment (VM-9219). The run counts the kill and the find, and
// records how long the wait took.
func TestAKillWithWaitCopyOutKillsWhenTheOtherCopyLeavesTheSet(t *testing.T) {
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, copyOut(2, "3"))))
	start := time.Now()
	detail := killWaiting(t, sr, "5s")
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

// A kill with wait_copy_out counts no find when the state never comes as one failure, and kills
// at the end of the wait (VM-9219): here a copy that was never current in the wait, as one still
// catching up after its member started again, and a copy that leaves the set while a link fault
// is in force. The rounds' own rules are pinned one by one below.
func TestAKillWithWaitCopyOutCountsOnlyACopyThatLeftTheSetUnderLoad(t *testing.T) {
	for _, c := range []struct {
		name   string
		rounds func(int) healthRound
		prep   func(sr *scenarioRun)
	}{
		{"a copy that was never current", copyOutRounds(0, copyOut(2, "3")), nil},
		{"a link fault in force", copyOutRounds(1500*time.Millisecond, copyOut(2, "3")), func(sr *scenarioRun) {
			sr.links.faults = map[linkKey]linkFault{{"node-2", "node-3"}: {Cut: true}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			sent := killsSent(t)
			sr := copiesRun(feedRounds(t, c.rounds))
			if c.prep != nil {
				c.prep(sr)
			}
			detail := killWaiting(t, sr, "3s")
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

// A round can be seconds old when the wait acts on it, so the kill reads its node's /health once
// more, and kills only if the stream is still out there (VM-9219). Otherwise it goes on waiting,
// and finds the state again later, or kills at the end of the wait.
func TestAKillWithWaitCopyOutKillsOnlyIfItsNodeStillSaysSo(t *testing.T) {
	current := nodeHealth{Node: 2, Name: "2", Reachable: true, Copies: map[string]streamCopies{
		"VM_INTAKE_2": {Leader: "2", Desired: 2, Actual: 2},
	}}
	out := nodeHealth{Node: 2, Name: "2", Reachable: true, Copies: map[string]streamCopies{
		"VM_INTAKE_2": {Leader: "2", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"3"}},
	}}
	// out from 1.5 s to 2 s, then from 4 s on. The node says current at the first find, so the
	// second one kills
	var begun time.Time
	rounds := func(int) healthRound {
		if begun.IsZero() {
			begun = time.Now()
		}
		r := twoCopiesEach()
		if el := time.Since(begun); (el >= 1500*time.Millisecond && el < 2000*time.Millisecond) || el >= 4000*time.Millisecond {
			copyOut(2, "3")(&r)
		}
		return r
	}
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, rounds))
	reads := 0
	sr.victimHealth = func(int) nodeHealth {
		reads++
		if reads == 1 {
			return current
		}
		return out
	}
	start := time.Now()
	detail := killWaiting(t, sr, "8s")
	if !strings.Contains(detail, "when stream VM_INTAKE_2 had no current copy but its own") {
		t.Fatalf("detail %q, want the second find to kill", detail)
	}
	if reads != 2 || len(sent()) != 1 || sent()[0].Sub(start) < 3900*time.Millisecond {
		t.Fatalf("%d reads of the node, kills %v; want 2 reads and the kill once the copy left the set again, 4 s in", reads, sent())
	}

	// a node that never says so again is killed at the end of the wait, with no find
	sent = killsSent(t)
	sr = copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, copyOut(2, "3"))))
	sr.victimHealth = func(int) nodeHealth { return current }
	detail = killWaiting(t, sr, "3s")
	if !strings.Contains(detail, "after 3s, in which no stream it leads") || sr.copyOutFound != 0 || len(sent()) != 1 {
		t.Fatalf("detail %q, %d finds, kills %v; want the kill at the end of the wait and no find", detail, sr.copyOutFound, sent())
	}
}

// A kill with wait_copy_out reads only the rounds that began after the wait did (VM-9219): a
// round from before it says nothing of what the copies did during the wait.
func TestAKillWithWaitCopyOutReadsOnlyTheRoundsOfItsWait(t *testing.T) {
	killsSent(t)
	p := &clusterProbe{}
	before := twoCopiesEach()
	before.At = time.Now().Add(-time.Second)
	p.rounds = append(p.rounds, before)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	// one current round during the wait, a quarter of a second in, and the copy out half a second
	// later: the wait reads them at about 0.5 s and 1 s, after the round from before it
	go func() {
		defer close(done)
		for i, gap := range []time.Duration{250 * time.Millisecond, 500 * time.Millisecond} {
			select {
			case <-ctx.Done():
				return
			case <-time.After(gap):
			}
			r := twoCopiesEach()
			if i == 1 {
				copyOut(2, "3")(&r)
			}
			r.At = time.Now()
			p.mu.Lock()
			p.rounds = append(p.rounds, r)
			p.mu.Unlock()
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	sr := copiesRun(p)
	detail := killWaiting(t, sr, "2s")
	if sr.copyOutFound != 0 {
		t.Fatalf("the round from before the wait counted towards the find: %s", detail)
	}
}

// The wait counts a stream as current only after two rounds in a row that count, each read once,
// and a round that does not count, or that finds the stream anything but current, starts it again
// (copyOutWatch, VM-9219). A leader can call a copy current for a moment while it is still out of
// the in-sync set, and a member that restarted by itself can hold a copy that is still catching up.
func TestTheCopyOutWatchWantsTwoCurrentRoundsInARow(t *testing.T) {
	cur := copyOutState{counts: true, current: []string{"S"}}
	out := copyOutState{counts: true, outs: []copyOutStream{{name: "S", peers: []string{"3"}}}}
	none := copyOutState{}
	behind := copyOutState{counts: true}
	for _, c := range []struct {
		name   string
		rounds []copyOutState
		again  []bool // whether each round was read before
		found  bool
	}{
		{"two current rounds, then out", []copyOutState{cur, cur, out}, nil, true},
		{"one current round, then out", []copyOutState{cur, out}, nil, false},
		{"a round read twice counts once", []copyOutState{cur, cur, out}, []bool{false, true, false}, false},
		{"a round that does not count starts it again", []copyOutState{cur, cur, none, cur, out}, nil, false},
		{"a round that finds the stream short starts it again", []copyOutState{cur, cur, behind, cur, out}, nil, false},
		{"current again after a break", []copyOutState{cur, none, cur, cur, out}, nil, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := &copyOutWatch{}
			at := time.Now()
			found := false
			for i, st := range c.rounds {
				if c.again == nil || !c.again[i] {
					at = at.Add(time.Second)
				}
				if w.again(at) {
					continue
				}
				if w.see(st) {
					found = true
					break
				}
			}
			if found != c.found {
				t.Fatalf("found %v, want %v", found, c.found)
			}
		})
	}
}

// A round counts towards a find only while the kill would be one failure (copyOutRound,
// VM-9219): every member runs and is healthy, none says that a member is behind, and no step's
// fault is in force. The audit of PipeBench #105 found a copy counted out under a link fault.
func TestACopyOutRoundCountsOnlyWhileNothingElseIsWrong(t *testing.T) {
	for _, c := range []struct {
		name   string
		edit   func(sr *scenarioRun, r *healthRound)
		counts bool
	}{
		{"every member up and healthy", func(*scenarioRun, *healthRound) {}, true},
		{"a member says a member is behind", func(_ *scenarioRun, r *healthRound) { r.Nodes[0].MembersBehind = []string{"3"} }, false},
		{"a member does not answer", func(_ *scenarioRun, r *healthRound) { r.Nodes[2].Reachable = false }, false},
		{"a member a step took down", func(sr *scenarioRun, _ *healthRound) { sr.down[3] = true }, false},
		{"a member a step cut off", func(sr *scenarioRun, _ *healthRound) { sr.disconnected[3] = true }, false},
		{"a link fault", func(sr *scenarioRun, _ *healthRound) {
			sr.links.faults = map[linkKey]linkFault{{"node-2", "node-3"}: {LossPct: 20}}
		}, false},
		{"a slowed disk", func(sr *scenarioRun, _ *healthRound) { sr.slowed = map[int]diskLimit{3: {}} }, false},
		{"a full disk", func(sr *scenarioRun, _ *healthRound) { sr.filled = map[int]bool{3: true} }, false},
		{"the witness down", func(sr *scenarioRun, _ *healthRound) { sr.inject("the witness is down", time.Time{}) }, false},
		{"a receiver that refuses", func(sr *scenarioRun, _ *healthRound) {
			sr.inject("the receiver refuses", time.Now().Add(time.Minute))
		}, false},
		{"a receiver whose refusal has ended", func(sr *scenarioRun, _ *healthRound) {
			sr.inject("the receiver refuses", time.Now().Add(-time.Second))
		}, true},
		{"the witness up again", func(sr *scenarioRun, _ *healthRound) {
			sr.inject("the witness is down", time.Time{})
			sr.endInjected("the witness is down")
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			sr := copiesRun(&clusterProbe{})
			r := twoCopiesEach()
			r.At = time.Now()
			copyOut(2, "3")(&r)
			c.edit(sr, &r)
			st := sr.copyOutRound(r, 2)
			if st.counts != c.counts {
				t.Fatalf("the round counts %v, want %v (faults in force: %v)", st.counts, c.counts, sr.faultsInForce(r.At))
			}
			if c.counts && (len(st.outs) != 1 || st.outs[0].name != "VM_INTAKE_2") {
				t.Fatalf("a round that counts did not find node 2's stream out: %+v", st)
			}
		})
	}
}

// A stream counts as out only when its leader alone holds a current copy: every other copy listed
// as offline or not current, and in a stream of 3 copies or more with no lag, which is a copy out
// of the in-sync set rather than one far behind (leaderAloneCurrent, VM-9219).
func TestACopyOutRoundFindsOnlyACopyOutOfTheSet(t *testing.T) {
	for _, c := range []struct {
		name         string
		s            streamCopies
		current, out bool
	}{
		{"2 copies, both current", streamCopies{Leader: "2", Desired: 2, Actual: 2}, true, false},
		{"2 copies, the other listed", streamCopies{Leader: "2", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"3"}}, false, true},
		{"3 copies, both others listed with no lag", streamCopies{Leader: "2", Desired: 3, Actual: 3, Offline: 2, OfflinePeers: []string{"1", "3"}}, false, true},
		{"3 copies, both others far behind", streamCopies{Leader: "2", Desired: 3, Actual: 3, Offline: 2, OfflinePeers: []string{"1", "3"}, MaxLag: 500}, false, false},
		{"3 copies, one of the two others listed", streamCopies{Leader: "2", Desired: 3, Actual: 3, Offline: 1, OfflinePeers: []string{"3"}}, false, false},
		// while the director raises a stream's copies, it can read the old setting beside the new copy
		{"a stream that wants one copy, holding a second that catches up", streamCopies{Leader: "2", Desired: 1, Actual: 2, Offline: 1, OfflinePeers: []string{"3"}}, false, false},
		{"a copy missing, none listed", streamCopies{Leader: "2", Desired: 2, Actual: 1}, false, false},
		{"another node's stream", streamCopies{Leader: "1", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"2"}}, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			sr := copiesRun(&clusterProbe{})
			r := twoCopiesEach()
			r.At = time.Now()
			r.Nodes[1].Copies = map[string]streamCopies{"S": c.s}
			st := sr.copyOutRound(r, 2)
			if !st.counts {
				t.Fatal("the round does not count")
			}
			if got := len(st.current) == 1; got != c.current {
				t.Fatalf("current %v, want %v", st.current, c.current)
			}
			if got := len(st.outs) == 1 && st.outs[0].name == "S"; got != c.out {
				t.Fatalf("out %v, want out %v", st.outs, c.out)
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

// The floor is judged in a run without a generator too, whose data comes from a device the cluster
// collects itself (withoutLoadVerdict). The audit of PipeBench #105 found it judged only with the
// load, so such a run passed whatever its kills found.
func TestTheCopyOutFloorIsJudgedWithoutTheLoad(t *testing.T) {
	ex := config.ScenarioExpect{MinKillsWithCopyOut: 1}
	rep := scenarioReport{Counts: map[string]int64{"kills_waiting_for_copy_out": 6, "kills_with_copy_out": 0}}
	reasons, _ := withoutLoadVerdict(rep, ex, false, nil)
	if len(reasons) != 1 || !strings.Contains(reasons[0], "fewer than min_kills_with_copy_out 1") {
		t.Fatalf("reasons %q, want the floor that the kills missed", reasons)
	}
	rep.Counts["kills_with_copy_out"] = 1
	if reasons, _ := withoutLoadVerdict(rep, ex, false, nil); len(reasons) != 0 {
		t.Fatalf("reasons %q, want none once a kill found it", reasons)
	}
}

// The steps that take the witness, a proxy or a receiver away keep that fault in force until the
// step that ends it, and a refusal until its time is up, so that a kill with wait_copy_out counts
// no round meanwhile (faultsInForce, VM-9219).
func TestTheStepsThatInjectFaultsKeepThemInForce(t *testing.T) {
	killsSent(t)
	toxi := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{}`) }))
	t.Cleanup(toxi.Close)
	refusing := &fakeRefusingReceiver{}
	rc := refusing.start(t, "")
	rc.Container = "bench-receiver"
	sr := copiesRun(&clusterProbe{})
	sr.sc = &config.ScenarioConfig{Witness: "azure", ToxiproxyHostPort: toxi.Listener.Addr().(*net.TCPAddr).Port}
	sr.receivers, sr.recvPort = []scenarioReceiver{rc}, rc.Port
	step := func(st config.ScenarioStep) {
		t.Helper()
		if ok, detail, err := sr.doStep(0, st, &scenarioStepReport{}); err != nil || !ok {
			t.Fatalf("%s: %v %s", st.Do, err, detail)
		}
	}
	inForce := func(want ...string) {
		t.Helper()
		if got := sr.faultsInForce(time.Now()); strings.Join(got, "|") != strings.Join(want, "|") {
			t.Fatalf("faults in force %q, want %q", got, want)
		}
	}
	step(config.ScenarioStep{Do: "witness_down"})
	inForce("the witness is down")
	step(config.ScenarioStep{Do: "witness_up"})
	inForce()
	step(config.ScenarioStep{Do: "proxy_down", Proxy: "store"})
	step(config.ScenarioStep{Do: "proxy_latency", Proxy: "witness", Latency: "200ms"})
	inForce("proxy store is down", "proxy witness adds latency")
	step(config.ScenarioStep{Do: "proxy_up", Proxy: "store"})
	step(config.ScenarioStep{Do: "proxy_latency", Proxy: "witness", Latency: "0s"})
	inForce()
	step(config.ScenarioStep{Do: "receiver_pause"})
	inForce("the receiver is paused")
	step(config.ScenarioStep{Do: "receiver_unpause"})
	inForce()
	step(config.ScenarioStep{Do: "receiver_refuse", For: "300ms"})
	inForce("the receiver refuses")
	time.Sleep(400 * time.Millisecond)
	inForce()
}

// After a re-read of the node finds its stream current again, the wait starts every stream again
// (copyOutWatch.reset): the stream must be found current in two rounds in a row once more before a
// round that finds it out counts. Here the rounds say out from 1.5 s on and never current again,
// and the node says current at the first re-read. Without the reset, the next round, still out,
// counted at once, and the step killed on a find that the node had just contradicted.
func TestAKillWithWaitCopyOutStartsAgainAfterTheNodeSaysCurrent(t *testing.T) {
	current := nodeHealth{Node: 2, Name: "2", Reachable: true, Copies: map[string]streamCopies{
		"VM_INTAKE_2": {Leader: "2", Desired: 2, Actual: 2},
	}}
	out := nodeHealth{Node: 2, Name: "2", Reachable: true, Copies: map[string]streamCopies{
		"VM_INTAKE_2": {Leader: "2", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"3"}},
	}}
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, copyOut(2, "3"))))
	reads := 0
	sr.victimHealth = func(int) nodeHealth {
		reads++
		if reads == 1 {
			return current
		}
		return out
	}
	detail := killWaiting(t, sr, "4s")
	if !strings.Contains(detail, "after 4s, in which no stream it leads") || sr.copyOutFound != 0 || reads != 1 || len(sent()) != 1 {
		t.Fatalf("detail %q, %d finds, %d reads of the node, kills %v; want one read, no find, and the kill at the end of the wait", detail, sr.copyOutFound, reads, sent())
	}
}

// A round names every stream that the node leads with no current copy but its own, and the kill's
// detail names each of them with the copies that its leader listed as out. Before, the round kept the
// first one in name order alone, so a KV bucket that sorted first hid an intake partition that was
// out at the same moment.
func TestAKillWithWaitCopyOutNamesEveryStreamThatIsOut(t *testing.T) {
	kv := func(r *healthRound) {
		r.Nodes[1].Copies["KV_state"] = streamCopies{Leader: r.Nodes[1].Name, Desired: 2, Actual: 2}
	}
	kvOut := func(r *healthRound) {
		copyOut(2, "3")(r)
		r.Nodes[1].Copies["KV_state"] = streamCopies{Leader: r.Nodes[1].Name, Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}}
	}
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, kvOut, kv)))
	sr.victimHealth = func(int) nodeHealth {
		r := twoCopiesEach()
		kvOut(&r)
		return r.Nodes[1]
	}
	detail := killWaiting(t, sr, "8s")
	want := "when streams KV_state, VM_INTAKE_2 had no current copy but their own"
	if !strings.Contains(detail, want) || !strings.Contains(detail, "(the other copies: KV_state: 1; VM_INTAKE_2: 3)") || len(sent()) != 1 {
		t.Fatalf("detail %q, kills %v; want %q and each stream's other copies", detail, sent(), want)
	}
}
