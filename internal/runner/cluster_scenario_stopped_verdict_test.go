package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
	"github.com/VirtualMetric/PipeBench/internal/orchestrator"
)

// stoppedNodeRun returns a run of three members whose steps have ended through runSteps, whose
// health probe has no round, and whose node 3's container the verdict's own read finds exited.
func stoppedNodeRun(t *testing.T) *scenarioRun {
	t.Helper()
	var count atomic.Int64
	sr := &scenarioRun{
		ctx: context.Background(), r: &Runner{ctx: context.Background()},
		recvPort: settableReceiver(t, &count), probe: &clusterProbe{},
		tc: &config.TestCase{}, sc: &config.ScenarioConfig{},
		containers: []string{"node-1", "node-2", "node-3"},
		active:     map[int]bool{1: true, 2: true, 3: true}, down: map[int]bool{}, disconnected: map[int]bool{},
		counts: map[string]int64{}, measures: map[string]float64{}, links: &linkFaults{},
	}
	if err := sr.runSteps(nil); err != nil {
		t.Fatal(err)
	}
	testContainerStates = func([]string) map[string]string {
		return map[string]string{"node-1": "running", "node-2": "running", "node-3": "exited"}
	}
	t.Cleanup(func() { testContainerStates = nil })
	return sr
}

// Both verdicts, with the load and without it, fail a node that stopped by itself after the steps.
// The verdict reads every container once more: the probe's newest round is a few seconds old by then,
// and here it has none at all, so only that read sees node 3. runSteps notes the end of the steps;
// without that note the check never ran, and without either call it never reached the verdict.
func TestTheVerdictFailsANodeThatStoppedByItself(t *testing.T) {
	const want = "node 3 stopped by itself: its container was exited"
	check := func(t *testing.T, v scenarioVerdict) {
		t.Helper()
		for _, r := range v.reasons {
			if strings.HasPrefix(r, want) {
				if v.passed {
					t.Fatal("the run passed with a node that stopped by itself")
				}
				return
			}
		}
		t.Fatalf("reasons %q, want one that starts %q", v.reasons, want)
	}
	t.Run("with the load", func(t *testing.T) {
		sr := stoppedNodeRun(t)
		_, v := sr.judgeAfterDrain(scenarioReport{Counts: sr.counts}, nil, []receiverResult{{Checked: true}})
		check(t, v)
	})
	t.Run("without the load", func(t *testing.T) {
		sr := stoppedNodeRun(t)
		_, v, err := sr.finishWithoutLoad(scenarioReport{})
		if err != nil {
			t.Fatal(err)
		}
		check(t, v)
	})
}

// A step that brings a node back clears its down mark, so that a stop of that node after the
// steps is caught: start, restart, unpause and a kill with SIGCONT once their Docker command
// worked, a start with image once the node runs a new container of the image, a rolling restart
// once the node is back, and the scale-out half of scale_to once the nodes are started. A step
// whose Docker command failed leaves the mark, so the stop check doesn't blame the node for it. A
// kill with any other signal sets the mark.
func TestAStepThatBringsANodeBackClearsItsDownMark(t *testing.T) {
	var fail atomic.Bool
	origCmd := dockerCmd
	dockerCmd = func(context.Context, time.Duration, ...string) error {
		if fail.Load() {
			return errors.New("docker failed")
		}
		return nil
	}
	t.Cleanup(func() { dockerCmd = origCmd })

	// a kill with SIGCONT wakes a node that SIGSTOP froze
	for _, st := range []config.ScenarioStep{
		{Do: "start", Node: "3"}, {Do: "restart", Node: "3"}, {Do: "unpause", Node: "3"}, {Do: "kill", Signal: "SIGCONT", Node: "3"},
	} {
		do := strings.TrimSpace(st.Do + " " + st.Signal)
		sr := copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
		sr.down[3] = true
		fail.Store(true)
		if ok, _, _ := sr.doStep(0, st, &scenarioStepReport{}); ok || !sr.down[3] {
			t.Fatalf("a %s whose Docker command failed cleared the down mark (ok %v)", do, ok)
		}
		fail.Store(false)
		if ok, detail, err := sr.doStep(0, st, &scenarioStepReport{}); err != nil || !ok || sr.down[3] {
			t.Fatalf("a %s that worked left the down mark: %v %s", do, err, detail)
		}
	}
	// a kill with any other signal sets it
	sr := copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
	if ok, detail, err := sr.doStep(0, config.ScenarioStep{Do: "kill", Signal: "SIGSTOP", Node: "3"}, &scenarioStepReport{}); err != nil || !ok || !sr.down[3] {
		t.Fatalf("a kill SIGSTOP left node 3 not marked down (ok %v): %v %s", ok, err, detail)
	}

	// a start with image clears the mark only once the node runs a new container of that image
	startWithImage(t, &fail)

	sr = copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
	sr.down[3] = true
	if ok, detail, err := sr.doStep(0, config.ScenarioStep{Do: "rolling_restart", Within: "5s"}, &scenarioStepReport{}); err != nil || !ok || sr.down[3] {
		t.Fatalf("a rolling restart left node 3 marked down (ok %v): %v %s", ok, err, detail)
	}

	sr = copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
	sr.orch = startsServices{}
	sr.tmpDir = t.TempDir()
	sr.configSrc = filepath.Join(t.TempDir(), "vmetric.yml")
	if err := os.WriteFile(sr.configSrc, []byte("node: x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sr.size = 2
	sr.down[3] = true
	if ok, detail, err := sr.doStep(0, config.ScenarioStep{Do: "scale_to", Nodes: 3}, &scenarioStepReport{}); err != nil || !ok || sr.down[3] {
		t.Fatalf("a scale-out left node 3 marked down (ok %v): %v %s", ok, err, detail)
	}
}

// startsServices is an orchestrator that starts any service it is asked to. Its other methods are
// not called here.
type startsServices struct{ orchestrator.Orchestrator }

func (startsServices) RestartServices(...string) error { return nil }

func (startsServices) RecreateServiceWithImage(string, string) error { return nil }

// startWithImage checks that a start with image clears node 3's down mark when the node's new
// container runs the image, and keeps it when the new container runs another image. Docker is
// replaced: the node is not running, the image's ID is sha256:new, and every look at the
// container's ID finds a new one. fail makes the new container run another image.
func startWithImage(t *testing.T, fail *atomic.Bool) {
	t.Helper()
	origRunning, origImage, origContainer, origContainerImage, origLogs := containerRunningState, imageFullID, containerID, containerImageID, dockerLogsTimed
	t.Cleanup(func() {
		containerRunningState, imageFullID, containerID, containerImageID, dockerLogsTimed = origRunning, origImage, origContainer, origContainerImage, origLogs
		replacedLogs.reset()
	})
	containerRunningState = func(string) (bool, error) { return false, nil }
	imageFullID = func(context.Context, string) string { return "sha256:new" }
	var ids atomic.Int32
	containerID = func(context.Context, string) string { return fmt.Sprintf("container-%d", ids.Add(1)) }
	containerImageID = func(string) string {
		if fail.Load() {
			return "sha256:other"
		}
		return "sha256:new"
	}
	dockerLogsTimed = func(string) ([]byte, error) { return []byte("the old container's log"), nil }

	sr := copiesRun(feedRounds(t, func(int) healthRound { return twoCopiesEach() }))
	sr.orch = startsServices{}
	sr.tmpDir = t.TempDir()
	sr.sc = &config.ScenarioConfig{}
	sr.nodeImage = map[int]string{}
	sr.down[3] = true
	st := config.ScenarioStep{Do: "start", Node: "3", Image: "director:next"}
	fail.Store(true)
	if ok, detail, _ := sr.doStep(0, st, &scenarioStepReport{}); ok || !sr.down[3] {
		t.Fatalf("a start with image whose new container runs another image cleared the down mark (ok %v): %s", ok, detail)
	}
	fail.Store(false)
	if ok, detail, err := sr.doStep(0, st, &scenarioStepReport{}); err != nil || !ok || sr.down[3] {
		t.Fatalf("a start with image that worked left the down mark (ok %v): %v %s", ok, err, detail)
	}
}

// A kill with wait_copy_out counts a stream that leaves the set although a stream that sorts before
// it was out from the start of the wait. The audit of the first head found a version that judged only
// the first stream in name order passing every test: KV_state, out from the start, was never current
// in the wait, so it hid VM_INTAKE_2, which left the set 1.5 s in.
func TestAStreamThatWasNeverCurrentHidesNoLaterOne(t *testing.T) {
	kvAlwaysOut := func(r *healthRound) {
		r.Nodes[1].Copies["KV_state"] = streamCopies{Leader: r.Nodes[1].Name, Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}}
	}
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, copyOut(2, "3"), kvAlwaysOut)))
	detail := killWaiting(t, sr, "6s")
	if sr.copyOutFound != 1 || !strings.Contains(detail, "when stream VM_INTAKE_2 had no current copy but its own") || len(sent()) != 1 {
		t.Fatalf("detail %q, %d finds, kills %v; want a find for VM_INTAKE_2 alone", detail, sr.copyOutFound, sent())
	}
}

// The re-read of the node just before the kill keeps only the streams that it still shows out,
// led by the node itself. The detail names only those: a stream that the node shows current again
// is not named. And a stream that another node leads by then is not out of this node's set, so a
// read that shows only such streams counts for nothing, and the wait starts again.
func TestTheReReadKeepsOnlyTheStreamsTheNodeStillLeadsOut(t *testing.T) {
	kvToo := func(r *healthRound) {
		copyOut(2, "3")(r)
		r.Nodes[1].Copies["KV_state"] = streamCopies{Leader: r.Nodes[1].Name, Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}}
	}
	kvCurrent := func(r *healthRound) {
		r.Nodes[1].Copies["KV_state"] = streamCopies{Leader: r.Nodes[1].Name, Desired: 2, Actual: 2}
	}

	// the node shows KV_state current again and VM_INTAKE_2 still out: the detail names VM_INTAKE_2
	sent := killsSent(t)
	sr := copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, kvToo, kvCurrent)))
	sr.victimHealth = func(int) nodeHealth {
		r := twoCopiesEach()
		copyOut(2, "3")(&r)
		kvCurrent(&r)
		return r.Nodes[1]
	}
	detail := killWaiting(t, sr, "6s")
	if !strings.Contains(detail, "when stream VM_INTAKE_2 had no current copy but its own") || len(sent()) != 1 {
		t.Fatalf("detail %q, kills %v; want VM_INTAKE_2 alone named", detail, sent())
	}

	// the node shows both out, but node 3 leads them now: no find, and the kill at the end of the wait
	sent = killsSent(t)
	sr = copiesRun(feedRounds(t, copyOutRounds(1500*time.Millisecond, kvToo, kvCurrent)))
	reads := 0
	sr.victimHealth = func(int) nodeHealth {
		reads++
		r := twoCopiesEach()
		kvToo(&r)
		h := r.Nodes[1]
		for name, s := range h.Copies {
			s.Leader = "3"
			h.Copies[name] = s
		}
		return h
	}
	detail = killWaiting(t, sr, "4s")
	if !strings.Contains(detail, "after 4s, in which no stream it leads") || sr.copyOutFound != 0 || reads != 1 || len(sent()) != 1 {
		t.Fatalf("detail %q, %d finds, %d reads, kills %v; want no find after one read that showed another leader", detail, sr.copyOutFound, reads, sent())
	}
}
