package runner

import (
	"context"
	"fmt"
	"os/exec"
	"time"
)

// rollingSteps are the steps of a rolling action (rollingReplace) that reach
// Docker and the replicas' logs. The run does them itself (dockerSteps). A
// test does them in its place, to check what the action does between them.
type rollingSteps interface {
	// order reads every replica's log and answers the running replicas in
	// the order the action ends them: the followers first, the leaders last.
	order() []int
	// end ends replica n, gracefully (how "stop") or with SIGKILL (how
	// "kill"), and records the end as action. A stop's exit time goes into
	// exits. It reports whether it did all of that.
	end(n int, how, action string, exits map[string]float64) bool
	// replace starts a new container for replica n on an empty disk, and
	// waits until it has rejoined.
	replace(n int) bool
	// recreate starts a new container for replica n on an empty disk, and
	// answers when it started.
	recreate(n int) (time.Time, error)
	// probeReady waits until replica n answers 2xx on /ready of the case's
	// next_on_ready_port, or until deadline, and answers when it first did.
	probeReady(n int, deadline time.Time) (time.Time, bool)
	// atReady notes what each stream had confirmed through replica n when it
	// answered ready at at.
	atReady(n int, at time.Time)
	// rejoined waits until replica n, which runs, has rejoined, or until
	// deadline. It answers why not when it has not.
	rejoined(n int, deadline time.Time) (bool, string)
	// settled waits until the replica set has settled, or until deadline.
	settled(what string, deadline time.Time) bool
	// copiesRound reads the /health of every running replica once.
	copiesRound() []copiesAnswer
	// healthAll checks every running replica's /health, under label.
	healthAll(label string)
}

// dockerSteps are the run's own rolling steps.
type dockerSteps struct{ run *ssRun }

func (d dockerSteps) order() []int {
	run := d.run
	run.refreshAll()
	return followersFirst(run.replicas, run.running, run.leaders(current()))
}

func (d dockerSteps) end(n int, how, action string, exits map[string]float64) bool {
	run := d.run
	rep := run.replica(n)
	// A read that fails here loses nothing: endReplica reads every line
	// since the last one read.
	_ = run.book.refresh(rep.Container)
	if how == "kill" {
		if err := exec.Command("docker", "kill", "-s", "KILL", rep.Container).Run(); err != nil {
			run.fail("docker kill %s: %v", rep.Service, err)
			return false
		}
	} else {
		issued := time.Now()
		if err := exec.Command("docker", "stop", "-t", "30", rep.Container).Run(); err != nil {
			run.fail("docker stop %s: %v", rep.Service, err)
			return false
		}
		exits[rep.Service] = time.Since(issued).Seconds()
		fmt.Printf("    %s exited %.1fs after the stop began\n", rep.Service, exits[rep.Service])
	}
	// The new container takes the old one's log with it.
	return run.endReplica(n, containerFinishedAt(rep.Container, time.Now()), action, how == "stop")
}

func (d dockerSteps) replace(n int) bool { return d.run.replaceAll([]int{n}) }

func (d dockerSteps) recreate(n int) (time.Time, error) {
	run := d.run
	rep := run.replica(n)
	started := time.Now()
	if err := run.orch.RecreateServices(rep.Service); err != nil {
		return time.Time{}, err
	}
	run.markStarted(n)
	return containerStartedAt(rep.Container, started), nil
}

func (d dockerSteps) probeReady(n int, deadline time.Time) (time.Time, bool) {
	run := d.run
	return waitProbeReady(run.r.ctx, run.replica(n).Container, run.ss.NextOnReadyPort, deadline)
}

func (d dockerSteps) atReady(n int, at time.Time) { d.run.countConfirmedAtRejoin(n, at) }

func (d dockerSteps) rejoined(n int, deadline time.Time) (bool, string) {
	run := d.run
	since := containerStartedAt(run.replica(n).Container, run.started)
	if _, ok := run.waitReady(n, since, deadline); !ok {
		return false, run.readiness(n, since)
	}
	return true, ""
}

func (d dockerSteps) settled(what string, deadline time.Time) bool {
	return d.run.checkSettled(what, deadline)
}

func (d dockerSteps) copiesRound() []copiesAnswer { return d.run.copiesRoundNow() }

func (d dockerSteps) healthAll(label string) { d.run.checkHealthAll(label) }

// waitProbeReady asks container for /ready on port, inside the container, until
// it answers 2xx or deadline passes, and returns when it first did.
func waitProbeReady(ctx context.Context, container string, port int, deadline time.Time) (time.Time, bool) {
	url := fmt.Sprintf("http://127.0.0.1:%d/ready", port)
	for {
		if probeOnce(ctx, container, url) {
			return time.Now(), true
		}
		if time.Now().After(deadline) || sleepCtx(ctx, 250*time.Millisecond) != nil {
			return time.Time{}, false
		}
	}
}

// probeOnce asks container for url once, and reports whether it answered 2xx:
// wget exits 0 only on a 2xx.
func probeOnce(ctx context.Context, container, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, dockerExecWait)
	defer cancel()
	return exec.CommandContext(ctx, "docker", "exec", container, "wget", "-qO-", "-T", "2", url).Run() == nil
}
