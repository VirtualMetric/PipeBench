package runner

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

// These actions keep one part of a store cluster from working for minutes. A
// restart of the message queue drops every client of the replica, so
// max_queue_restarts limits how often one may happen.

// cutFollower cuts one replica off from the leader, both ways, for
// outage_seconds. Every other replica still reaches both, so the replica set
// has a leader the whole time, and the replica that is cut off cannot hear it.
func (run *ssRun) cutFollower() {
	leader, ok := run.oneLeader()
	if !ok {
		return
	}
	order := followersFirst(run.replicas, run.running, []int{leader})
	if len(order) < 3 {
		run.fail("cutting a follower off from the leader needs three running replicas, and %d run", len(order))
		return
	}
	lead, victim := run.replica(leader), run.replica(order[0])
	fmt.Printf("  cutting %s off from %s (the leader) for %ds; every other link stays…\n", victim.Service, lead.Service, run.ss.OutageOrDefault())
	run.measures["victim"] = map[string]any{"replica": victim.Service, "leader": false, "how": "cut off from the leader"}
	from, to, ok := run.linkOutage("cutting the follower off", splitCuts(lead.Container, []string{victim.Container}))
	if !ok {
		return
	}
	run.recoverAfterOutage(from, to, victim.Container)
}

// starveLeader leaves the leader's container starve_cpus of a CPU for
// outage_seconds, and then gives it its own limit back.
func (run *ssRun) starveLeader() {
	leader, ok := run.oneLeader()
	if !ok {
		return
	}
	rep := run.replica(leader)
	own, err := containerCPUs(rep.Container)
	if err != nil {
		run.fail("reading the CPU limit of %s: %v", rep.Service, err)
		return
	}
	fmt.Printf("  leaving %s (the leader) %s of a CPU for %ds…\n", rep.Service, run.ss.StarveCPUs, run.ss.OutageOrDefault())
	run.measures["victim"] = map[string]any{"replica": rep.Service, "leader": true, "how": "starved of CPU"}
	from, to, ok := run.outage("starving the leader of CPU",
		func() error { return setContainerCPUs(run.r.ctx, rep.Container, run.ss.StarveCPUs) },
		func(ctx context.Context) error { return setContainerCPUs(ctx, rep.Container, own) })
	if !ok {
		return
	}
	run.recoverAfterOutage(from, to, rep.Container)
	run.checkLeadMoved(from, to, rep)
}

// containerCPUs returns a container's CPU limit as docker update takes it.
// Docker gives a container without a limit 0, and docker update does not take
// a limit away, so such a container cannot be starved and given its CPUs back.
func containerCPUs(container string) (string, error) {
	out, err := exec.Command("docker", "inspect", "-f", "{{.HostConfig.NanoCpus}}", container).Output()
	if err != nil {
		return "", fmt.Errorf("docker inspect %s: %w", container, err)
	}
	return cpusOf(strings.TrimSpace(string(out)))
}

// cpusOf turns Docker's billionths of a CPU into a number of CPUs.
func cpusOf(nano string) (string, error) {
	n, err := strconv.ParseInt(nano, 10, 64)
	if err != nil {
		return "", fmt.Errorf("the CPU limit %q is not a number", nano)
	}
	if n <= 0 {
		return "", fmt.Errorf("the container has no CPU limit; give the case a subject_cpu_limit")
	}
	return strconv.FormatFloat(float64(n)/1e9, 'f', -1, 64), nil
}

func setContainerCPUs(ctx context.Context, container, cpus string) error {
	if out, err := exec.CommandContext(ctx, "docker", "update", "--cpus", cpus, container).CombinedOutput(); err != nil {
		return fmt.Errorf("docker update --cpus %s %s: %w: %s", cpus, container, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// silenceLine is what a director built with fault points logs when the switch
// of silence_leader changes, followed by the switch's new value.
const silenceLine = "faultpoint: the meta leader leaves requests unanswered: "

// silenceLeader makes the leader leave the requests to its queue unanswered
// for outage_seconds. The leader's heartbeats go on, so the other replicas see
// a leader that works. The switch is a file in the leader's container, which
// only a director built with fault points reads.
func (run *ssRun) silenceLeader() {
	leader, ok := run.oneLeader()
	if !ok {
		return
	}
	rep := run.replica(leader)
	fmt.Printf("  %s (the leader) leaves the requests of %s unanswered for %ds…\n", rep.Service, run.ss.Silence, run.ss.OutageOrDefault())
	run.measures["victim"] = map[string]any{"replica": rep.Service, "leader": true, "how": "silent to " + run.ss.Silence}
	from, to, ok := run.outage("silencing the leader",
		func() error { return run.setSilence(run.r.ctx, rep, run.ss.Silence) },
		func(ctx context.Context) error { return run.setSilence(ctx, rep, "off") })
	if !ok {
		return
	}
	run.recoverAfterOutage(from, to, rep.Container)
	run.checkLeadMoved(from, to, rep)
}

// setSilence writes the switch, and waits until the director says that it took
// it. A director without fault points never does.
func (run *ssRun) setSilence(ctx context.Context, rep ssReplica, value string) error {
	script := `test -n "$VMETRIC_FAULT_SILENCE" || { echo "VMETRIC_FAULT_SILENCE is not set" >&2; exit 1; }; printf %s "$1" > "$VMETRIC_FAULT_SILENCE"`
	since := time.Now().Add(run.daemonSkew()).Add(-time.Second)
	if out, err := exec.CommandContext(ctx, "docker", "exec", rep.Container, "sh", "-c", script, "sh", value).CombinedOutput(); err != nil {
		return fmt.Errorf("writing the switch in %s: %w: %s", rep.Service, err, strings.TrimSpace(string(out)))
	}
	for deadline := time.Now().Add(15 * time.Second); ; {
		if err := run.book.refresh(rep.Container); err != nil {
			return fmt.Errorf("reading the log of %s: %w", rep.Service, err)
		}
		if silenceTaken(run.book.all(rep.Container), value, since) {
			return nil
		}
		if time.Now().After(deadline) || sleepCtx(ctx, time.Second) != nil {
			return fmt.Errorf("%s did not log %q after the switch was set: is it a build with fault points?", rep.Service, silenceLine+value)
		}
	}
}

// silenceTaken reports whether the director logged since since that it took
// the switch's value.
func silenceTaken(lines []ssLine, value string, since time.Time) bool {
	return slices.ContainsFunc(lines, func(l ssLine) bool {
		return !l.At.Before(since) && strings.Contains(l.Text, silenceLine+value)
	})
}

// checkLeadMoved keeps how long after the start of the outage another replica
// led, and fails the run when that took longer than max_lead_move_seconds.
func (run *ssRun) checkLeadMoved(from, to time.Time, victim ssReplica) {
	skew := run.daemonSkew()
	from, to = from.Add(skew), to.Add(skew)
	moved := time.Duration(-1)
	if at := run.firstAfter(ssLeaderUp, 0, from, victim.Container); !at.IsZero() && at.Before(to) {
		moved = at.Sub(from)
		run.measures["lead_moved_seconds"] = moved.Seconds()
	}
	if why := leadMoveProblem(victim.Service, moved, run.ss.MaxLeadMoveSeconds); why != "" {
		run.fail("%s", why)
	}
}

// leadMoveProblem says what is wrong with a lead that moved away from service
// after moved, or never when moved is negative, against a limit in seconds. A
// limit of 0 judges nothing.
func leadMoveProblem(service string, moved time.Duration, limit float64) string {
	switch {
	case limit <= 0 || moved >= 0 && moved.Seconds() <= limit:
		return ""
	case moved < 0:
		return fmt.Sprintf("no other replica led while %s was unusable, want one within max_lead_move_seconds %g", service, limit)
	}
	return fmt.Sprintf("another replica led %.1fs after %s became unusable, want max_lead_move_seconds %g", moved.Seconds(), service, limit)
}

// replaceAndGrow replaces the leader with a new container on an empty disk,
// and then starts the standby replicas one after the other. It waits
// step_pause_seconds after each step. Each new replica must join, and the set
// must settle with every stream's copies current before the next step.
func (run *ssRun) replaceAndGrow() {
	order := run.steps.order()
	if len(order) == 0 {
		run.fail("no replica runs, so none can be replaced")
		return
	}
	pause := func() bool {
		return sleepCtx(run.r.ctx, time.Duration(run.ss.StepPauseSeconds)*time.Second) == nil
	}
	if !run.replaceOneInTurn(order[len(order)-1], "stop", map[string]float64{}) || !pause() {
		return
	}
	joins := map[string]float64{}
	run.measures["grow_join_seconds"] = joins
	for n := run.ss.Replicas + 1; n <= run.ss.Replicas+run.ss.Standby; n++ {
		rep := run.replica(n)
		fmt.Printf("  scaling out: starting %s…\n", rep.Service)
		if err := run.orch.RestartServices(rep.Service); err != nil {
			run.fail("starting %s: %v", rep.Service, err)
			return
		}
		run.markStarted(n)
		since := containerStartedAt(rep.Container, time.Now())
		at, ok := run.waitReady(n, since, earliest(time.Now().Add(run.replicaWarmup()), run.deadline))
		if !ok {
			run.fail("%s did not join after the scale-out: %s", rep.Service, run.readiness(n, since))
			return
		}
		joins[rep.Service] = at.Sub(since).Seconds()
		fmt.Printf("    %s joined after %.1fs\n", rep.Service, at.Sub(since).Seconds())
		settle := func() time.Time {
			return earliest(time.Now().Add(time.Duration(run.ss.SettleOrDefault())*time.Second), run.deadline)
		}
		if !run.checkSettled("after starting "+rep.Service, settle()) {
			return
		}
		if run.waitsForCopies() {
			if _, short := run.waitCopiesCurrent(settle()); len(short) > 0 {
				run.fail("after starting %s: the streams' copies were not current within %ds: %s", rep.Service, run.ss.SettleOrDefault(), strings.Join(short, "; "))
				return
			}
		}
		if !pause() {
			return
		}
	}
	run.checkHealthAll("grown")
}

// watchAfterAction leaves the replicas under load for watch_seconds, and then
// checks that they are still settled and healthy.
func (run *ssRun) watchAfterAction() {
	if run.ss.WatchSeconds <= 0 || len(run.errs) > 0 {
		return
	}
	fmt.Printf("  watching the replicas for %ds…\n", run.ss.WatchSeconds)
	until := earliest(time.Now().Add(time.Duration(run.ss.WatchSeconds)*time.Second), run.deadline)
	if sleepCtx(run.r.ctx, time.Until(until)) != nil {
		return
	}
	run.checkSettled("after the watch", earliest(time.Now().Add(time.Duration(run.ss.SettleOrDefault())*time.Second), run.deadline))
	run.checkHealthAll("watched")
}

// checkQueueRestarts counts how often each replica started its message queue
// again since the action began, and judges the counts by max_queue_restarts.
func (run *ssRun) checkQueueRestarts() {
	if run.actionAt.IsZero() {
		return
	}
	since := run.actionAt.Add(run.daemonSkew())
	counts := map[string]int{}
	for _, rep := range run.replicas {
		if run.ran[rep.N] {
			counts[rep.Service] = queueRestarts(run.events(rep.Container), since)
		}
	}
	run.measures["queue_restarts"] = counts
	fmt.Printf("    queue restarts since the action began: %v\n", counts)
	if run.ss.MaxQueueRestarts == nil {
		return
	}
	for _, why := range queueRestartProblems(counts, *run.ss.MaxQueueRestarts) {
		run.fail("%s", why)
	}
}

// queueRestarts counts the queue restarts in one container's events from since
// on.
func queueRestarts(events []ssEvent, since time.Time) int {
	n := 0
	for _, e := range events {
		if e.Kind == ssQueueRestart && !e.At.Before(since) {
			n++
		}
	}
	return n
}

// queueRestartProblems names the replicas that started their queue again more
// than most times, by service.
func queueRestartProblems(counts map[string]int, most int) []string {
	var problems []string
	for service, n := range counts {
		if n > most {
			problems = append(problems, fmt.Sprintf("%s started its message queue again %s, want max_queue_restarts %d at the most", service, countOf(int64(n), "time"), most))
		}
	}
	slices.Sort(problems)
	return problems
}
