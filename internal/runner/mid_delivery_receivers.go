package runner

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
	"github.com/VirtualMetric/PipeBench/internal/orchestrator"
	"github.com/VirtualMetric/PipeBench/internal/results"
)

// A persistence_inflight_crash_correctness case takes one of three actions at
// mid-delivery (config.MidDeliveryConfig.Action): it kills the subject, restarts
// it gracefully, or has one receiver refuse data for a while. With several
// receivers (`receivers:`) the verdict judges each of them on its own
// (judgeReceivers).

// refusalWatch is what the refuse action saw while its receiver refused: whether
// each other receiver held every record before the refusal ended, and how many
// requests the refusing receiver refused.
type refusalWatch struct {
	// receiver is the refusing receiver's id, and until when it refused
	receiver string
	until    time.Time
	// complete holds, for each other receiver, whether it held every record
	// while the refusal lasted, and seen the most it held then
	complete map[string]bool
	seen     map[string]int64
	// refused is how many requests the refusing receiver refused, and
	// refusedErr why that could not be read
	refused    int64
	refusedErr error
}

// inflightAction returns the action a persistence_inflight_crash_correctness
// case takes at mid-delivery. The refuse action fills watch.
func (r *Runner) inflightAction(tc *config.TestCase, expected *int64, watch *refusalWatch) func(orchestrator.Orchestrator) error {
	switch tc.MidDeliveryAction() {
	case config.MidDeliveryRestart:
		grace := tc.MidDeliveryGrace()
		return func(orch orchestrator.Orchestrator) error {
			// A graceful stop: the subject hands on what it holds before it
			// exits, as a director that an operator restarts does
			if err := orch.StopServices(grace, "subject"); err != nil {
				return fmt.Errorf("stopping subject: %w", err)
			}
			if err := orch.RestartServices("subject"); err != nil {
				return fmt.Errorf("restarting subject: %w", err)
			}
			return nil
		}

	case config.MidDeliveryRefuse:
		return func(orch orchestrator.Orchestrator) error {
			return r.refuseFor(orch, tc, *expected, watch)
		}

	default:
		return func(orch orchestrator.Orchestrator) error {
			if err := orch.KillServices("subject"); err != nil {
				return fmt.Errorf("killing subject: %w", err)
			}
			// Settle before the subject restarts and re-lists from its cursor.
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return fmt.Errorf("interrupted: %w", err)
			}
			// --no-deps: only the subject died. A plain `up subject` would also
			// restart an already-completed database-init, whose CREATE DATABASE
			// and seed_sql are not idempotent — the case then fails on
			// `database "bench" already exists` instead of on the thing it
			// tests. Invisible for the s3/azure cases, which have no init.
			if err := orch.RestartServices("subject"); err != nil {
				return fmt.Errorf("restarting subject: %w", err)
			}
			return nil
		}
	}
}

// refuseFor has the case's refusing receiver refuse data for its time, and
// watches the other receivers meanwhile: each one that holds expected records
// before the refusal ends kept receiving while the other destination was down.
// It returns once the refusal is over.
func (r *Runner) refuseFor(orch orchestrator.Orchestrator, tc *config.TestCase, expected int64, watch *refusalWatch) error {
	ports := orch.ReceiverMetricsPorts()
	id := tc.MidDelivery.Receiver
	port, ok := ports[id]
	if !ok {
		return fmt.Errorf("receiver %q of mid_delivery.receiver has no metrics port", id)
	}
	refusing := scenarioReceiver{ID: id, Port: port}
	before, err := refusedSoFar(refusing)
	if err != nil {
		return fmt.Errorf("reading how many requests receiver %q refused: %w", id, err)
	}

	d := tc.MidDeliveryRefusal()
	if err := receiverPost(port, "/refuse?for="+d.String()); err != nil {
		return fmt.Errorf("receiver %q did not start refusing: %w", id, err)
	}
	watch.receiver, watch.until = id, time.Now().Add(d)
	watch.complete, watch.seen = map[string]bool{}, map[string]int64{}
	fmt.Printf("  receiver %s refuses for %s\n", id, d)

	others := make([]string, 0, len(ports))
	for other := range ports {
		if other != id {
			others = append(others, other)
		}
	}
	sort.Strings(others)

	// Poll the other receivers until the refusal ends
	for time.Now().Before(watch.until) {
		for _, other := range others {
			if watch.complete[other] {
				continue
			}
			m, err := r.queryReceiverMetrics(ports[other], 5*time.Second)
			if err != nil {
				continue
			}
			held := heldLines(tc, m)
			watch.seen[other] = max(watch.seen[other], held)
			if held >= expected {
				watch.complete[other] = true
				fmt.Printf("    receiver %s holds all %s records while %s refuses\n", other, formatCount(expected), id)
			}
		}
		wait := min(time.Second, time.Until(watch.until))
		if wait <= 0 {
			break
		}
		if err := sleepCtx(r.ctx, wait); err != nil {
			return fmt.Errorf("interrupted: %w", err)
		}
	}

	ctx, cancel := context.WithTimeout(r.ctx, receiverClient.Timeout)
	defer cancel()
	after, err := refusedSoFarCtx(ctx, refusing)
	if err != nil {
		watch.refusedErr = err
	} else {
		watch.refused = after - before
	}
	fmt.Printf("  receiver %s takes data again (it refused %s requests)\n", id, formatCount(watch.refused))
	return nil
}

// heldLines is how many records a receiver holds: its unique lines when the case
// tracks them, else every line it received.
func heldLines(tc *config.TestCase, m ReceiverMetrics) int64 {
	if tc.TracksUniqueLines() {
		return m.UniqueLines
	}
	return m.LinesReceived
}

// receiverOutcome is how one receiver of a mid-delivery case did.
type receiverOutcome struct {
	ID         string
	Received   int64
	Held       int64
	Duplicates int64
	LossPct    float64
}

// judgeReceivers judges each receiver of a mid-delivery case with several
// receivers on its own: every one must hold expected records, counted by unique
// lines when the case tracks them, unless its correctness.per_receiver entry
// allows loss or limits duplicates. A refusal that refused nothing fails the
// run: nothing was sent to the receiver while it refused, so the case did not
// test what it says. It returns each receiver's numbers, and why the run fails.
func judgeReceivers(tc *config.TestCase, expected int64, per []PerReceiverMetrics, watch *refusalWatch) ([]receiverOutcome, []string) {
	var verdicts []receiverOutcome
	var errs []string
	for _, m := range per {
		v := receiverOutcome{ID: m.ID, Received: m.LinesReceived, Held: m.LinesReceived, Duplicates: m.Duplicates}
		if tc.TracksUniqueLines() {
			v.Held = m.UniqueLines
		}
		if expected > 0 {
			v.LossPct = max(0, 100.0*(1.0-float64(v.Held)/float64(expected)))
		}
		verdicts = append(verdicts, v)

		if limit := tc.Correctness.ReceiverLossLimit(m.ID); v.LossPct > limit {
			errs = append(errs, fmt.Sprintf("receiver %s: expected loss <= %.2f%%, got %.2f%% (%s of %s records missing)",
				m.ID, limit, v.LossPct, formatCount(expected-v.Held), formatCount(expected)))
		}
		own := tc.Correctness.PerReceiver[m.ID]
		if own.MaxDuplicates != nil && v.Duplicates > *own.MaxDuplicates {
			errs = append(errs, fmt.Sprintf("receiver %s: expected <= %s duplicate lines, got %s",
				m.ID, formatCount(*own.MaxDuplicates), formatCount(v.Duplicates)))
		}
		if own.CompleteWhileRefusing {
			switch {
			case watch == nil || watch.receiver == "":
				errs = append(errs, fmt.Sprintf("receiver %s: complete_while_refusing needs mid_delivery action refuse", m.ID))
			case m.ID == watch.receiver:
				errs = append(errs, fmt.Sprintf("receiver %s: complete_while_refusing names the receiver that refuses", m.ID))
			case !watch.complete[m.ID]:
				errs = append(errs, fmt.Sprintf("receiver %s: held %s of %s records when receiver %s stopped refusing: delivery to it did not go on while the other destination was down",
					m.ID, formatCount(watch.seen[m.ID]), formatCount(expected), watch.receiver))
			}
		}
	}

	if watch != nil && watch.receiver != "" {
		switch {
		case watch.refusedErr != nil:
			errs = append(errs, fmt.Sprintf("could not read how many requests receiver %s refused, so the refusal is not known to have happened: %v", watch.receiver, watch.refusedErr))
		case watch.refused == 0:
			errs = append(errs, fmt.Sprintf("receiver %s refused no request: nothing was sent to it while it refused, so the case tested less than it says", watch.receiver))
		}
	}
	return verdicts, errs
}

// finishMidDeliveryReceivers ends a mid-delivery run with several receivers: it
// judges each receiver on its own (judgeReceivers), and saves the result. The
// result's loss is the worst receiver's.
func (r *Runner) finishMidDeliveryReceivers(tc *config.TestCase, subject config.Subject, configName string, f midDeliveryFlow,
	startTime time.Time, elapsed float64, expected int64, genStats GeneratorResult, recvMetrics ReceiverMetrics, per []PerReceiverMetrics,
	metrics results.AggregatedMetrics, metricsCSVSrc string, sysCPUs int, sysMemMB int64,
) (results.RunResult, error) {
	verdicts, errs := judgeReceivers(tc, expected, per, f.refused)

	worst := 0.0
	perCounts := make(map[string]int64, len(verdicts))
	for _, v := range verdicts {
		worst = max(worst, v.LossPct)
		perCounts[v.ID] = v.Received
		fmt.Printf("  receiver %s: expected %s  received %s  unique %s  duplicates %s  loss %.2f%% (allowed %.2f%%)\n",
			v.ID, formatCount(expected), formatCount(v.Received), formatCount(v.Held), formatCount(v.Duplicates),
			v.LossPct, tc.Correctness.ReceiverLossLimit(v.ID))
	}
	if recvMetrics.Duplicates > 0 {
		fmt.Printf("  over-delivery: %s duplicate lines across the receivers — at-least-once, %s\n",
			formatCount(recvMetrics.Duplicates), f.overDelivNote)
	}

	passed := len(errs) == 0
	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         expected,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		UniqueOut:       recvMetrics.UniqueLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     receiveWindowRate(recvMetrics),
		LossPercent:     worst,
		AvgCPUPercent:   metrics.CPUAvg,
		MaxCPUPercent:   metrics.CPUMax,
		AvgMemMB:        metrics.MemAvgMB,
		MaxMemMB:        metrics.MemMaxMB,
		DiskReadBytes:   metrics.DiskRead,
		DiskWriteBytes:  metrics.DiskWrite,
		NetRecvBytes:    metrics.NetRecv,
		NetSendBytes:    metrics.NetSend,
		IOThroughputAvg: metrics.IOThroughputAvg,
		LoadAvg1:        metrics.LoadAvg1,
		LoadAvg5:        metrics.LoadAvg5,
		LoadAvg15:       metrics.LoadAvg15,
		SystemCPUs:      sysCPUs,
		SystemMemMB:     sysMemMB,
		PerReceiver:     perCounts,
		Passed:          &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}

	if result.Passed != nil && *result.Passed {
		fmt.Printf("  %s: PASSED ✓\n", f.verdictLabel)
	} else {
		fmt.Printf("  %s: FAILED ✗\n", f.verdictLabel)
		for _, e := range errs {
			fmt.Printf("    - %s\n", e)
		}
	}

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)

	return result, nil
}
