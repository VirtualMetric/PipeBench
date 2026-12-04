package runner

import (
	"errors"
	"strings"
	"testing"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

func receiversCase() *config.TestCase {
	return &config.TestCase{
		Name: "receivers",
		Type: "persistence_inflight_crash_correctness",
		Receivers: []config.ReceiverConfig{
			{ID: "a", Mode: "http", Listen: ":9001"},
			{ID: "b", Mode: "http", Listen: ":9002"},
		},
		MidDelivery: &config.MidDeliveryConfig{TriggerLog: "started", Action: "refuse", Receiver: "b", For: "60s"},
	}
}

// Each receiver is judged on its own: a sum that looks complete does not pass a
// run whose one receiver got everything twice and the other half of it.
func TestJudgeReceiversJudgesEachReceiver(t *testing.T) {
	tc := receiversCase()
	tc.MidDelivery = nil
	per := []PerReceiverMetrics{
		{ID: "a", LinesReceived: 2000, UniqueLines: 1000, Duplicates: 1000},
		{ID: "b", LinesReceived: 500, UniqueLines: 500},
	}
	verdicts, errs := judgeReceivers(tc, 1000, per, nil)
	if len(verdicts) != 2 || verdicts[0].Held != 1000 || verdicts[1].Held != 500 {
		t.Fatalf("verdicts %+v", verdicts)
	}
	if len(errs) != 1 || !strings.Contains(errs[0], "receiver b") || !strings.Contains(errs[0], "500 of 1,000") {
		t.Fatalf("errs %q, want receiver b's loss alone", errs)
	}
}

// A receiver whose entry allows loss is reported, not failed; one that limits
// duplicates fails above the limit.
func TestJudgeReceiversTakesEachReceiversExpectations(t *testing.T) {
	tc := receiversCase()
	all, none := 100.0, int64(0)
	tc.Correctness.PerReceiver = map[string]config.ReceiverExpect{
		"a": {MaxDuplicates: &none},
		"b": {ExpectedLossPct: &all},
	}
	watch := &refusalWatch{receiver: "b", refused: 3}
	per := []PerReceiverMetrics{
		{ID: "a", LinesReceived: 1001, UniqueLines: 1000, Duplicates: 1},
		{ID: "b", LinesReceived: 0},
	}
	_, errs := judgeReceivers(tc, 1000, per, watch)
	if len(errs) != 1 || !strings.Contains(errs[0], "receiver a: expected <= 0 duplicate lines, got 1") {
		t.Fatalf("errs %q, want receiver a's duplicate alone", errs)
	}
}

// A receiver that must hold every record while the other refuses fails when it
// did not, and the refusal fails the run when the refusing receiver refused
// nothing, or its count could not be read.
func TestJudgeReceiversChecksTheRefusal(t *testing.T) {
	tc := receiversCase()
	all := 100.0
	tc.Correctness.PerReceiver = map[string]config.ReceiverExpect{
		"a": {CompleteWhileRefusing: true},
		"b": {ExpectedLossPct: &all},
	}
	per := []PerReceiverMetrics{{ID: "a", LinesReceived: 1000, UniqueLines: 1000}, {ID: "b", LinesReceived: 10, UniqueLines: 10}}

	_, errs := judgeReceivers(tc, 1000, per, &refusalWatch{receiver: "b", refused: 5, complete: map[string]bool{"a": true}})
	if len(errs) != 0 {
		t.Fatalf("errs %q, want none", errs)
	}

	_, errs = judgeReceivers(tc, 1000, per, &refusalWatch{receiver: "b", refused: 5, complete: map[string]bool{}, seen: map[string]int64{"a": 400}})
	if len(errs) != 1 || !strings.Contains(errs[0], "held 400 of 1,000 records when receiver b stopped refusing") {
		t.Fatalf("errs %q, want receiver a incomplete during the refusal", errs)
	}

	_, errs = judgeReceivers(tc, 1000, per, &refusalWatch{receiver: "b", complete: map[string]bool{"a": true}})
	if len(errs) != 1 || !strings.Contains(errs[0], "refused no request") {
		t.Fatalf("errs %q, want the empty refusal", errs)
	}

	_, errs = judgeReceivers(tc, 1000, per, &refusalWatch{receiver: "b", refusedErr: errors.New("no metrics"), complete: map[string]bool{"a": true}})
	if len(errs) != 1 || !strings.Contains(errs[0], "not known to have happened") {
		t.Fatalf("errs %q, want the unread refusal", errs)
	}

	tc.MidDelivery = nil
	_, errs = judgeReceivers(tc, 1000, per, nil)
	if len(errs) != 1 || !strings.Contains(errs[0], "needs mid_delivery action refuse") {
		t.Fatalf("errs %q, want the refusal that never was", errs)
	}
}
