package runner

import (
	"testing"
	"time"
)

// A mid-delivery drain calls the receiver stable only after six unchanged rounds,
// and only once quietAfter has passed since the action. A killed Kafka consumer
// delivers nothing until its session runs out, about 45 s after the kill: six
// rounds of 5 s each ended the drain first, and the records still to come counted
// as lost.
func TestADrainWaitsOutTheQuietAfterTheAction(t *testing.T) {
	quiet := kafkaSessionTimeout + sessionMargin
	for _, tc := range []struct {
		name        string
		rounds      int
		sinceAction time.Duration
		quietAfter  time.Duration
		stable      bool
	}{
		{"six rounds, inside the killed member's session", 6, 35 * time.Second, quiet, false},
		{"six rounds, just as the killed member's session runs out", 6, kafkaSessionTimeout, quiet, false},
		{"six rounds, after the session and its margin", 6, quiet, quiet, true},
		{"five rounds, long after the action", 5, 2 * time.Minute, quiet, false},
		{"six rounds, a flow with no quiet", 6, 30 * time.Second, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := drainStable(tc.rounds, tc.sinceAction, tc.quietAfter); got != tc.stable {
				t.Fatalf("drainStable(%d, %s, %s) = %v, want %v", tc.rounds, tc.sinceAction, tc.quietAfter, got, tc.stable)
			}
		})
	}
}

// The kafka in-flight crash flow waits out the killed member's session and a
// margin before its drain can end.
func TestTheKafkaInflightCrashFlowWaitsOutTheKilledMembersSession(t *testing.T) {
	flow := (&Runner{}).kafkaInflightCrashFlow()
	if flow.quietAfter <= kafkaSessionTimeout {
		t.Fatalf("the kafka in-flight crash flow waits %s after the kill, no longer than the killed member's session of %s", flow.quietAfter, kafkaSessionTimeout)
	}
}
