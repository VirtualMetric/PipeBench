package runner

import (
	"errors"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/orchestrator"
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

// The session timeout is franz-go's default (pkg/kgo/config.go of franz-go
// v1.21.6: sessionTimeout 45000 ms), which the director's Kafka consumer keeps.
func TestTheKafkaSessionTimeoutIsFranzGosDefault(t *testing.T) {
	if kafkaSessionTimeout != 45*time.Second {
		t.Fatalf("kafkaSessionTimeout is %s, not franz-go's default of 45s", kafkaSessionTimeout)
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

// scriptedReceiver is a receiver whose count is before until rises after the
// action, and after from then on, on a clock that the drain's sleep moves on.
type scriptedReceiver struct {
	now     time.Time
	actedAt time.Time
	rises   time.Duration
	before  int64
	after   int64
	slept   time.Duration
	polls   int
}

func (s *scriptedReceiver) clock() time.Time { return s.now }

func (s *scriptedReceiver) sleep(d time.Duration) error {
	s.now = s.now.Add(d)
	s.slept += d
	return nil
}

func (s *scriptedReceiver) poll() (int64, error) {
	s.polls++
	if s.now.Sub(s.actedAt) < s.rises {
		return s.before, nil
	}
	return s.after, nil
}

// newScriptedReceiver is a receiver at 10,500 lines when the action ends, which
// gets the other 9,500 of 20,000 rises after it.
func newScriptedReceiver(rises time.Duration) *scriptedReceiver {
	acted := time.Date(2026, 11, 29, 7, 43, 39, 0, time.UTC)
	return &scriptedReceiver{now: acted, actedAt: acted, rises: rises, before: 10500, after: 20000}
}

// A restarted Kafka consumer gets its partition back once the killed member's
// session runs out, 45 s after the kill, and then delivers the rest: the drain of
// the kafka in-flight crash flow sees every line. With six rounds alone it ended
// at 10,500, before the rest came.
func TestTheDrainOfAKilledKafkaConsumerSeesTheRestArrive(t *testing.T) {
	receiver := newScriptedReceiver(kafkaSessionTimeout)
	flow := (&Runner{}).kafkaInflightCrashFlow()

	got, err := drainReceiver(flow.drainOf(receiver.actedAt, 20000, receiver.poll, receiver.sleep, receiver.clock))
	if err != nil {
		t.Fatal(err)
	}
	if got != 20000 {
		t.Fatalf("the drain ended at %d lines, before the restarted consumer delivered the rest (20,000)", got)
	}
}

// A receiver that never moves after the action still ends the drain, once the
// quiet and six unchanged rounds have passed, and within the drain's timeout: the
// verdict then judges the count.
func TestADrainOfAReceiverThatNeverMovesEndsWithinItsTimeout(t *testing.T) {
	receiver := newScriptedReceiver(time.Hour)
	flow := (&Runner{}).kafkaInflightCrashFlow()

	got, err := drainReceiver(flow.drainOf(receiver.actedAt, 20000, receiver.poll, receiver.sleep, receiver.clock))
	if err != nil {
		t.Fatal(err)
	}
	if got != 10500 {
		t.Fatalf("the drain answered %d lines, not the 10,500 that the receiver held", got)
	}
	if receiver.slept < flow.quietAfter || receiver.slept > drainTimeout {
		t.Fatalf("the drain of a receiver that never moved took %s, not between the quiet of %s and the timeout of %s", receiver.slept, flow.quietAfter, drainTimeout)
	}
}

// A drain that waits for a while after the action fails at once without the time
// of the action: the wait would be over at once, and the drain would end before
// the rest came, as before the quiet.
func TestADrainWithAQuietAndNoTimeOfTheActionFails(t *testing.T) {
	receiver := newScriptedReceiver(kafkaSessionTimeout)
	flow := (&Runner{}).kafkaInflightCrashFlow()

	if _, err := drainReceiver(flow.drainOf(time.Time{}, 20000, receiver.poll, receiver.sleep, receiver.clock)); err == nil {
		t.Fatal("a drain with a quiet and no time of the action did not fail")
	}
	if receiver.polls != 0 {
		t.Fatalf("the drain polled the receiver %d times before it failed", receiver.polls)
	}
}

// fire runs the flow's action and answers when it ended, which the drain waits the
// quiet from. An action that fails answers its error.
func TestFireAnswersWhenTheActionEnded(t *testing.T) {
	ended := time.Date(2026, 11, 29, 7, 43, 39, 0, time.UTC)
	now := func() time.Time { return ended }

	ran := false
	flow := midDeliveryFlow{action: func(orchestrator.Orchestrator) error { ran = true; return nil }}
	at, err := flow.fire(nil, now)
	if err != nil || !ran {
		t.Fatalf("fire ran the action %v, answered %v", ran, err)
	}
	if !at.Equal(ended) {
		t.Fatalf("fire answered %s, not the time the action ended (%s)", at, ended)
	}

	broken := errors.New("the kill failed")
	flow = midDeliveryFlow{action: func(orchestrator.Orchestrator) error { return broken }}
	if _, err := flow.fire(nil, now); !errors.Is(err, broken) {
		t.Fatalf("fire answered %v for an action that failed", err)
	}
}
