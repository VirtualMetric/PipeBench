package runner

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// The driver counts the restarts of a replica's queue from the line that the
// director logs as it begins one, and only from the start of the action.
func TestQueueRestartsCountsFromTheAction(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	line := func(after time.Duration, text string) ssLine { return ssLine{At: t0.Add(after), Text: text} }
	const restart = "Critical RecoverVMMQ Recovering the message queue: the reason"
	events := ssEventsOf("bench-subject-1", []ssLine{
		line(0, "vmetric-director started"),
		line(time.Minute, restart),
		line(2*time.Minute, "Message queue recovered — rebinding dependents."),
		line(5*time.Minute, restart),
		line(6*time.Minute, "Message queue recovered on its own while recovery was queued — not restarting."),
		line(9*time.Minute, restart),
	})
	if got := queueRestarts(events, t0); got != 3 {
		t.Errorf("queueRestarts from the start = %d, want 3", got)
	}
	if got := queueRestarts(events, t0.Add(5*time.Minute)); got != 2 {
		t.Errorf("queueRestarts from the second restart on = %d, want 2", got)
	}
}

func TestQueueRestartProblems(t *testing.T) {
	counts := map[string]int{"subject-1": 0, "subject-3": 4, "subject-2": 1}
	want := []string{
		"subject-2 started its message queue again 1 time, want max_queue_restarts 0 at the most",
		"subject-3 started its message queue again 4 times, want max_queue_restarts 0 at the most",
	}
	if got := queueRestartProblems(counts, 0); !reflect.DeepEqual(got, want) {
		t.Errorf("queueRestartProblems with 0 = %q, want %q", got, want)
	}
	if got := queueRestartProblems(counts, 4); got != nil {
		t.Errorf("queueRestartProblems with 4 = %q, want none", got)
	}
}

func TestLeadMoveProblem(t *testing.T) {
	for _, c := range []struct {
		moved time.Duration
		limit float64
		want  string
	}{
		{-1, 0, ""},
		{40 * time.Second, 60, ""},
		{0, 60, ""},
		{80 * time.Second, 60, "another replica led 80.0s after"},
		{-1, 60, "no other replica led"},
	} {
		got := leadMoveProblem("subject-1", c.moved, c.limit)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("leadMoveProblem(%v, %g) = %q, want %q in it", c.moved, c.limit, got, c.want)
		}
	}
}

// A director without fault points never says that it took the switch, and a
// line from before the switch was set says nothing about it.
func TestSilenceTaken(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	lines := []ssLine{{At: t0, Text: silenceLine + "others"}, {At: t0.Add(time.Minute), Text: silenceLine + "off, 12 left unanswered"}}
	for _, c := range []struct {
		value string
		since time.Time
		want  bool
	}{
		{"others", t0, true},
		{"others", t0.Add(time.Second), false},
		{"off", t0.Add(time.Second), true},
		{"all", t0, false},
	} {
		if got := silenceTaken(lines, c.value, c.since); got != c.want {
			t.Errorf("silenceTaken(%s, %v) = %v, want %v", c.value, c.since.Sub(t0), got, c.want)
		}
	}
}

func TestCPUsOf(t *testing.T) {
	for nano, want := range map[string]string{"1000000000": "1", "500000000": "0.5", "0": "", "x": ""} {
		got, err := cpusOf(nano)
		if got != want || (err == nil) != (want != "") {
			t.Errorf("cpusOf(%s) = %q, %v, want %q", nano, got, err, want)
		}
	}
}

// cut_follower cuts one replica off from the leader, both ways, and leaves
// every other link alone.
func TestCutFollowerFaults(t *testing.T) {
	want := map[linkKey]linkFault{
		{From: "bench-subject-1", To: "bench-subject-2"}: {Cut: true},
		{From: "bench-subject-2", To: "bench-subject-1"}: {Cut: true},
	}
	if got := splitCuts("bench-subject-1", []string{"bench-subject-2"}); !reflect.DeepEqual(got, want) {
		t.Errorf("splitCuts for one follower = %v, want %v", got, want)
	}
}
