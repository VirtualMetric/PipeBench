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
// line from before the switch was set says nothing about it. The outage starts
// at the first line that says so, not when the driver reads it.
func TestSilenceTaken(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	off := t0.Add(time.Minute)
	lines := []ssLine{
		{At: t0, Text: silenceLine + "others"},
		{At: off, Text: silenceLine + "off, 12 left unanswered"},
		{At: off.Add(time.Second), Text: silenceLine + "off, 12 left unanswered"},
	}
	for _, c := range []struct {
		value string
		since time.Time
		want  time.Time
	}{
		{"others", t0, t0},
		{"others", t0.Add(time.Second), time.Time{}},
		{"off", t0.Add(time.Second), off},
		{"all", t0, time.Time{}},
	} {
		if got := silenceTaken(lines, c.value, c.since); !got.Equal(c.want) {
			t.Errorf("silenceTaken(%s, %v) = %v, want %v", c.value, c.since.Sub(t0), got, c.want)
		}
	}
}

// A CPU setting that is no lower than the leader's own limit starves nothing,
// so the case must not pass with it.
func TestStarveProblem(t *testing.T) {
	for _, c := range []struct{ own, starve, want string }{
		{"1", "0.05", ""},
		{"0.5", "0.1", ""},
		{"1", "1", "does not starve subject-1"},
		{"1", "1.0", "does not starve subject-1"},
		{"1", "2", "does not starve subject-1"},
		{"1", "x", "comparing starve_cpus"},
	} {
		got := starveProblem("subject-1", c.own, c.starve)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("starveProblem(%s, %s) = %q, want %q in it", c.own, c.starve, got, c.want)
		}
	}
}

// The replicas are watched under load for the whole time, or the case fails.
func TestWatchProblem(t *testing.T) {
	until := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		loadEnds, deadline time.Duration // after the end of the watch
		want               string
	}{
		{0, 0, ""},
		{time.Minute, 5 * time.Minute, ""},
		{-time.Minute, 5 * time.Minute, "the generators stop 60s before"},
		{time.Minute, -30 * time.Second, "the run's timeout comes 30s before"},
	} {
		got := watchProblem(until, until.Add(c.loadEnds), until.Add(c.deadline))
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("watchProblem(%v, %v) = %q, want %q in it", c.loadEnds, c.deadline, got, c.want)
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
