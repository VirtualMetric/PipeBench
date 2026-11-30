package runner

import (
	"strings"
	"testing"
)

// The share of a backlog is rounded up, and is at least 1: rounded down, half of
// a backlog of 1 was 0, and the check passed every replica.
func TestScaleWantRoundsUpAndIsAtLeastOne(t *testing.T) {
	for _, c := range []struct {
		local int64
		share float64
		want  int64
	}{
		{local: 1, share: 0.5, want: 1},
		{local: 21, share: 0.5, want: 11},
		{local: 20, share: 1, want: 20},
		{local: 6, share: 0.5, want: 3},
		{local: 0, share: 0.5, want: 1},
		// The product in floating point is a hair above a whole number
		{local: 100, share: 0.07, want: 7},
		{local: 10, share: 1.1, want: 11},
		// A real fraction still rounds up
		{local: 3, share: 1.1, want: 4},
		{local: 1000000, share: 0.0000015, want: 2},
	} {
		if got := scaleWant(c.local, c.share); got != c.want {
			t.Errorf("scaleWant(%d, %v) = %d, want %d", c.local, c.share, got, c.want)
		}
	}
}

// A replica that reports only its own backlog falls short, even when its own
// backlog alone reaches the wanted total. Judged by its total, it passed.
func TestScaleShortfallsCatchAReplicaThatReportsOnlyItsOwnBacklog(t *testing.T) {
	var sh scaleShare
	for _, s := range []ssScale{scaleAnswer(12, 12), scaleAnswer(14, 14)} {
		sh = sh.with(s)
	}
	shares := map[string]scaleShare{
		"subject-1": sh,
		"subject-2": scaleShare{}.with(scaleAnswer(30, 20)),
		"subject-3": scaleShare{}.with(scaleAnswer(45, 15)),
	}
	want := scaleWant(20, 0.5)

	out := scaleShortfalls("subject-2", want, shares)
	if len(out) != 1 || !strings.Contains(out[0], "subject-1 never reported more than 0 beyond its own backlog") {
		t.Fatalf("shortfalls = %q, want one for subject-1, which reported only its own backlog", out)
	}
}

// Replicas that report the other replicas' backlog beyond their own pass, and so
// does the loaded replica whose total reaches the wanted share.
func TestScaleShortfallsPassReplicasThatReportTheSet(t *testing.T) {
	shares := map[string]scaleShare{
		"subject-1": scaleShare{}.with(scaleAnswer(44, 14)),
		"subject-2": scaleShare{}.with(scaleAnswer(30, 20)),
		"subject-3": scaleShare{}.with(scaleAnswer(45, 15)),
	}
	if out := scaleShortfalls("subject-2", scaleWant(20, 1), shares); len(out) != 0 {
		t.Fatalf("shortfalls = %q, want none", out)
	}
}

// The loaded replica is judged by its total, which holds its own backlog.
func TestScaleShortfallsJudgeTheLoadedReplicaByItsTotal(t *testing.T) {
	shares := map[string]scaleShare{
		"subject-1": scaleShare{}.with(scaleAnswer(6, 0)),
		"subject-2": scaleShare{}.with(scaleAnswer(6, 6)),
	}
	if out := scaleShortfalls("subject-2", scaleWant(6, 0.5), shares); len(out) != 0 {
		t.Fatalf("shortfalls = %q, want none", out)
	}
	shares["subject-2"] = scaleShare{Total: 2, Local: 6}
	out := scaleShortfalls("subject-2", scaleWant(6, 0.5), shares)
	if len(out) != 1 || !strings.Contains(out[0], "subject-2 never reported a total of more than 2") {
		t.Fatalf("shortfalls = %q, want one for the loaded replica's total", out)
	}
}

// scaleAnswer is an answer of /scale with a total and an own backlog.
func scaleAnswer(total, local int64) ssScale {
	var s ssScale
	s.Backlog.Total, s.Backlog.Local = total, local
	return s
}

// What a replica reports beyond its own backlog comes from one answer: its
// total less its own backlog in that answer. A high total from one read and a
// high own backlog from another would make a replica that reported the set
// look short.
func TestScaleBeyondComesFromASingleAnswer(t *testing.T) {
	var sh scaleShare
	for _, s := range []ssScale{scaleAnswer(25, 20), scaleAnswer(30, 4)} {
		sh = sh.with(s)
	}
	if sh.Total != 30 || sh.Local != 20 || sh.Beyond != 26 {
		t.Fatalf("share = %+v, want the highest total 30, the highest own backlog 20, and 26 beyond, from the second answer", sh)
	}

	shares := map[string]scaleShare{
		"subject-1": sh,
		"subject-2": scaleShare{}.with(scaleAnswer(24, 20)),
	}
	if out := scaleShortfalls("subject-2", scaleWant(20, 1), shares); len(out) != 0 {
		t.Fatalf("shortfalls = %q, want none: subject-1 reported 26 beyond its own backlog in one answer", out)
	}
}
