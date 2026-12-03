package runner

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// An outage stream whose receiver can't be read 15 seconds into the outage, or
// at its end, fails the case, and the reason names the stream and the
// receiver. Before, a count that could not be read was taken as 0: a stream
// unread at the baseline then grew by every record it had ever got, and passed.
func TestAnOutageStreamWhoseCountCantBeReadFailsTheCase(t *testing.T) {
	gone := errors.New("receiver syslog: receiver metrics not available after 5s")
	ended := time.Now()
	for _, c := range []struct {
		name         string
		base         *outageBaseline
		during       map[string]int64
		duringUnread map[string]error
		want         string
	}{
		{"unread at the baseline", &outageBaseline{at: ended.Add(-30 * time.Second), counts: map[string]int64{}, unread: map[string]error{"syslog": gone}},
			map[string]int64{"syslog": 5000}, nil, "stream syslog: its count could not be read 15s into the outage"},
		{"unread at the end", &outageBaseline{at: ended.Add(-30 * time.Second), counts: map[string]int64{"syslog": 4000}},
			map[string]int64{}, map[string]error{"syslog": gone}, "stream syslog: its count could not be read at the end of the outage"},
		{"read at both ends", &outageBaseline{at: ended.Add(-30 * time.Second), counts: map[string]int64{"syslog": 4000}},
			map[string]int64{"syslog": 5000}, nil, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			run := &ssRun{tc: &config.TestCase{}, measures: map[string]any{}, ss: &config.SharedStateConfig{
				OutageStreams: []string{"syslog"}, Streams: []config.SharedStateStream{{Receiver: "syslog", Generator: "syslog"}}}}
			run.judgeOutageStreams(c.base, c.during, c.duringUnread, ended)
			if c.want == "" {
				if len(run.errs) != 0 {
					t.Fatalf("errs %q, want none", run.errs)
				}
				return
			}
			if len(run.errs) != 1 || !strings.Contains(run.errs[0], c.want) || !strings.Contains(run.errs[0], "receiver metrics not available") {
				t.Fatalf("errs %q, want one that says %q and why", run.errs, c.want)
			}
			if g, ok := run.measures["outage_stream_growth"].(map[string]int64); ok && g["syslog"] != 0 {
				t.Fatalf("growth %v: a stream with a count at one end only has no growth", g)
			}
		})
	}
}

// Delivery resumed after an outage only for a stream whose count was read
// before and after the wait and grew. A stream that can't be read at either end
// fails, and so does one that did not grow. A stream whose generator stopped,
// or that may get nothing, is not judged.
func TestDeliveryResumesOnlyOnCountsThatWereRead(t *testing.T) {
	gone := errors.New("receiver a: receiver metrics not available after 5s")
	streams := []config.SharedStateStream{
		{Name: "grew", Generator: "g1"},
		{Name: "unread_before", Generator: "g2"},
		{Name: "unread_after", Generator: "g3"},
		{Name: "flat", Generator: "g4"},
		{Name: "stopped_sender", Generator: "stopped"},
		{Name: "nothing", Generator: "g5", ExpectNothing: true},
	}
	before := map[string]int64{"grew": 10, "unread_after": 10, "flat": 10, "stopped_sender": 10}
	after := map[string]int64{"grew": 20, "unread_before": 900, "flat": 10, "stopped_sender": 10, "nothing": 0}
	got := resumeProblems(streams, before, map[string]error{"unread_before": gone, "nothing": gone},
		after, map[string]error{"unread_after": gone, "stopped_sender": gone}, func(g string) bool { return g != "stopped" })
	want := []string{
		"stream unread_before: its count could not be read once the replicas settled after the outage",
		"stream unread_after: its count could not be read 20s after the replicas settled",
		"stream flat did not resume after the outage",
	}
	if len(got) != len(want) {
		t.Fatalf("problems %q, want %d", got, len(want))
	}
	for i, w := range want {
		if !strings.Contains(got[i], w) {
			t.Errorf("problem %d is %q, want it to say %q", i, got[i], w)
		}
	}
}

// A replica whose /scale never answered in any read of scale_backlog fails the
// action by name, with the last error. Judged with the others, it read as a
// replica that reported a backlog of 0.
func TestScaleBacklogNamesAReplicaThatNeverAnswered(t *testing.T) {
	answered := map[string]ssScale{"subject-1": scaleAnswer(44, 14), "subject-3": scaleAnswer(45, 15)}
	lastErr := map[string]error{"subject-2": errors.New("exit status 1: wget: can't connect to remote host"), "subject-3": errors.New("timeout")}
	got := scaleUnread([]string{"subject-1", "subject-2", "subject-3"}, answered, lastErr)
	if len(got) != 1 || !strings.Contains(got["subject-2"], "/scale on subject-2 never answered, so its backlog count is not known: exit status 1") {
		t.Fatalf("unread %q, want subject-2 alone, which never answered", got)
	}
}
