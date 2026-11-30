package runner

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// The drain stops early after the case's quiet time with no new line, not after a fixed 30
// seconds. A receiver that counts its lines only once a slow poll ends, as the S3 receiver over a
// bucket of many objects, needs a longer quiet time, or the drain stops with lines that had
// arrived counted as missing. Here the drain that a run uses (checkReceiver) reads a receiver
// whose count never moves with a quiet time of 1 second, and stops after it, long before the
// deadline. A case can't set less than 30 seconds; the test sets the field itself to stay short.
func TestTheDrainStopsAfterTheCaseQuietTime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			_, _ = w.Write([]byte("{}"))
			return
		}
		_ = json.NewEncoder(w).Encode(seqCheckResult{Acked: 10, ReceivedAcked: 5, Missing: 5})
	}))
	t.Cleanup(srv.Close)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	p, err := net.LookupPort("tcp", port)
	if err != nil {
		t.Fatal(err)
	}
	sr := &scenarioRun{ctx: context.Background(), r: &Runner{ctx: context.Background()}, sc: &config.ScenarioConfig{DrainQuietSeconds: 1}}
	start := time.Now()
	res, err := sr.checkReceiver(scenarioReceiver{Port: p}, map[string]int64{"0": 10}, time.Now().Add(20*time.Second))
	took := time.Since(start)
	if err != nil || !res.Checked || res.Missing != 5 {
		t.Fatalf("checked %v, err %v, missing %d; want a check with 5 missing", res.Checked, err, res.Missing)
	}
	if took > 8*time.Second {
		t.Fatalf("the drain took %v with a quiet time of 1 s: it did not use the case's quiet time", took.Round(time.Millisecond))
	}
	if got := (&config.ScenarioConfig{}).DrainQuietOrDefault(); got != 30*time.Second {
		t.Fatalf("the default quiet time is %v, want 30s", got)
	}
}

// The report lists each missing range with when the lines around it were sent, so that a reader can
// tell which disruption lost them. A side the receiver doesn't know reads "?", and a range it knows
// nothing of is listed alone.
func TestTheMissingRangesSayWhenTheLinesAroundThemWereSent(t *testing.T) {
	at := func(s string) int64 {
		ts, err := time.Parse("15:04:05.000", s)
		if err != nil {
			t.Fatal(err)
		}
		return time.Date(2026, 11, 30, ts.Hour(), ts.Minute(), ts.Second(), ts.Nanosecond(), time.UTC).UnixNano()
	}
	got := describeMissing([][2]int64{{40, 44}, {90, 99}, {120, 121}},
		[][2]int64{{at("10:01:02.250"), at("10:01:02.900")}, {at("10:05:00.000"), 0}})
	want := "[40 44] sent 10:01:02.250 to 10:01:02.900, [90 99] sent 10:05:00.000 to ?, [120 121]"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
