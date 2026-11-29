package runner

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

// countingReceiver serves a receiver's latency query, which counts the lines
// sent before a time that have arrived: always count.
func countingReceiver(t *testing.T, count int) int {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"count": %d}`, count)
	}))
	t.Cleanup(srv.Close)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestCountPendingHoldsItsMin: a count_pending step with min fails the run
// when fewer lines than that were still on their way at the step, and a soft
// one leaves a note. A case that kills a node to test what the node held
// then fails as untested when the node held nothing (VM-9219).
func TestCountPendingHoldsItsMin(t *testing.T) {
	one := int64(1)
	for _, c := range []struct {
		name          string
		atEnd         int
		failures      int
		notes         int
		failureSaying string
	}{
		{"nothing was on its way", 100, 1, 1, "0 lines sent before mark \"kill_2\" were still on their way at the step, fewer than min 1"},
		{"some were on their way", 140, 0, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			sr := &scenarioRun{recvPort: countingReceiver(t, c.atEnd), pending: []pendingCount{
				{Name: "pending_after_kill_2", Mark: "kill_2", Arrived: 100, Min: &one},
				{Name: "pending_after_kill_3", Mark: "kill_3", Arrived: 100, Min: &one, Soft: true},
				{Name: "pending_unjudged", Mark: "kill_3", Arrived: 100},
			}}
			sr.countPendingAfterDrain()
			if len(sr.failures) != c.failures || len(sr.notes) != c.notes {
				t.Fatalf("failures %q and notes %q, want %d and %d", sr.failures, sr.notes, c.failures, c.notes)
			}
			if c.failures > 0 && !strings.Contains(sr.failures[0], c.failureSaying) {
				t.Fatalf("failure %q, want it to say %q", sr.failures[0], c.failureSaying)
			}
			if c.notes > 0 && !strings.Contains(sr.notes[0], "pending_after_kill_3") {
				t.Fatalf("note %q, want it to name the soft count", sr.notes[0])
			}
		})
	}

	// a receiver that can't be read leaves a count with a min unknown, which
	// fails the run: the case can't say that what it needed was there
	sr := &scenarioRun{recvPort: closedPort(t), pending: []pendingCount{{Name: "pending_after_kill_2", Mark: "kill_2", Min: &one}}}
	sr.countPendingAfterDrain()
	if len(sr.failures) != 1 || !strings.Contains(sr.failures[0], "min 1 is not known to hold") {
		t.Fatalf("failures %q, want the count that could not be finished", sr.failures)
	}
}

// closedPort is a local port that nothing listens on.
func closedPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}
