package runner

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// An answer other than 200 OK from the receiver's /metrics is a failed read,
// even with a JSON body. Before, its counts read as 0.
func TestReceiverMetricsThatAreNotOKAreAFailedRead(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"lines_received": 0}`))
	}))
	t.Cleanup(srv.Close)
	r := &Runner{ctx: context.Background()}
	m, err := r.queryReceiverMetrics(portOf(srv), 1500*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("metrics %+v, error %v; want a failed read that names the status", m, err)
	}
}

// The timeout of a /metrics read also ends a read that hangs. Before, a receiver
// that took the connection and answered late held the read past its timeout.
func TestReceiverMetricsReadEndsWhenItsTimeIsUp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(3 * time.Second):
		}
		_, _ = w.Write([]byte(`{"lines_received": 7}`))
	}))
	t.Cleanup(srv.Close)
	r := &Runner{ctx: context.Background()}
	start := time.Now()
	m, err := r.queryReceiverMetrics(portOf(srv), 500*time.Millisecond)
	if took := time.Since(start); err == nil || took > 2*time.Second {
		t.Fatalf("metrics %+v, error %v after %s; want a failed read once 500ms had passed", m, err, took)
	}
}

// ccfWaitStable says when it could not read the receiver's final count, so the
// caller does not judge 0 as the count. Before, a receiver that never answered
// passed a check that nothing arrived.
func TestAFinalCountThatCantBeReadIsNotJudged(t *testing.T) {
	r := &Runner{ctx: context.Background()}
	got, err := r.ccfWaitStable(closedPort(t), time.Now().Add(500*time.Millisecond))
	if err == nil {
		t.Fatalf("count %d with no error from a receiver that never answered", got)
	}
	if why := unreadFinalCount("whether a bad credential delivered nothing", err); !strings.HasPrefix(why, "could not read the receiver's final count, so it is not known whether a bad credential delivered nothing: ") {
		t.Fatalf("reason %q", why)
	}
}

// A failover whose count from when the owner stopped can't be read fails, and
// says so. Before, delivery was judged against the baseline count, or 0, so
// lines that arrived before the owner stopped could pass for the new owner's.
func TestTheFailoverCountMustBeReadBeforeDeliveryIsJudged(t *testing.T) {
	n, why := countBeforeFailover(func() (int64, error) { return 0, errors.New("receiver metrics not available after 10s") })
	if n != 0 || !strings.Contains(why, "could not read the receiver's count after the owner stopped, so it is not known whether delivery resumed after the failover") {
		t.Fatalf("count %d and reason %q, want a reason that says the count could not be read", n, why)
	}
	if n, why := countBeforeFailover(func() (int64, error) { return 42, nil }); n != 42 || why != "" {
		t.Fatalf("count %d and reason %q, want 42 and no reason", n, why)
	}
}
