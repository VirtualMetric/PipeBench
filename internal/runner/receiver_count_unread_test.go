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

// A /metrics read that hangs ends when its own limit is up (receiverReadLimit),
// and the read fails once the retries have run out too.
func TestReceiverMetricsReadEndsWhenItsLimitIsUp(t *testing.T) {
	shortenReceiverReadLimit(t, 300*time.Millisecond)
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
		t.Fatalf("metrics %+v, error %v after %s; want a failed read before the receiver answered", m, err, took)
	}
}

// A /metrics read that is slow but answers counts as read, even when it takes
// longer than the time the caller gives to its retries. A receiver with many
// lines takes seconds to answer. Before, the caller's 5 seconds also cut off
// the read itself.
func TestASlowReceiverMetricsReadCountsAsRead(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Second):
		}
		_, _ = w.Write([]byte(`{"lines_received": 7}`))
	}))
	t.Cleanup(srv.Close)
	r := &Runner{ctx: context.Background()}
	m, err := r.queryReceiverMetrics(portOf(srv), time.Second)
	if err != nil || m.LinesReceived != 7 {
		t.Fatalf("metrics %+v, error %v; want the slow answer of 7 lines", m, err)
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

// A failover whose count from when the owner stopped can't be read fails the
// action, and says so. Before, delivery was judged against the baseline count,
// or 0, so lines that arrived before the owner stopped could pass for the new
// owner's.
func TestTheFailoverCountMustBeReadBeforeDeliveryIsJudged(t *testing.T) {
	actionOK, errs := true, []string(nil)
	n, read := countBeforeFailover(func() (int64, error) { return 0, errors.New("receiver metrics not available after 10s") }, &actionOK, &errs)
	if read || n != 0 || actionOK || len(errs) != 1 ||
		!strings.Contains(errs[0], "could not read the receiver's count after the owner stopped, so it is not known whether delivery resumed after the failover") {
		t.Fatalf("count %d, read %v, action ok %v, errs %q; want a failed action that says the count could not be read", n, read, actionOK, errs)
	}
	actionOK, errs = true, nil
	if n, read := countBeforeFailover(func() (int64, error) { return 42, nil }, &actionOK, &errs); n != 42 || !read || !actionOK || len(errs) != 0 {
		t.Fatalf("count %d, read %v, action ok %v, errs %q; want 42 and nothing else", n, read, actionOK, errs)
	}
}

// A config_change run that can't read the receiver before the change fails and
// stops there: a count that can't be read would pass the check that delivery
// was blocked, and become the baseline. A count that was read is judged as
// before.
func TestAConfigChangeRunMustReadTheReceiverBeforeTheChange(t *testing.T) {
	var errs []string
	if judgeBlockedBeforeChange(ReceiverMetrics{}, errors.New("receiver metrics not available after 10s"), 5, &errs) ||
		len(errs) != 1 || !strings.Contains(errs[0], "could not read the receiver's count before the config change, so it is not known whether delivery was blocked") {
		t.Fatalf("errs %q; want the run stopped with a reason that says the count could not be read", errs)
	}
	errs = nil
	if !judgeBlockedBeforeChange(ReceiverMetrics{LinesReceived: 3}, nil, 5, &errs) || len(errs) != 0 {
		t.Fatalf("errs %q; want a blocked delivery to pass and the run to go on", errs)
	}
	if !judgeBlockedBeforeChange(ReceiverMetrics{LinesReceived: 50}, nil, 5, &errs) || len(errs) != 1 || !strings.Contains(errs[0], "delivery was not blocked before the change") {
		t.Fatalf("errs %q; want the run to go on with a failure for the delivery that was not blocked", errs)
	}
}

// A pipeline_data run whose final read fails fails for that alone. It does not
// judge an earlier answer, whose count and content check leave out the records
// that arrived after it. A final read that succeeds is judged as before.
func TestAPipelineDataRunMustReadTheReceiverAtTheEnd(t *testing.T) {
	var errs []string
	if _, read := judgePipelineData(ReceiverMetrics{}, errors.New("receiver metrics not available after 10s"), 1, "enriched", &errs); read ||
		len(errs) != 1 || !strings.Contains(errs[0], "could not read the receiver's final count and content check, so it is not known whether the delivered pipeline applied") {
		t.Fatalf("errs %q; want one reason that says the final read failed", errs)
	}
	passed, failed := true, false
	errs = nil
	if n, read := judgePipelineData(ReceiverMetrics{LinesReceived: 40, Passed: &passed}, nil, 1, "enriched", &errs); !read || n != 40 || len(errs) != 0 {
		t.Fatalf("count %d, read %v, errs %q; want 40 records that passed", n, read, errs)
	}
	judgePipelineData(ReceiverMetrics{LinesReceived: 0, Passed: &failed, Errors: []string{"no line carries enriched"}}, nil, 1, "enriched", &errs)
	if len(errs) != 2 {
		t.Fatalf("errs %q; want too few records and a failed content check", errs)
	}
}
