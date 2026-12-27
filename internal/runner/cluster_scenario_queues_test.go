package runner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// A node's /scale gives what waits for the node itself, and what waits for all of
// them. Only the first adds up over the nodes. An answer without a backlog is not a
// backlog of 0.
func TestParseNodeQueue(t *testing.T) {
	n, err := parseNodeQueue([]byte(`{"pressure":100,"backlog":{"total":9,"local":4,"unacked":1,"max":9}}`))
	if err != nil || n != 4 {
		t.Fatalf("waiting %d, err %v; want 4", n, err)
	}
	for _, raw := range []string{`{"pressure":100}`, `404 page not found`} {
		if _, err := parseNodeQueue([]byte(raw)); err == nil {
			t.Errorf("%s: no error, so it reads as an empty queue", raw)
		}
	}
}

// answerForTheNodes has a test answer for every node's /health and /scale.
func answerForTheNodes(t *testing.T, health func(context.Context, []string) healthRound, queue func(context.Context, string) (int64, error)) {
	t.Helper()
	wasHealth, wasQueue := readQueuesHealth, readNodeQueue
	readQueuesHealth, readNodeQueue = health, queue
	t.Cleanup(func() { readQueuesHealth, readNodeQueue = wasHealth, wasQueue })
}

// After the drain, a line that is missing at the receiver is lost only when no node still
// has something to deliver. The verdict says which of the two it is, and says that it is
// not known when a node did not answer, no node leads a stream, or lines can still have
// been on their way.
func TestTheVerdictTellsWaitingLinesFromLostOnes(t *testing.T) {
	node := func(n int, single int64, leader string) nodeHealth {
		return nodeHealth{
			Node: n, Name: strconv.Itoa(n), Reachable: true, Clustered: true, SingleCopyRecords: single,
			Copies: map[string]streamCopies{"intake": {Leader: leader}},
		}
	}
	healthy := healthRound{Nodes: []nodeHealth{node(1, 0, "1"), node(2, 0, "1")}}
	cases := map[string]struct {
		round    healthRound
		waiting  map[string]int64
		arriving bool
		want     string
	}{
		"nothing waits": {
			healthy,
			map[string]int64{"a": 0, "b": 0},
			false,
			"nothing waited in any node's queue, so the missing lines are lost",
		},
		"nothing waits, but lines can be on their way": {
			healthy,
			map[string]int64{"a": 0, "b": 0},
			true,
			"it is not known whether the missing lines are still on their way or are lost: after the drain, nothing waited in any node's queue, but the drain ran out of time",
		},
		"one node knows no leader, but another leads the stream": {
			healthRound{Nodes: []nodeHealth{node(1, 0, ""), node(2, 0, "2")}},
			map[string]int64{"a": 0, "b": 0},
			false,
			"nothing waited in any node's queue, so the missing lines are lost",
		},
		"a node names a leader that doesn't lead": {
			healthRound{Nodes: []nodeHealth{node(1, 0, "2"), node(2, 0, "")}},
			map[string]int64{"a": 0, "b": 0},
			false,
			"it is not known whether the missing lines still wait in a queue or are lost: node 1: no node says that it leads these streams: intake",
		},
		"a queue holds messages": {
			healthy,
			map[string]int64{"a": 0, "b": 12},
			true,
			"12 messages still waited in the nodes' queues and 0 records on a node's own disk (node 2: 12 and 0), so missing lines can be among them",
		},
		"a node holds records on its own disk": {
			healthRound{Nodes: []nodeHealth{node(1, 7, "1"), node(2, 0, "1")}},
			map[string]int64{"a": 0, "b": 0},
			false,
			"0 messages still waited in the nodes' queues and 7 records on a node's own disk (node 1: 0 and 7), so missing lines can be among them",
		},
		"a node does not answer /scale": {
			healthy,
			map[string]int64{"a": 0},
			false,
			"it is not known whether the missing lines still wait in a queue or are lost: node 2: no answer",
		},
		"a node does not answer /health": {
			healthRound{Nodes: []nodeHealth{node(1, 0, "1"), {Node: 2}}},
			map[string]int64{"a": 0, "b": 0},
			false,
			"it is not known whether the missing lines still wait in a queue or are lost: node 2: its /health did not answer",
		},
		"a stream has no leader": {
			healthRound{Nodes: []nodeHealth{node(1, 0, ""), node(2, 0, "")}},
			map[string]int64{"a": 0, "b": 0},
			false,
			"it is not known whether the missing lines still wait in a queue or are lost: node 1: no node says that it leads these streams: intake",
		},
	}
	for name, c := range cases {
		answerForTheNodes(t, func(context.Context, []string) healthRound { return c.round }, func(_ context.Context, container string) (int64, error) {
			n, ok := c.waiting[container]
			if !ok {
				return 0, errors.New("no answer")
			}
			return n, nil
		})
		// Node 3 is a spare that never joined, so nothing asks it
		qs := queuesAfterDrain(context.Background(), []string{"a", "b", "spare"}, map[int]bool{1: true, 2: true})
		if len(qs) != 2 {
			t.Fatalf("%s: asked %d nodes, want 2", name, len(qs))
		}
		if got := describeQueues(qs, c.arriving); !strings.Contains(got, c.want) {
			t.Errorf("%s:\n got %q\nwant %q in it", name, got, c.want)
		}
	}
}

// A run that misses lines fails with what the queues held beside the count of the
// missing lines. A case that allows the loss gets a note.
func TestARunWithMissingLinesSaysWhatStillWaited(t *testing.T) {
	zero, ten := int64(0), int64(10)
	queues := []nodeQueue{{Node: 1}, {Node: 2, Waiting: 3}}
	for name, c := range map[string]struct {
		maxLoss *int64
		fails   bool
	}{"loss is not allowed": {&zero, true}, "loss is allowed": {&ten, false}} {
		var count atomic.Int64
		sr := &scenarioRun{
			ctx: context.Background(), r: &Runner{ctx: context.Background()},
			recvPort: settableReceiver(t, &count), probe: &clusterProbe{},
			tc: &config.TestCase{}, sc: &config.ScenarioConfig{Expect: config.ScenarioExpect{MaxLoss: c.maxLoss}},
			counts: map[string]int64{}, measures: map[string]float64{}, links: &linkFaults{},
		}
		rep, v := sr.judgeAfterDrain(scenarioReport{Missing: 5, Queues: queues}, nil, nil)
		want := describeQueues(queues, false)
		if v.passed == c.fails {
			t.Errorf("%s: passed %v", name, v.passed)
		}
		if got := rep.Failures; c.fails && (len(got) != 2 || got[1] != want) {
			t.Errorf("%s: failures %q, want the count of the missing lines and %q", name, got, want)
		}
		if got := rep.Notes; !c.fails && !reflect.DeepEqual(got, []string{want}) {
			t.Errorf("%s: notes %q, want %q", name, got, want)
		}
	}
}

// The count of the records on a node's own disk is read before the count of what waits in
// its queues. A record that the node hands on in between then counts in both, and never in
// neither. Before, the first count came from the prober's last round, which could be older
// than the end of the drain.
func TestTheQueuesReadTheNodesHealthFirst(t *testing.T) {
	var asked []string
	answerForTheNodes(t, func(_ context.Context, containers []string) healthRound {
		asked = append(asked, "health of "+strings.Join(containers, " and "))
		return healthRound{Nodes: []nodeHealth{{Node: 1, Reachable: true, SingleCopyRecords: 7}, {Node: 2, Reachable: true}}}
	}, func(_ context.Context, container string) (int64, error) {
		asked = append(asked, "queue of "+container)
		return 7, nil
	})
	qs := queuesAfterDrain(context.Background(), []string{"a", "b"}, map[int]bool{1: true, 2: true})
	if want := []string{"health of a and b", "queue of a", "queue of b"}; !reflect.DeepEqual(asked, want) {
		t.Errorf("asked %q, want %q", asked, want)
	}
	if want := []nodeQueue{{Node: 1, Waiting: 7, SingleCopyRecords: 7}, {Node: 2, Waiting: 7}}; !reflect.DeepEqual(qs, want) {
		t.Errorf("the queues are %+v, want %+v", qs, want)
	}
}

// The verdict calls the missing lines lost only after a drain that ended with its quiet
// time. When the drain ran out of time first, a message can still be on its way to a slow
// receiver, and no node counts it.
func TestADrainThatRanOutOfTimeCallsNoLineLost(t *testing.T) {
	for name, c := range map[string]struct {
		slow     bool
		drain    time.Duration
		arriving bool
	}{
		"nothing came for the quiet time":        {false, 20 * time.Second, false},
		"lines still came":                       {true, time.Second, true},
		"the time was up before the first check": {false, -time.Second, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var arrived atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/metrics" {
					_, _ = w.Write([]byte("{}"))
					return
				}
				if c.slow {
					arrived.Add(1)
				}
				_ = json.NewEncoder(w).Encode(seqCheckResult{Acked: 10, ReceivedAcked: arrived.Load(), Missing: 10 - arrived.Load()})
			}))
			t.Cleanup(srv.Close)
			sr := &scenarioRun{ctx: context.Background(), r: &Runner{ctx: context.Background()}, sc: &config.ScenarioConfig{DrainQuietSeconds: 1}}
			res, err := sr.checkReceiver(scenarioReceiver{Port: portOf(srv)}, map[string]int64{"0": 10}, time.Now().Add(c.drain))
			if err != nil || !res.missesLines() {
				t.Fatalf("err %v, missing %d; want missing lines", err, res.Missing)
			}
			complete := receiverResult{Checked: true, SeqCheck: &seqCheckResult{}}
			if got := stillArriving([]receiverResult{complete, res}); got != c.arriving {
				t.Errorf("lines can still be on their way: %v, want %v", got, c.arriving)
			}
		})
	}
}
