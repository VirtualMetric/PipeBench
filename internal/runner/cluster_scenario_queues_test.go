package runner

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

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

// After the drain, a line that is missing at the receiver is lost only when no node still
// has something to deliver. The verdict says which of the two it is, and says that it is
// not known when a node did not answer or a stream has no leader.
func TestTheVerdictTellsWaitingLinesFromLostOnes(t *testing.T) {
	node := func(n int, single int64, leader string) nodeHealth {
		return nodeHealth{Node: n, Reachable: true, SingleCopyRecords: single, StreamLeaders: map[string]string{"intake": leader}}
	}
	healthy := healthRound{Nodes: []nodeHealth{node(1, 0, "1"), node(2, 0, "1")}}
	cases := map[string]struct {
		round   healthRound
		waiting map[string]int64
		want    string
	}{
		"nothing waits": {
			healthy,
			map[string]int64{"a": 0, "b": 0},
			"nothing waited in any node's queue, so the missing lines are lost",
		},
		"a queue holds messages": {
			healthy,
			map[string]int64{"a": 0, "b": 12},
			"12 messages still waited in the nodes' queues and 0 records on a node's own disk (node 2: 12 and 0), so missing lines can be among them",
		},
		"a node holds records on its own disk": {
			healthRound{Nodes: []nodeHealth{node(1, 7, "1"), node(2, 0, "1")}},
			map[string]int64{"a": 0, "b": 0},
			"0 messages still waited in the nodes' queues and 7 records on a node's own disk (node 1: 0 and 7), so missing lines can be among them",
		},
		"a node does not answer /scale": {
			healthy,
			map[string]int64{"a": 0},
			"it is not known whether the missing lines still wait in a queue or are lost: node 2: no answer",
		},
		"a node does not answer /health": {
			healthRound{Nodes: []nodeHealth{node(1, 0, "1"), {Node: 2}}},
			map[string]int64{"a": 0, "b": 0},
			"it is not known whether the missing lines still wait in a queue or are lost: node 2: its /health did not answer",
		},
		"a stream has no leader": {
			healthRound{Nodes: []nodeHealth{node(1, 0, ""), node(2, 0, "")}},
			map[string]int64{"a": 0, "b": 0},
			"it is not known whether the missing lines still wait in a queue or are lost: node 1: these streams have no leader: intake",
		},
	}
	read := readNodeQueue
	t.Cleanup(func() { readNodeQueue = read })
	for name, c := range cases {
		readNodeQueue = func(_ context.Context, container string) (int64, error) {
			n, ok := c.waiting[container]
			if !ok {
				return 0, errors.New("no answer")
			}
			return n, nil
		}
		// Node 3 is a spare that never joined, so nothing asks it
		qs := queuesAfterDrain(context.Background(), []string{"a", "b", "spare"}, map[int]bool{1: true, 2: true}, c.round)
		if len(qs) != 2 {
			t.Fatalf("%s: asked %d nodes, want 2", name, len(qs))
		}
		if got := describeQueues(qs); !strings.Contains(got, c.want) {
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
		want := describeQueues(queues)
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
