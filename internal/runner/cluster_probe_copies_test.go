package runner

import (
	"reflect"
	"strings"
	"testing"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// A node's /health answer gives each stream's copies as the node sees them,
// and how many copies a stream should have in its cluster: one on every
// member, five at most.
func TestParseNodeHealthReadsTheStreamsCopies(t *testing.T) {
	raw := []byte(`{"node":"2","startup_phase":"running","cluster":{"size":3,"meta_leader":"1"},
		"jetstream":{"streams":2,"stream_detail":[
			{"name":"a","leader":"2","desired_replicas":3,"actual_replicas":3},
			{"name":"b","leader":"1","desired_replicas":3,"actual_replicas":2,"offline_peers":["3"],"max_lag":42}
		]}}`)
	h := parseNodeHealth(2, raw)
	if !h.Reachable || !h.Clustered || h.Name != "2" {
		t.Fatalf("reachable %v, clustered %v, name %q; want true, true, 2", h.Reachable, h.Clustered, h.Name)
	}
	if h.ExpectedCopies != 3 {
		t.Fatalf("expected copies %d, want 3", h.ExpectedCopies)
	}
	if got := h.Copies["b"]; !reflect.DeepEqual(got, streamCopies{Leader: "1", Desired: 3, Actual: 2, Offline: 1, OfflinePeers: []string{"3"}, MaxLag: 42}) {
		t.Fatalf("stream b: %+v", got)
	}

	// A cluster of six members keeps five copies of each stream
	six := parseNodeHealth(1, []byte(`{"node":"1","cluster":{"size":6},"jetstream":{"stream_detail":[]}}`))
	if six.ExpectedCopies != 5 {
		t.Fatalf("expected copies in a cluster of six %d, want 5", six.ExpectedCopies)
	}
}

// copiesComplete judges each stream by its leader's report alone. A node that
// does not lead a stream reports the other copies as behind, so its report
// does not count. A stream whose leader did not answer, one cut down to one
// copy, and one with a copy behind are not complete.
func TestCopiesComplete(t *testing.T) {
	full := streamCopies{Desired: 3, Actual: 3}
	node := func(name string, copies map[string]streamCopies) nodeHealth {
		return nodeHealth{Name: name, Reachable: true, Clustered: true, ExpectedCopies: 3, Copies: copies}
	}
	led := func(leader string, s streamCopies) streamCopies { s.Leader = leader; return s }
	cases := map[string]struct {
		round healthRound
		want  bool
	}{
		"every leader reports every copy": {healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"a": led("1", full), "b": led("2", streamCopies{Desired: 3, Actual: 3, Offline: 2})}),
			node("2", map[string]streamCopies{"a": led("1", streamCopies{Desired: 3, Actual: 3, Offline: 1}), "b": led("2", full)}),
		}}, true},
		"a leader reports a copy far behind": {healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"a": led("1", streamCopies{Desired: 3, Actual: 3, Offline: 1, MaxLag: 500})}),
		}}, false},
		"a leader reports a copy an operation behind, under load": {healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"a": led("1", streamCopies{Desired: 3, Actual: 3, Offline: 1, MaxLag: 1})}),
		}}, true},
		"a stream cut down to one copy": {healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"a": led("1", streamCopies{Desired: 1, Actual: 1})}),
		}}, false},
		"a stream whose leader did not answer": {healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"a": led("1", full), "b": led("3", full)}),
			{Name: "3"},
		}}, false},
		"a stream without a leader": {healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"a": led("", full)}),
		}}, false},
		"no node reports a stream": {healthRound{Nodes: []nodeHealth{node("1", nil), node("2", nil)}}, false},
	}
	for name, c := range cases {
		if got := copiesComplete(c.round); got != c.want {
			t.Errorf("%s: copiesComplete = %v, want %v", name, got, c.want)
		}
	}
}

// A failed wait_copies names the stream that no node leads, which is what a reader needs.
func TestDescribeCopiesNamesTheStreamsWithoutALeader(t *testing.T) {
	r := healthRound{Nodes: []nodeHealth{
		{Node: 1, Name: "a", Reachable: true, Clustered: true, Copies: map[string]streamCopies{"KV_cache": {}, "led": {Leader: "a"}}},
		{Node: 2, Name: "b", Reachable: true, Clustered: true, Copies: map[string]streamCopies{"KV_cache": {}, "led": {Leader: "a"}, "OBJ_x": {}}},
	}}
	got := describeCopies(r, copiesWant{})
	if !strings.Contains(got, "no node leads KV_cache, OBJ_x") {
		t.Fatalf("describeCopies = %q, want it to name the two streams without a leader", got)
	}
	if strings.Contains(got, "OBJ_x, led") {
		t.Fatalf("describeCopies = %q, and it named a stream that has a leader", got)
	}
}

// With copies "wanted", each stream needs the copies that its leader wants: a cluster of six named
// nodes that keeps 2 copies of each stream is complete once every stream has both, current. A copy
// that fell out of the in-sync set is offline, with or without lag, and makes the stream short
// (VM-9219). The default still wants a copy on every member, five at most.
func TestCopiesCompleteForTheWantedCopies(t *testing.T) {
	wanted := copiesWant{copies: config.StepCopiesWanted}
	atLeastTwo := copiesWant{copies: config.StepCopiesWanted, min: 2}
	node := func(name string, copies map[string]streamCopies) nodeHealth {
		return nodeHealth{Name: name, Reachable: true, Clustered: true, ExpectedCopies: 5, Copies: copies}
	}
	// round is a cluster in which node 1 leads VM_INTAKE_1 with both its copies, and node 4 leads
	// the stream s
	round := func(s streamCopies) healthRound {
		s.Leader = "4"
		return healthRound{Nodes: []nodeHealth{
			node("1", map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 2}}),
			node("4", map[string]streamCopies{"S": s}),
		}}
	}
	two := healthRound{Nodes: []nodeHealth{
		node("1", map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 2}}),
		node("2", map[string]streamCopies{"VM_INTAKE_2": {Leader: "2", Desired: 2, Actual: 2}}),
		// A stream of 3 copies may have one a few operations behind under load
		node("3", map[string]streamCopies{"KV_config": {Leader: "3", Desired: 3, Actual: 3, Offline: 1, MaxLag: 2}}),
	}}
	if !copiesCompleteFor(two, wanted) || !copiesCompleteFor(two, atLeastTwo) {
		t.Error("every stream has both of the 2 copies it wants, and wanted says it is short")
	}
	if copiesCompleteFor(two, copiesWant{copies: config.StepCopiesMembers}) || copiesComplete(two) {
		t.Error("a cluster of six that keeps 2 copies counts as complete for members")
	}
	for _, c := range []struct {
		name string
		s    streamCopies
		want copiesWant
	}{
		{"a stream whose partner copy is far behind", streamCopies{Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}, MaxLag: 5000}, wanted},
		// A copy that holds every entry but is out of the in-sync set: its leader reports it as
		// not current, with no lag. It can't take the stream over, so a kill of the leader then is
		// a second failure
		{"a stream whose partner copy is out of the in-sync set", streamCopies{Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}}, wanted},
		{"a stream of 2 copies whose partner copy is one operation behind", streamCopies{Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}, MaxLag: 1}, wanted},
		{"a stream that lacks one of its 2 copies", streamCopies{Desired: 2, Actual: 1}, wanted},
		{"a stream of 3 copies with one far behind", streamCopies{Desired: 3, Actual: 3, Offline: 1, OfflinePeers: []string{"1"}, MaxLag: 5000}, wanted},
		{"a stream of 3 copies with one out of the in-sync set", streamCopies{Desired: 3, Actual: 3, Offline: 1, OfflinePeers: []string{"1"}}, wanted},
		{"a stream of 3 copies with two out of the in-sync set", streamCopies{Desired: 3, Actual: 3, Offline: 2, OfflinePeers: []string{"1", "2"}}, wanted},
		{"a stream whose settings the director could not read", streamCopies{Desired: 0, Actual: 2}, wanted},
		{"a stream that wants 1 copy, below the step's floor of 2", streamCopies{Desired: 1, Actual: 1}, atLeastTwo},
	} {
		if copiesCompleteFor(round(c.s), c.want) {
			t.Errorf("%s counts as complete", c.name)
		}
	}
	if !copiesCompleteFor(round(streamCopies{Desired: 1, Actual: 1}), wanted) {
		t.Error("a stream that wants 1 copy is short with no floor")
	}

	// A member that restarted with an empty copy can look current to a stream's leader for a
	// moment, and the director names it in cluster.members_behind (VM-9936)
	behind := two
	behind.Nodes = append([]nodeHealth(nil), two.Nodes...)
	behind.Nodes[1].MembersBehind = []string{"3: does not hold every stream's copy yet"}
	if copiesCompleteFor(behind, wanted) {
		t.Error("a round in which a node says a member is behind counts as complete for wanted")
	}
	members := healthRound{Nodes: []nodeHealth{{Name: "1", Reachable: true, Clustered: true, ExpectedCopies: 2,
		MembersBehind: []string{"2: not ready"}, Copies: map[string]streamCopies{"S": {Leader: "1", Desired: 2, Actual: 2}}}}}
	if !copiesComplete(members) {
		t.Error("the default now reads cluster.members_behind, which it never did")
	}
}

// A node's /health names the members that it says are behind (cluster.members_behind).
func TestParseNodeHealthReadsTheMembersBehind(t *testing.T) {
	h := parseNodeHealth(1, []byte(`{"node":"1","cluster":{"size":3,"meta_leader":"1","members_behind":["3: not ready"]}}`))
	if !reflect.DeepEqual(h.MembersBehind, []string{"3: not ready"}) {
		t.Fatalf("MembersBehind = %v", h.MembersBehind)
	}
}

// With copies: wanted, a failed wait says which streams are short by that rule, with the copies
// that are not current and their lag, and which members a node says are behind. The default rule
// would call every stream of a cluster of six that keeps 2 copies short.
func TestDescribeCopiesNamesTheShortStreamsForWanted(t *testing.T) {
	r := healthRound{Nodes: []nodeHealth{
		{Node: 1, Name: "1", Reachable: true, Clustered: true, ExpectedCopies: 5,
			Copies: map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 2}}},
		{Node: 4, Name: "4", Reachable: true, Clustered: true, ExpectedCopies: 5, MembersBehind: []string{"3: not ready"},
			Copies: map[string]streamCopies{"VM_INTAKE_4": {Leader: "4", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}}}},
	}}
	got := describeCopies(r, copiesWant{copies: config.StepCopiesWanted})
	for _, want := range []string{
		"n1:leads 1 streams, 0 short of copies",
		"n4:leads 1 streams, 1 short of copies",
		"short: VM_INTAKE_4 (n4 leads it: 2 of 2 copies, not current: 1, lag 0)",
		"n4 says these members are behind: 3: not ready",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("describeCopies = %q, want it to say %q", got, want)
		}
	}
}

// The streams' copies say nothing about the records that a node reports as being on that node
// only. no_single_copies waits until no node reports any, and a wait that fails says which node
// does.
func TestNoSingleCopiesWaitsForTheRecordsOnOneNode(t *testing.T) {
	h := parseNodeHealth(1, []byte(`{"node":"1","cluster":{"size":2,"meta_leader":"1","single_copy_records":7},
		"jetstream":{"stream_detail":[{"name":"S","leader":"1","desired_replicas":2,"actual_replicas":2}]}}`))
	wanted := copiesWant{copies: config.StepCopiesWanted}
	want := stepCopiesWant(config.ScenarioStep{Do: "wait_copies", Copies: config.StepCopiesWanted, NoSingleCopies: true})
	r := healthRound{Nodes: []nodeHealth{h}}
	if !copiesCompleteFor(r, wanted) {
		t.Fatal("the stream has both copies, and a wait without no_single_copies says it does not")
	}
	if copiesCompleteFor(r, want) {
		t.Error("the copies count as complete while 7 records are on node 1 only")
	}
	if got := describeCopies(r, want); !strings.Contains(got, "7 records are on n1 only") {
		t.Errorf("describeCopies = %q, want it to name the node that holds the records", got)
	}
	r.Nodes[0].SingleCopyRecords = 0
	if !copiesCompleteFor(r, want) {
		t.Error("no record is on one node only, and the wait goes on")
	}
}
