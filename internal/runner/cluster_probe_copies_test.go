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
	got := describeCopies(r)
	if !strings.Contains(got, "no node leads KV_cache, OBJ_x") {
		t.Fatalf("describeCopies = %q, want it to name the two streams without a leader", got)
	}
	if strings.Contains(got, "OBJ_x, led") {
		t.Fatalf("describeCopies = %q, and it named a stream that has a leader", got)
	}
}

// With copies "wanted", each stream needs the copies that its leader wants: a cluster of six named
// nodes that keeps 2 copies of each stream is complete once every stream has both, current. A copy
// that fell out of the in-sync set is offline and far behind, and makes the stream short (VM-9219).
// The default still wants a copy on every member, five at most.
func TestCopiesCompleteForTheWantedCopies(t *testing.T) {
	node := func(name string, copies map[string]streamCopies) nodeHealth {
		return nodeHealth{Name: name, Reachable: true, Clustered: true, ExpectedCopies: 5, Copies: copies}
	}
	two := healthRound{Nodes: []nodeHealth{
		node("1", map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 2}}),
		node("2", map[string]streamCopies{"VM_INTAKE_2": {Leader: "2", Desired: 2, Actual: 2}}),
		// A stream of 3 copies may have one a few operations behind under load
		node("3", map[string]streamCopies{"KV_config": {Leader: "3", Desired: 3, Actual: 3, Offline: 1, MaxLag: 2}}),
	}}
	if !copiesCompleteFor(two, config.StepCopiesWanted) {
		t.Error("every stream has both of the 2 copies it wants, and wanted says it is short")
	}
	if copiesCompleteFor(two, config.StepCopiesMembers) || copiesComplete(two) {
		t.Error("a cluster of six that keeps 2 copies counts as complete for members")
	}
	behind := healthRound{Nodes: []nodeHealth{
		node("1", map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 2}}),
		node("4", map[string]streamCopies{"VM_INTAKE_4": {Leader: "4", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}, MaxLag: 5000}}),
	}}
	if copiesCompleteFor(behind, config.StepCopiesWanted) {
		t.Error("a stream whose partner copy is far behind counts as complete")
	}
	// A copy that holds every entry but is out of the in-sync set: its leader reports it as not
	// current, with no lag. It can't take the stream over, so a kill of the leader then is a second
	// failure
	outOfSet := healthRound{Nodes: []nodeHealth{
		node("1", map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 2}}),
		node("4", map[string]streamCopies{"VM_INTAKE_4": {Leader: "4", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}}}),
	}}
	if copiesCompleteFor(outOfSet, config.StepCopiesWanted) {
		t.Error("a stream whose partner copy is out of the in-sync set counts as complete")
	}
	slightly := healthRound{Nodes: []nodeHealth{
		node("4", map[string]streamCopies{"VM_INTAKE_4": {Leader: "4", Desired: 2, Actual: 2, Offline: 1, OfflinePeers: []string{"1"}, MaxLag: 1}}),
	}}
	if copiesCompleteFor(slightly, config.StepCopiesWanted) {
		t.Error("a stream of 2 copies whose partner copy is one operation behind counts as complete")
	}
	missing := healthRound{Nodes: []nodeHealth{
		node("1", map[string]streamCopies{"VM_INTAKE_1": {Leader: "1", Desired: 2, Actual: 1}}),
	}}
	if copiesCompleteFor(missing, config.StepCopiesWanted) {
		t.Error("a stream that lacks one of its 2 copies counts as complete")
	}
}
