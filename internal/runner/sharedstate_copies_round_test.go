package runner

import (
	"strings"
	"testing"
)

// healthOfStreams is a replica's /health that reports the given stream details.
func healthOfStreams(node string, details ...string) []byte {
	return []byte(`{"node":"` + node + `","cluster":{"size":3},"jetstream":{"streams":` +
		`1,"stream_detail":[` + strings.Join(details, ",") + `]}}`)
}

// TestCopiesShort: a rolling action waits until a round of every running
// replica's /health finds every stream with every copy that its leader wants,
// none offline or far behind (VM-9219). It judges the round as copiesComplete
// does: a stream that no answering replica leads is short, and so is a round
// in which a running replica did not answer.
func TestCopiesShort(t *testing.T) {
	for _, c := range []struct {
		name      string
		round     []copiesAnswer
		minCopies int
		want      []string
	}{
		{
			name: "the leaders report their streams",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: healthOfStreams("a",
					`{"name":"VM_INTAKE_a","leader":"a","desired_replicas":2,"actual_replicas":2}`,
					// the director reports offline and behind copies together, so in a
					// stream of 3 copies, a copy within copiesLagSlack operations counts
					// as current
					`{"name":"VM_INTAKE_b","leader":"a","desired_replicas":3,"actual_replicas":3,"offline_peers":["b"],"max_lag":10}`,
					`{"name":"VM_INTAKE_c","leader":"a","desired_replicas":2,"actual_replicas":2,"offline_peers":["c"],"max_lag":11}`,
					// in a stream of 2 it does not: a copy that holds every entry and
					// is out of the in-sync set is reported offline with no lag, and
					// can't take the stream over
					`{"name":"VM_INTAKE_d","leader":"a","desired_replicas":2,"actual_replicas":2,"offline_peers":["d"],"max_lag":0}`)},
				{replica: "subject-2", member: "b", health: healthOfStreams("b",
					`{"name":"VM_DELIVERY_LOG","leader":"b","desired_replicas":2,"actual_replicas":1}`,
					`{"name":"KV_scale","leader":"b","desired_replicas":1,"actual_replicas":1}`,
					`{"name":"VM_INTAKE_a","leader":"a","desired_replicas":2,"actual_replicas":2,"offline_peers":["b"],"max_lag":900}`)},
			},
			want: []string{"VM_DELIVERY_LOG has 1 current copies of 2", "VM_INTAKE_c has 1 current copies of 2", "VM_INTAKE_d has 1 current copies of 2"},
		},
		{
			// the review of PipeBench #98: S's leader was c, which the action ended,
			// and b reports S with no leader
			name: "a stream whose leader the action ended",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: healthOfStreams("a",
					`{"name":"S","leader":"c","desired_replicas":3,"actual_replicas":2,"offline_peers":["c"],"max_lag":5000}`,
					`{"name":"T","leader":"a","desired_replicas":3,"actual_replicas":3}`)},
				{replica: "subject-2", member: "b", health: healthOfStreams("b",
					`{"name":"S","leader":"","desired_replicas":3,"actual_replicas":2}`,
					`{"name":"T","leader":"a","desired_replicas":3,"actual_replicas":3}`)},
			},
			want: []string{"S has no leader that answers"},
		},
		{
			name: "a replica that did not answer",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: healthOfStreams("a",
					`{"name":"T","leader":"a","desired_replicas":2,"actual_replicas":2}`)},
				{replica: "subject-2", member: "b", silent: "did not answer /health: exit status 1"},
				{replica: "subject-3", silent: "has not logged its member name yet"},
				{replica: "subject-4", member: "d", health: []byte("not json")},
			},
			want: []string{
				"subject-2 did not answer /health: exit status 1",
				"subject-3 has not logged its member name yet",
				"subject-4 answered /health with something else than its health",
			},
		},
		{
			name: "no replica answered",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", silent: "did not answer /health: timeout"},
				{replica: "subject-2", member: "b", silent: "did not answer /health: timeout"},
			},
			want: []string{"subject-1 did not answer /health: timeout", "subject-2 did not answer /health: timeout"},
		},
		{
			// the audit of virtualmetric-bench #136: the rolling action's wait had none of
			// wait_copies' floor, so a stream that wants one copy passed
			name: "a stream that wants fewer copies than min_copies",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: healthOfStreams("a",
					`{"name":"S","leader":"a","desired_replicas":1,"actual_replicas":1}`,
					`{"name":"T","leader":"a","desired_replicas":2,"actual_replicas":2}`)},
			},
			minCopies: 2,
			want:      []string{"S wants 1 copies, fewer than min_copies 2"},
		},
		{
			// nor did it read cluster.members_behind: a member that restarted on an
			// empty disk can hold a copy that its leader already calls current
			name: "a replica that says a member is behind",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: []byte(`{"node":"a","cluster":{"size":3,"members_behind":["b","c"]},` +
					`"jetstream":{"streams":1,"stream_detail":[{"name":"T","leader":"a","desired_replicas":2,"actual_replicas":2}]}}`)},
				{replica: "subject-2", member: "b", health: healthOfStreams("b",
					`{"name":"T","leader":"a","desired_replicas":2,"actual_replicas":2}`)},
			},
			want: []string{"subject-1 says that these members are behind: b, c"},
		},
		{
			name:  "no replica runs",
			round: nil,
			want:  []string{"no replica runs"},
		},
		{
			// a floor needs streams to judge: before they exist, or in a mode whose replicas keep no
			// copies, it would hold for nothing (the audit of PipeBench #105)
			name: "a floor with no stream reported",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: []byte(`{"node":"a","cluster":{"size":3}}`)},
			},
			minCopies: 2,
			want:      []string{"no replica reports a stream, so min_copies 2 has nothing to hold"},
		},
		{
			// a director whose replicas keep no copies has nothing to wait for
			name: "every replica answered and none reports a stream",
			round: []copiesAnswer{
				{replica: "subject-1", member: "a", health: []byte(`{"node":"a"}`)},
				{replica: "subject-2", member: "b", health: []byte(`{"node":"b"}`)},
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := copiesShort(c.round, c.minCopies)
			if strings.Join(got, "|") != strings.Join(c.want, "|") {
				t.Fatalf("copiesShort = %q, want %q", got, c.want)
			}
		})
	}
}
