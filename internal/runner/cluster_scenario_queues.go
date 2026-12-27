package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"time"
)

// nodeQueue is what one node still has to deliver after the drain.
type nodeQueue struct {
	Node int `json:"node"`
	// Waiting is how many messages wait in the queues that the node leads, or in
	// the node itself: the backlog.local of its /scale. A message holds one line or
	// more, so the count is not one of lines.
	Waiting int64 `json:"waiting"`
	// SingleCopyRecords is how many records are on the node's own disk only
	// (cluster.single_copy_records of its /health). No queue holds them yet, so
	// /scale does not count them.
	SingleCopyRecords int64 `json:"single_copy_records,omitempty"`
	// Unknown says why the counts are not known, or not all of them.
	Unknown string `json:"unknown,omitempty"`
}

// queuesAfterDrain asks every node of the cluster what it still has to deliver. The
// run asks only when acknowledged lines are missing after the drain. A line that
// still waits in a queue is late, and only one that is in no queue is lost.
//
// A message that a node is sending right now can be in neither count. The drain ends
// only after a quiet time, or after the whole drain time, so nothing is on its way then
// unless a receiver is still slow.
func queuesAfterDrain(ctx context.Context, containers []string, active map[int]bool, round healthRound) []nodeQueue {
	leaderless := leaderlessStreams(round)
	var out []nodeQueue
	for i, container := range containers {
		n := i + 1
		if !active[n] {
			continue
		}
		q := nodeQueue{Node: n}
		waiting, err := readNodeQueue(ctx, container)
		h, _ := round.node(n)
		switch {
		case err != nil:
			q.Unknown = err.Error()
		case !h.Reachable:
			q.Unknown = "its /health did not answer"
		case len(leaderless) > 0:
			// Only the leader of a stream counts what waits in it
			q.Unknown = "these streams have no leader: " + strings.Join(leaderless, ", ")
		}
		q.Waiting, q.SingleCopyRecords = waiting, h.SingleCopyRecords
		out = append(out, q)
	}
	return out
}

// leaderlessStreams lists the streams that a node reports without a leader.
func leaderlessStreams(round healthRound) []string {
	var out []string
	for _, h := range round.Nodes {
		for name, leader := range h.StreamLeaders {
			if leader == "" && !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	slices.Sort(out)
	return out
}

// readNodeQueue reads how many messages wait for a node, from /scale inside its
// container. A director without a TLS certificate serves it on port 8080. It is a
// variable so that a test can answer for the node.
var readNodeQueue = func(ctx context.Context, container string) (int64, error) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(cctx, "docker", "exec", container,
		"wget", "-qO-", "-T", "5", "http://127.0.0.1:8080/scale").Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return 0, fmt.Errorf("its /scale did not answer: %s", firstLine(string(exit.Stderr)))
		}
		return 0, fmt.Errorf("its /scale did not answer: %w", err)
	}
	return parseNodeQueue(raw)
}

// parseNodeQueue reads the backlog of a node's own from its /scale answer.
func parseNodeQueue(raw []byte) (int64, error) {
	var s struct {
		Backlog *struct {
			Local int64 `json:"local"`
		} `json:"backlog"`
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		return 0, fmt.Errorf("its /scale gave an answer that can't be read: %w", err)
	}
	if s.Backlog == nil {
		return 0, errors.New("its /scale does not say what waits")
	}
	return s.Backlog.Local, nil
}

// describeQueues says whether the missing lines are lost, or can still wait in a
// queue. It says nothing when the run did not ask, because no line was missing.
func describeQueues(qs []nodeQueue) string {
	if len(qs) == 0 {
		return ""
	}
	var waiting, single int64
	var where, unknown []string
	for _, q := range qs {
		waiting += q.Waiting
		single += q.SingleCopyRecords
		if q.Waiting > 0 || q.SingleCopyRecords > 0 {
			where = append(where, fmt.Sprintf("node %d: %d and %d", q.Node, q.Waiting, q.SingleCopyRecords))
		}
		if q.Unknown != "" {
			unknown = append(unknown, fmt.Sprintf("node %d: %s", q.Node, q.Unknown))
		}
	}
	switch {
	case waiting > 0 || single > 0:
		said := fmt.Sprintf("after the drain, %d messages still waited in the nodes' queues and %d records on a node's own disk (%s), so missing lines can be among them and are not known to be lost",
			waiting, single, strings.Join(where, "; "))
		if len(unknown) > 0 {
			said += "; not every node said what waits (" + strings.Join(unknown, "; ") + ")"
		}
		return said
	case len(unknown) > 0:
		return "it is not known whether the missing lines still wait in a queue or are lost: " + strings.Join(unknown, "; ")
	}
	return "after the drain, nothing waited in any node's queue, so the missing lines are lost"
}
