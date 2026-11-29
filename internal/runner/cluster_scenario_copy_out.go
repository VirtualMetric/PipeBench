package runner

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// A kill with wait_copy_out waits for a stream that the node leads to have
// its other copies out of the in-sync set, and kills at that moment (VM-9219).
// A kill at a fixed time finds that state about once in 36 kills under the
// kill-each case's load, so a run of six kills tests it about once in six runs,
// and a pass that tested it looks the same as one that did not.

// copyOutState is what one round of reads says of the streams that the node
// about to be killed leads: the ones with every copy they want current, and
// the first one found with no current copy but the node's own.
type copyOutState struct {
	// counts is false for a round that can't show the state as one failure:
	// a member is down, cut off or not healthy, or a member says that a
	// member is behind.
	counts  bool
	current []string
	out     string
	peers   []string
}

// copyOutRound reads round r for the streams that node n leads. In a round
// that counts, a stream that wants 2 copies or more is current when it is not
// short by shortOfWanted's rule, and it is out when it has no current copy but
// the leader's own: every other copy is offline, not current, or missing.
func (sr *scenarioRun) copyOutRound(r healthRound, n int) copyOutState {
	var st copyOutState
	for m := range sr.active {
		if sr.down[m] || sr.disconnected[m] {
			return st
		}
	}
	if !sr.healthy(r) {
		return st
	}
	for _, h := range r.Nodes {
		if h.Reachable && len(h.MembersBehind) > 0 {
			return st
		}
	}
	h, ok := r.node(n)
	if !ok || h.Name == "" {
		return st
	}
	st.counts = true
	names := make([]string, 0, len(h.Copies))
	for name := range h.Copies {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		s := h.Copies[name]
		if s.Leader != h.Name || s.Desired < 2 {
			continue
		}
		if !s.shortOfWanted() {
			st.current = append(st.current, name)
		} else if st.out == "" && s.Actual-s.Offline <= 1 {
			st.out, st.peers = name, s.OfflinePeers
		}
	}
	return st
}

// waitCopyOut waits for up to within for a round in which a stream that node
// n leads has its other copies out of the in-sync set, after an earlier round
// of the wait found that stream with all its copies current: a copy that left
// the set during the wait, under load alone. It counts the kill, and the find,
// for the report and expect.min_kills_with_copy_out, and records how long it
// waited under record when it found one. It says when the kill came, as the end
// of a sentence that starts "sent SIGKILL to node 3".
func (sr *scenarioRun) waitCopyOut(n int, within time.Duration, record string) (string, error) {
	sr.copyOutKills++
	sr.counts["kills_waiting_for_copy_out"] = int64(sr.copyOutKills)
	sr.counts["kills_with_copy_out"] = int64(sr.copyOutFound)
	start := time.Now()
	wasCurrent := map[string]bool{}
	var out copyOutState
	_, found, err := sr.waitRoundAfter(start, within, func(r healthRound) bool {
		st := sr.copyOutRound(r, n)
		if !st.counts {
			return false
		}
		if st.out != "" && wasCurrent[st.out] {
			out = st
			return true
		}
		for _, name := range st.current {
			wasCurrent[name] = true
		}
		return false
	})
	if err != nil {
		return "", err
	}
	if !found {
		return fmt.Sprintf("after %s, in which no stream it leads had its other copies leave the in-sync set", within), nil
	}
	ms := time.Since(start).Milliseconds()
	sr.copyOutFound++
	sr.counts["kills_with_copy_out"] = int64(sr.copyOutFound)
	sr.record(record, float64(ms))
	peers := "missing"
	if len(out.peers) > 0 {
		peers = strings.Join(out.peers, ", ")
	}
	return fmt.Sprintf("when stream %s had no current copy but its own, %s into the wait (the other copies: %s)", out.out, fmtMs(ms), peers), nil
}

// judgeCopyOutKills returns why a run found a copy out of the in-sync set at
// too few of its kills, or "".
func judgeCopyOutKills(found, kills, least int) string {
	if least <= 0 || found >= least {
		return ""
	}
	return fmt.Sprintf("only %d of the %d kills that waited for it found a stream of the killed node with its other copies out of the in-sync set, fewer than min_kills_with_copy_out %d, so the run did not test a kill in that state", found, kills, least)
}
