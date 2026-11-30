package runner

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// A kill with wait_copy_out waits for a stream that the node leads to have
// its other copies out of the in-sync set, and kills at that moment (VM-9219).
// A kill at a fixed time finds that state about once in 36 kills under the
// kill-each case's load, so a run of six kills tests it about once in six runs,
// and a pass that tested it looks the same as one that did not.
//
// The kill must stay one failure, so a find counts only where the stream went
// from current to out across rounds of reads with nothing else wrong between
// them: two rounds in a row that count found it current, and the next round
// that counts found it out. A round counts only while every member runs and is
// healthy, none says that a member is behind, and no step's fault is in force
// (faultsInForce). A round that does not count starts it all again. Just
// before the kill, the victim's /health is read once more, and the kill comes
// only if the stream is still out.

// copyOutState is what one round of reads says of the streams that the node
// about to be killed leads: the ones with every copy they want current, and
// every one with no current copy but the node's own, in name order.
type copyOutState struct {
	// counts is false for a round that can't show the state as one failure:
	// a member is down, cut off or not healthy, a member says that a member is
	// behind, or a step's fault is in force.
	counts  bool
	current []string
	outs    []copyOutStream
}

// copyOutStream is a stream that a round found with no current copy but its
// leader's, and the copies that the leader lists as offline or not current.
type copyOutStream struct {
	name  string
	peers []string
}

// leaderAloneCurrent reports whether a stream that wants 2 copies or more has
// no current copy but its leader's: every other copy is listed as offline or
// not current, by the wanted rule (offlineOfWanted). In a stream of 3 copies or
// more, a listed copy with lag is only behind, not out of the in-sync set, so
// it does not count.
func leaderAloneCurrent(s streamCopies) bool {
	return s.Desired >= 2 && s.offlineOfWanted() && s.Actual-s.Offline <= 1
}

// copyOutRound reads round r for the streams that node n leads. In a round
// that counts, a stream is current when it is not short by shortOfWanted's
// rule, and it is out when it wants 2 copies or more and its leader alone holds
// a current copy (leaderAloneCurrent).
func (sr *scenarioRun) copyOutRound(r healthRound, n int) copyOutState {
	var st copyOutState
	if len(sr.faultsInForce(r.At)) > 0 || !sr.healthy(r) {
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
		if s.Leader != h.Name {
			continue
		}
		if !s.shortOfWanted() {
			st.current = append(st.current, name)
		} else if leaderAloneCurrent(s) {
			st.outs = append(st.outs, copyOutStream{name: name, peers: s.OfflinePeers})
		}
	}
	return st
}

// stillOut returns the streams among outs that node n's own /health, read
// once now, still says have no current copy but n's own. A test answers for the
// node through sr.victimHealth.
func (sr *scenarioRun) stillOut(n int, outs []copyOutStream) []copyOutStream {
	var h nodeHealth
	if sr.victimHealth != nil {
		h = sr.victimHealth(n)
	} else {
		h = readNodeHealth(sr.ctx, n, sr.containers[n-1])
	}
	if !h.Reachable || h.Name == "" {
		return nil
	}
	var still []copyOutStream
	for _, o := range outs {
		if s, ok := h.Copies[o.name]; ok && s.Leader == h.Name && leaderAloneCurrent(s) {
			still = append(still, o)
		}
	}
	return still
}

// waitCopyOut waits for up to within for a stream that node n leads to go
// from current to out, as the top of this file says, and for a read of n's
// /health right after the round that found it to say so too. It counts the
// kill, and the find, for the report and expect.min_kills_with_copy_out, and
// records how long it waited under record when it found one. It says when the
// kill came, as the end of a sentence that starts "sent SIGKILL to node 3".
func (sr *scenarioRun) waitCopyOut(n int, within time.Duration, record string) (string, error) {
	sr.copyOutKills++
	sr.counts["kills_waiting_for_copy_out"] = int64(sr.copyOutKills)
	sr.counts["kills_with_copy_out"] = int64(sr.copyOutFound)
	start := time.Now()
	deadline := start.Add(within)
	w := &copyOutWatch{}
	var still []copyOutStream
	found := func(r healthRound) bool {
		if w.again(r.At) {
			return false
		}
		return w.see(sr.copyOutRound(r, n))
	}
	for {
		_, ok, err := sr.waitRoundAfter(start, time.Until(deadline), found)
		if err != nil {
			return "", err
		}
		if !ok {
			return fmt.Sprintf("after %s, in which no stream it leads had its other copies leave the in-sync set", within), nil
		}
		// The round can be a few seconds old: its reads began before it was
		// made. Read the node once more, and kill only if a stream it found is
		// still out. Otherwise go on waiting: the copies are back, or the node
		// no longer says so
		if still = sr.stillOut(n, w.found); len(still) > 0 {
			break
		}
		w.reset()
	}
	ms := time.Since(start).Milliseconds()
	sr.copyOutFound++
	sr.counts["kills_with_copy_out"] = int64(sr.copyOutFound)
	sr.record(record, float64(ms))
	return describeCopyOut(still, ms), nil
}

// describeCopyOut says which streams a kill found out, ms into its wait, as the
// end of a sentence that starts "sent SIGKILL to node 3". It names every one of
// them, and the copies that each one's leader listed as out.
func describeCopyOut(outs []copyOutStream, ms int64) string {
	// Defensive: a stream counts as out only with a copy listed as offline,
	// and the director names each copy that it lists
	peersOf := func(o copyOutStream) string {
		if len(o.peers) == 0 {
			return "not named"
		}
		return strings.Join(o.peers, ", ")
	}
	if len(outs) == 1 {
		return fmt.Sprintf("when stream %s had no current copy but its own, %s into the wait (the other copies: %s)", outs[0].name, fmtMs(ms), peersOf(outs[0]))
	}
	names := make([]string, len(outs))
	others := make([]string, len(outs))
	for i, o := range outs {
		names[i] = o.name
		others[i] = o.name + ": " + peersOf(o)
	}
	return fmt.Sprintf("when streams %s had no current copy but their own, %s into the wait (the other copies: %s)", strings.Join(names, ", "), fmtMs(ms), strings.Join(others, "; "))
}

// copyOutWatch follows the rounds of one wait for a copy out of the in-sync
// set. inARow holds, for each stream, how many rounds in a row that count
// found it current, and found the streams that the round that counted found
// out after two such rounds.
type copyOutWatch struct {
	inARow map[string]int
	last   time.Time
	found  []copyOutStream
}

// again reports whether the round of at was seen already: waitRoundAfter reads
// the newest round twice a second, and a round must count once.
func (w *copyOutWatch) again(at time.Time) bool {
	if !at.IsZero() && at.Equal(w.last) {
		return true
	}
	w.last = at
	return false
}

// see takes the next round, and reports whether it found a stream out after
// two rounds in a row that count found it current, and keeps every such stream
// in found. A round that does not count starts every stream again, and so does
// a round that finds a stream anything but current.
func (w *copyOutWatch) see(st copyOutState) bool {
	if !st.counts {
		w.reset()
		return false
	}
	var found []copyOutStream
	for _, o := range st.outs {
		if w.inARow[o.name] >= 2 {
			found = append(found, o)
		}
	}
	if len(found) > 0 {
		w.found = found
		return true
	}
	next := make(map[string]int, len(st.current))
	for _, name := range st.current {
		next[name] = w.inARow[name] + 1
	}
	w.inARow = next
	return false
}

// reset starts every stream again.
func (w *copyOutWatch) reset() { w.inARow = nil }

// faultsInForce lists the faults that steps have put in force at at, sorted:
// members down or cut off, link and disk faults, and the witness, proxies and
// receivers that a step took away, slowed or made refuse (sr.injected). A kill
// made while any of them is in force is not one failure.
func (sr *scenarioRun) faultsInForce(at time.Time) []string {
	var out []string
	for n := range sr.active {
		if sr.down[n] {
			out = append(out, fmt.Sprintf("node %d is down", n))
		}
		if sr.disconnected[n] {
			out = append(out, fmt.Sprintf("node %d is cut off", n))
		}
	}
	if sr.links != nil {
		out = append(out, sr.links.describe()...)
	}
	for n := range sr.slowed {
		out = append(out, fmt.Sprintf("node %d's disk is slowed", n))
	}
	for n := range sr.filled {
		out = append(out, fmt.Sprintf("node %d's disk is full", n))
	}
	if at.IsZero() {
		at = time.Now()
	}
	for what, until := range sr.injected {
		if until.IsZero() || at.Before(until) {
			out = append(out, what)
		}
	}
	sort.Strings(out)
	return out
}

// inject notes a fault that a step put in force, until until (zero: until a
// step ends it), and endInjected one that a step ended.
func (sr *scenarioRun) inject(what string, until time.Time) {
	if sr.injected == nil {
		sr.injected = map[string]time.Time{}
	}
	sr.injected[what] = until
}

func (sr *scenarioRun) endInjected(what string) { delete(sr.injected, what) }

// copyOutVerdict judges expect.min_kills_with_copy_out from the report's
// counts (waitCopyOut), for a run with the load and one without.
func copyOutVerdict(rep scenarioReport, ex config.ScenarioExpect) []string {
	if reason := judgeCopyOutKills(int(rep.Counts["kills_with_copy_out"]), int(rep.Counts["kills_waiting_for_copy_out"]), ex.MinKillsWithCopyOut); reason != "" {
		return []string{reason}
	}
	return nil
}

// judgeCopyOutKills returns why a run found a copy out of the in-sync set at
// too few of its kills, or "".
func judgeCopyOutKills(found, kills, least int) string {
	if least <= 0 || found >= least {
		return ""
	}
	return fmt.Sprintf("only %d of the %d kills that waited for it found a stream of the killed node with its other copies out of the in-sync set, fewer than min_kills_with_copy_out %d, so the run did not test a kill in that state", found, kills, least)
}
