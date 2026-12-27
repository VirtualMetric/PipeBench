package runner

// The cluster prober reads every director node's loopback /health once a
// second while a cluster scenario runs. Each read says which node that node
// believes leads the cluster (the message queue's meta leader), whether it
// counts a quorum, and who it believes leads each stream. The scenario
// steps wait on these reads, and the leadership analysis at the end looks
// for rounds in which two nodes each named themselves the leader.

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// healthDoc is the part of the director's /health answer the prober reads.
type healthDoc struct {
	Status       string `json:"status"`
	Version      string `json:"version"`
	Node         string `json:"node"`
	StartupPhase string `json:"startup_phase"`
	Components   map[string]struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	} `json:"components"`
	Cluster *struct {
		Size           int    `json:"size"`
		PeersConnected int    `json:"peers_connected"`
		Quorum         string `json:"quorum"`
		MetaLeader     string `json:"meta_leader"`
		Reconfiguring  bool   `json:"reconfiguring"`
		// MembersBehind names the members that do not answer, or that say by
		// their own health check that they do not hold what they should. A
		// stream's leader can call a copy current just after its member
		// restarted with nothing, and the member knows better (VM-9936). The
		// director leaves it out while every member is ready.
		MembersBehind []string `json:"members_behind"`
		// SingleCopyRecords is how many records are on this node only. The
		// director leaves it out while there are none.
		SingleCopyRecords int64 `json:"single_copy_records"`
	} `json:"cluster"`
	JetStream *struct {
		Streams                int `json:"streams"`
		StreamsUnderReplicated int `json:"streams_under_replicated"`
		StreamDetail           []struct {
			Name            string   `json:"name"`
			Leader          string   `json:"leader"`
			DesiredReplicas int      `json:"desired_replicas"`
			ActualReplicas  int      `json:"actual_replicas"`
			OfflinePeers    []string `json:"offline_peers"`
			MaxLag          uint64   `json:"max_lag"`
		} `json:"stream_detail"`
	} `json:"jetstream"`
}

// nodeHealth is one node's state in one round of reads.
type nodeHealth struct {
	Node      int    `json:"node"`
	State     string `json:"state"` // the container's state: running, paused, exited, ...
	Reachable bool   `json:"reachable"`
	Name      string `json:"name,omitempty"`
	Phase     string `json:"phase,omitempty"`
	Version   string `json:"version,omitempty"`
	VMMQ      string `json:"vmmq,omitempty"`
	// Clustered is false for a director that is not in a cluster: it leads
	// itself.
	Clustered     bool              `json:"clustered"`
	MetaLeader    string            `json:"meta_leader,omitempty"`
	Quorum        string            `json:"quorum,omitempty"`
	Peers         int               `json:"peers,omitempty"`
	UnderRepl     int               `json:"under_replicated,omitempty"`
	Reconfiguring bool              `json:"reconfiguring,omitempty"`
	StreamLeaders map[string]string `json:"-"`
	// Copies are the streams the node reports, by name, with their copies
	// as the node sees them, and ExpectedCopies how many copies a stream
	// should have in its cluster: one on every member, five at most
	// (rolling_restart wait_copies).
	Copies         map[string]streamCopies `json:"-"`
	ExpectedCopies int                     `json:"-"`
	// MembersBehind are the members that the node says are behind
	// (cluster.members_behind).
	MembersBehind []string `json:"members_behind,omitempty"`
	// SingleCopyRecords is how many records the node says are on it only
	// (cluster.single_copy_records).
	SingleCopyRecords int64 `json:"single_copy_records,omitempty"`
}

// streamCopies is a stream's copies as one node reports them.
type streamCopies struct {
	Leader          string
	Desired, Actual int
	Offline         int      // copies offline or behind
	OfflinePeers    []string // the names of those copies' servers
	MaxLag          uint64   // how far the furthest copy is behind, in operations
}

// copiesReport is what one node says of a stream's copies, kept with a stretch in
// which the stream had no leader, so that a failed run says where its copies were.
type copiesReport struct {
	Node         int      `json:"node"`
	Desired      int      `json:"desired"`
	Actual       int      `json:"actual"`
	OfflinePeers []string `json:"offline_peers,omitempty"`
}

// copiesLagSlack is how far behind its leader a copy may be and still count
// as caught up, in operations. Under load the leader commits an operation
// once most copies have it, so the slowest copy is often an operation or two
// behind, and the leader reports it as behind.
const copiesLagSlack = 10

// short reports whether the stream lacks a copy: fewer copies than expected,
// or a copy offline or more than copiesLagSlack operations behind. Only the stream's leader tells this right: a
// node that does not lead a stream does not follow the other copies, and
// reports some of them as behind.
func (s streamCopies) short(expected int) bool {
	return s.Desired < expected || s.Actual < s.Desired || (s.Offline > 0 && s.MaxLag > copiesLagSlack)
}

// shortOfWanted is short for the copies that the stream's leader wants (wait_copies with copies:
// wanted, and a rolling action's settle), by a stricter rule than short. The leader counts a copy
// as current only once it holds every entry and is in the in-sync set, and a copy out of that set
// can't take the stream over. A kill of the leader then leaves the stream without a leader until
// the leader is back: a second failure, which the copies don't cover. So:
//   - a stream that wants no copy is short: the director reports 0 when it could not read the
//     stream's settings;
//   - in a stream of 2 copies, a copy that the leader lists in offline_peers makes the stream
//     short, whatever its lag. The leader lists a copy there when the copy is offline or not
//     current, and a copy out of the in-sync set is not current;
//   - in a stream of 3 copies or more, a listed copy makes the stream short only when the stream
//     reports no lag (max_lag 0): such a copy is out of the in-sync set, or offline on a stream
//     that takes no writes. A listed copy with lag is short only past copiesLagSlack operations,
//     as short has it, since the slowest copy is often a few operations behind under load.
//
// The lag alone never makes a stream short: max_lag is the furthest copy's lag, and a copy that
// the leader does not list counts as current however far behind max_lag says a copy is.
func (s streamCopies) shortOfWanted() bool {
	return s.short(s.Desired) || s.Desired == 0 || s.offlineOfWanted()
}

// offlineOfWanted reports whether a copy that the leader calls offline or behind counts against the
// stream by shortOfWanted's rule.
func (s streamCopies) offlineOfWanted() bool {
	return s.Offline > 0 && (s.Desired <= 2 || s.MaxLag == 0)
}

// currentOfWanted is how many of the stream's copies are current by shortOfWanted's rule: as
// currentCopies, but no copy counts that shortOfWanted holds against the stream.
func (s streamCopies) currentOfWanted() int {
	if s.offlineOfWanted() {
		return max(0, s.Actual-s.Offline)
	}
	return currentCopies(s)
}

// copiesWant is what a wait for copies asks for (ScenarioStep.Copies, MinCopies and
// NoSingleCopies).
type copiesWant struct {
	copies string // config.StepCopiesMembers (or "") or config.StepCopiesWanted
	min    int    // with wanted, the fewest copies a stream may want
	// noSingle asks that no node reports a record that is on that node only
	noSingle bool
}

func (w copiesWant) wanted() bool { return w.copies == config.StepCopiesWanted }

// short reports whether a stream that node h leads lacks a copy by w's rule.
func (w copiesWant) short(s streamCopies, h nodeHealth) bool {
	if w.wanted() {
		return s.shortOfWanted() || s.Desired < w.min
	}
	return s.short(h.ExpectedCopies)
}

// maxStreamCopies is the most copies of a stream the director's bus keeps.
const maxStreamCopies = 5

// copiesComplete reports whether every stream has all its copies back in the
// round, as its leader reports them: every stream that a node reports has a
// leader that answered, and that leader reports a copy on every member (five
// at most) and every copy current. A round in which no node reports a stream
// is not complete.
func copiesComplete(r healthRound) bool {
	return copiesCompleteFor(r, copiesWant{})
}

// copiesCompleteFor is copiesComplete for the copies a step waits for (ScenarioStep.Copies and
// MinCopies): with "wanted", each stream needs the copies that its leader wants, not one on every
// member, by shortOfWanted's rule, and at least want.min of them. No node may say that a member is
// behind. A cluster of named nodes that keeps 2 copies of each stream then counts as complete once
// every stream has both, current and in the in-sync set. With want.noSingle, no node may report
// a record that is on that node only.
func copiesCompleteFor(r healthRound, want copiesWant) bool {
	streams := map[string]bool{}
	led := map[string]bool{}
	for _, h := range r.Nodes {
		if !h.Reachable || !h.Clustered {
			continue
		}
		if want.wanted() && len(h.MembersBehind) > 0 {
			return false
		}
		if want.noSingle && h.SingleCopyRecords > 0 {
			return false
		}
		for name, s := range h.Copies {
			streams[name] = true
			if s.Leader != h.Name {
				continue
			}
			if want.short(s, h) {
				return false
			}
			led[name] = true
		}
	}
	if len(streams) == 0 {
		return false
	}
	for name := range streams {
		if !led[name] {
			return false
		}
	}
	return true
}

// selfLeader reports whether the node names itself the leader.
func (h nodeHealth) selfLeader() bool {
	if !h.Reachable {
		return false
	}
	if !h.Clustered {
		return h.Phase == "running"
	}
	return h.MetaLeader != "" && h.MetaLeader == h.Name
}

type healthRound struct {
	At    time.Time    `json:"at"`
	Nodes []nodeHealth `json:"nodes"`
}

// node returns the read of node n in the round.
func (r healthRound) node(n int) (nodeHealth, bool) {
	for _, h := range r.Nodes {
		if h.Node == n {
			return h, true
		}
	}
	return nodeHealth{}, false
}

// claimedLeaders lists the nodes that name themselves the leader.
func claimedLeaders(r healthRound) []int {
	var out []int
	for _, h := range r.Nodes {
		if h.selfLeader() {
			out = append(out, h.Node)
		}
	}
	return out
}

// agreedLeader returns the leader of the round: a node that names itself
// the leader and that more than half of the reachable nodes name too. A
// node that cannot reach the others still names itself for a while after
// it lost the cluster; it is not agreed while the others name someone else.
func agreedLeader(r healthRound) (int, bool) {
	reachable := 0
	votes := map[string]int{}
	for _, h := range r.Nodes {
		if !h.Reachable {
			continue
		}
		reachable++
		if !h.Clustered {
			if h.Phase == "running" {
				votes[h.Name]++
			}
			continue
		}
		if h.MetaLeader != "" {
			votes[h.MetaLeader]++
		}
	}
	best, bestNode := 0, 0
	for _, h := range r.Nodes {
		if !h.selfLeader() {
			continue
		}
		if v := votes[h.Name]; v*2 > reachable && v > best {
			best, bestNode = v, h.Node
		}
	}
	return bestNode, best > 0
}

// streamSelfClaims returns, for each stream, the nodes that name themselves
// its leader in the round.
func streamSelfClaims(r healthRound) map[string][]int {
	out := map[string][]int{}
	for _, h := range r.Nodes {
		if !h.Reachable {
			continue
		}
		for stream, leader := range h.StreamLeaders {
			if leader != "" && leader == h.Name {
				out[stream] = append(out[stream], h.Node)
			}
		}
	}
	return out
}

// agreedLeaderAmong is agreedLeader within a set of nodes: a node of the set
// that names itself the leader and that more than half of the set's reachable
// nodes name too. A split's side uses it, because the other side cannot vote
// there.
func agreedLeaderAmong(r healthRound, nodes []int) (int, bool) {
	in := map[int]bool{}
	for _, n := range nodes {
		in[n] = true
	}
	side := healthRound{At: r.At}
	for _, h := range r.Nodes {
		if in[h.Node] {
			side.Nodes = append(side.Nodes, h)
		}
	}
	return agreedLeader(side)
}

// oneSideLeader returns the leader of a split's sides: the leader that one
// group agrees on, when exactly one group has one and no node outside that
// group names itself the leader. Right after a split, the side of the old
// leader still follows it while the other side may elect its own. That is two
// leaders, not one side leading, so the round does not count.
func oneSideLeader(r healthRound, groups [][]int) (int, []int, bool) {
	var side []int
	leader := 0
	for _, g := range groups {
		l, ok := agreedLeaderAmong(r, g)
		if !ok {
			continue
		}
		if side != nil {
			return 0, nil, false
		}
		side, leader = g, l
	}
	if side == nil {
		return 0, nil, false
	}
	for _, h := range r.Nodes {
		if h.selfLeader() && !slices.Contains(side, h.Node) {
			return 0, nil, false
		}
	}
	return leader, side, true
}

// splitInterval is a stretch of rounds in which two or more nodes named
// themselves the leader.
type splitInterval struct {
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	Nodes   []int     `json:"nodes"`
	Rounds  int       `json:"rounds"`
	Stream  string    `json:"stream,omitempty"`
	LastsMs int64     `json:"lasts_ms"`
	// Copies is, for a stretch in which a stream had no leader, what each node that
	// reported the stream said of its copies when the stretch began. Those nodes are
	// the stream's copies that were up.
	Copies []copiesReport `json:"copies,omitempty"`
}

type leadershipStats struct {
	Rounds             int             `json:"rounds"`
	MaxSelfClaimed     int             `json:"max_self_claimed_leaders"`
	SplitBrainMs       int64           `json:"split_brain_ms"`
	SplitIntervals     []splitInterval `json:"split_intervals,omitempty"`
	MaxStreamClaims    int             `json:"max_stream_self_claims"`
	StreamSplitMs      int64           `json:"stream_split_ms"`
	StreamSplits       []splitInterval `json:"stream_splits,omitempty"`
	LeaderChanges      int             `json:"leader_changes"`
	LeaderlessRoundsMs int64           `json:"leaderless_ms"`
	// StreamLeaderlessMs is the longest time one stream of a cluster had no
	// leader: every reachable node that reported the stream named none. It is
	// measured like the split intervals, from the first round of a stretch to
	// the round after its last. StreamLeaderless is that stretch.
	StreamLeaderlessMs int64          `json:"stream_leaderless_ms"`
	StreamLeaderless   *splitInterval `json:"stream_leaderless,omitempty"`
	// StreamsReported is the most streams the clustered nodes reported in one
	// round. Zero means the leaderless time measured nothing.
	StreamsReported int `json:"streams_reported"`
}

// analyzeLeadership measures, over consecutive rounds, how long two or more
// nodes named themselves the cluster's leader (and each stream's). A
// stretch lasts from its first round to the round after its last, which is
// the most the overlap can have lasted given one read per round. A stream
// still without a leader in the last round has no round after it: its
// stretch lasts until end, the time the rounds were read, or until the last
// round when end is zero or earlier.
func analyzeLeadership(rounds []healthRound, end time.Time) leadershipStats {
	var st leadershipStats
	st.Rounds = len(rounds)
	var open *splitInterval
	streamOpen := map[string]*splitInterval{}
	leaderlessOpen := map[string]*splitInterval{}
	prevLeader := 0

	closeAt := func(iv *splitInterval, at time.Time) splitInterval {
		iv.To = at
		iv.LastsMs = at.Sub(iv.From).Milliseconds()
		return *iv
	}

	for i, r := range rounds {
		next := r.At
		if i+1 < len(rounds) {
			next = rounds[i+1].At
		}
		claims := claimedLeaders(r)
		if len(claims) > st.MaxSelfClaimed {
			st.MaxSelfClaimed = len(claims)
		}
		if len(claims) >= 2 {
			if open == nil {
				open = &splitInterval{From: r.At, Nodes: claims}
			}
			open.Rounds++
		} else if open != nil {
			iv := closeAt(open, r.At)
			st.SplitIntervals = append(st.SplitIntervals, iv)
			st.SplitBrainMs += iv.LastsMs
			open = nil
		}

		if l, ok := agreedLeader(r); ok {
			if prevLeader != 0 && l != prevLeader {
				st.LeaderChanges++
			}
			prevLeader = l
		} else if len(r.Nodes) > 0 {
			st.LeaderlessRoundsMs += next.Sub(r.At).Milliseconds()
		}

		claimsByStream := streamSelfClaims(r)
		for stream, nodes := range claimsByStream {
			if len(nodes) > st.MaxStreamClaims {
				st.MaxStreamClaims = len(nodes)
			}
			if len(nodes) >= 2 {
				if streamOpen[stream] == nil {
					streamOpen[stream] = &splitInterval{From: r.At, Nodes: nodes, Stream: stream}
				}
				streamOpen[stream].Rounds++
			}
		}
		for stream, iv := range streamOpen {
			if len(claimsByStream[stream]) < 2 {
				done := closeAt(iv, r.At)
				st.StreamSplits = append(st.StreamSplits, done)
				st.StreamSplitMs += done.LastsMs
				delete(streamOpen, stream)
			}
		}

		reported, led := streamLeadership(r)
		st.StreamsReported = max(st.StreamsReported, len(reported))
		for stream := range reported {
			if led[stream] {
				if iv := leaderlessOpen[stream]; iv != nil {
					st.noteLeaderless(closeAt(iv, r.At))
					delete(leaderlessOpen, stream)
				}
				continue
			}
			if leaderlessOpen[stream] == nil {
				leaderlessOpen[stream] = &splitInterval{From: r.At, Stream: stream, Copies: streamReports(r, stream)}
			}
			iv := leaderlessOpen[stream]
			iv.Rounds++
			for _, n := range streamReporters(r, stream) {
				if !slices.Contains(iv.Nodes, n) {
					iv.Nodes = append(iv.Nodes, n)
				}
			}
			slices.Sort(iv.Nodes)
		}
		// A stream no reachable node reports any more is not known to lack a
		// leader: its stretch ends here.
		for stream, iv := range leaderlessOpen {
			if !reported[stream] {
				st.noteLeaderless(closeAt(iv, r.At))
				delete(leaderlessOpen, stream)
			}
		}
	}
	if len(rounds) > 0 {
		until := rounds[len(rounds)-1].At
		if end.After(until) {
			until = end
		}
		for _, iv := range leaderlessOpen {
			st.noteLeaderless(closeAt(iv, until))
		}
	}
	if open != nil && len(rounds) > 0 {
		iv := closeAt(open, rounds[len(rounds)-1].At)
		st.SplitIntervals = append(st.SplitIntervals, iv)
		st.SplitBrainMs += iv.LastsMs
	}
	for _, iv := range streamOpen {
		done := closeAt(iv, rounds[len(rounds)-1].At)
		st.StreamSplits = append(st.StreamSplits, done)
		st.StreamSplitMs += done.LastsMs
	}
	sort.Slice(st.StreamSplits, func(i, j int) bool { return st.StreamSplits[i].From.Before(st.StreamSplits[j].From) })
	return st
}

// noteLeaderless keeps the longest stretch a stream had no leader.
func (st *leadershipStats) noteLeaderless(iv splitInterval) {
	if iv.LastsMs > st.StreamLeaderlessMs || st.StreamLeaderless == nil {
		st.StreamLeaderlessMs = iv.LastsMs
		st.StreamLeaderless = &iv
	}
}

// streamLeadership returns the streams that the round's reachable clustered
// nodes report, and those of them that at least one of those nodes names a
// leader for. A director that is not in a cluster leads its streams itself
// and names no leader, so it is left out.
func streamLeadership(r healthRound) (reported, led map[string]bool) {
	reported, led = map[string]bool{}, map[string]bool{}
	for _, h := range r.Nodes {
		if !h.Reachable || !h.Clustered {
			continue
		}
		for stream, leader := range h.StreamLeaders {
			reported[stream] = true
			if leader != "" {
				led[stream] = true
			}
		}
	}
	return reported, led
}

// streamReporters returns the reachable clustered nodes that report the stream in
// the round, in order.
func streamReporters(r healthRound, stream string) []int {
	var nodes []int
	for _, h := range r.Nodes {
		if !h.Reachable || !h.Clustered {
			continue
		}
		if _, ok := h.StreamLeaders[stream]; ok {
			nodes = append(nodes, h.Node)
		}
	}
	slices.Sort(nodes)
	return nodes
}

// streamReports returns what each reachable clustered node that reports the stream
// in the round says of its copies, in the order of the nodes.
func streamReports(r healthRound, stream string) []copiesReport {
	var out []copiesReport
	for _, h := range r.Nodes {
		if !h.Reachable || !h.Clustered {
			continue
		}
		c, ok := h.Copies[stream]
		if !ok {
			if _, reports := h.StreamLeaders[stream]; !reports {
				continue
			}
		}
		out = append(out, copiesReport{Node: h.Node, Desired: c.Desired, Actual: c.Actual, OfflinePeers: c.OfflinePeers})
	}
	slices.SortFunc(out, func(a, b copiesReport) int { return a.Node - b.Node })
	return out
}

// clusterProbe reads every node's /health in rounds until stopped.
type clusterProbe struct {
	containers []string // index = node-1
	interval   time.Duration

	mu     sync.Mutex
	rounds []healthRound

	cancel context.CancelFunc
	done   chan struct{}
}

func newClusterProbe(containers []string, interval time.Duration) *clusterProbe {
	return &clusterProbe{containers: containers, interval: interval}
}

func (p *clusterProbe) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	p.cancel = cancel
	p.done = make(chan struct{})
	go func() {
		defer close(p.done)
		for {
			r := readHealthRound(ctx, p.containers)
			p.mu.Lock()
			p.rounds = append(p.rounds, r)
			p.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-time.After(p.interval):
			}
		}
	}()
}

func (p *clusterProbe) stop() {
	if p.cancel != nil {
		p.cancel()
		<-p.done
	}
}

// latest returns the newest round, or false before the first one.
func (p *clusterProbe) latest() (healthRound, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.rounds) == 0 {
		return healthRound{}, false
	}
	return p.rounds[len(p.rounds)-1], true
}

// since returns the rounds read at or after t.
func (p *clusterProbe) since(t time.Time) []healthRound {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []healthRound
	for _, r := range p.rounds {
		if !r.At.Before(t) {
			out = append(out, r)
		}
	}
	return out
}

func (p *clusterProbe) all() []healthRound {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]healthRound(nil), p.rounds...)
}

// containerStates returns each container's state (running, paused, exited,
// created) from one `docker ps -a` call.
func containerStates(ctx context.Context, containers []string) map[string]string {
	out := map[string]string{}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(cctx, "docker", "ps", "-a", "--filter", "name=^bench-subject-", "--format", "{{.Names}}|{{.State}}").Output()
	if err != nil {
		return out
	}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		name, state, ok := strings.Cut(strings.TrimSpace(line), "|")
		if ok {
			out[name] = state
		}
	}
	for _, c := range containers {
		if _, ok := out[c]; !ok {
			out[c] = "absent"
		}
	}
	return out
}

// readHealthRound reads every running node's /health at once.
func readHealthRound(ctx context.Context, containers []string) healthRound {
	round := healthRound{At: time.Now()}
	states := containerStates(ctx, containers)
	results := make([]nodeHealth, len(containers))
	var wg sync.WaitGroup
	for i, c := range containers {
		results[i] = nodeHealth{Node: i + 1, State: states[c]}
		if states[c] != "running" {
			continue
		}
		wg.Add(1)
		go func(i int, c string) {
			defer wg.Done()
			results[i] = readNodeHealth(ctx, i+1, c)
			results[i].State = "running"
		}(i, c)
	}
	wg.Wait()
	for _, h := range results {
		if h.State == "absent" {
			continue
		}
		round.Nodes = append(round.Nodes, h)
	}
	return round
}

// readNodeHealth reads one node's /health through docker exec: the endpoint
// listens on the container's loopback only.
func readNodeHealth(ctx context.Context, n int, container string) nodeHealth {
	h := nodeHealth{Node: n}
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(cctx, "docker", "exec", container,
		"wget", "-qO-", "-T", "2", "http://127.0.0.1:15551/health").Output()
	if err != nil {
		return h
	}
	return parseNodeHealth(n, raw)
}

// parseNodeHealth reads node n's /health answer.
func parseNodeHealth(n int, raw []byte) nodeHealth {
	h := nodeHealth{Node: n}
	var doc healthDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return h
	}
	h.Reachable = true
	h.Name = doc.Node
	if h.Name == "" {
		h.Name = strconv.Itoa(n)
	}
	h.Phase = doc.StartupPhase
	h.Version = doc.Version
	if c, ok := doc.Components["vmmq"]; ok {
		h.VMMQ = c.Status
	}
	if doc.Cluster != nil {
		h.Clustered = true
		h.MetaLeader = doc.Cluster.MetaLeader
		h.Quorum = doc.Cluster.Quorum
		h.Peers = doc.Cluster.PeersConnected
		h.Reconfiguring = doc.Cluster.Reconfiguring
		h.MembersBehind = doc.Cluster.MembersBehind
		h.SingleCopyRecords = doc.Cluster.SingleCopyRecords
	}
	if doc.JetStream != nil {
		h.UnderRepl = doc.JetStream.StreamsUnderReplicated
		h.StreamLeaders = map[string]string{}
		h.ExpectedCopies = 1
		if doc.Cluster != nil {
			h.ExpectedCopies = max(1, min(doc.Cluster.Size, maxStreamCopies))
		}
		h.Copies = map[string]streamCopies{}
		for _, s := range doc.JetStream.StreamDetail {
			h.StreamLeaders[s.Name] = s.Leader
			h.Copies[s.Name] = streamCopies{Leader: s.Leader, Desired: s.DesiredReplicas, Actual: s.ActualReplicas, Offline: len(s.OfflinePeers),
				OfflinePeers: s.OfflinePeers, MaxLag: s.MaxLag}
		}
	}
	return h
}

// describeRound renders a round in one line for the console and the report.
func describeRound(r healthRound) string {
	parts := make([]string, 0, len(r.Nodes))
	for _, h := range r.Nodes {
		switch {
		case h.State != "running":
			parts = append(parts, fmt.Sprintf("n%d:%s", h.Node, h.State))
		case !h.Reachable:
			parts = append(parts, fmt.Sprintf("n%d:no-answer", h.Node))
		case !h.Clustered:
			parts = append(parts, fmt.Sprintf("n%d:%s/standalone", h.Node, h.Phase))
		default:
			ml := h.MetaLeader
			if ml == "" {
				ml = "-"
			}
			parts = append(parts, fmt.Sprintf("n%d:%s/leader=%s/q=%s/ur=%d", h.Node, h.Phase, ml, h.Quorum, h.UnderRepl))
		}
	}
	return strings.Join(parts, " ")
}

// describeCopies renders, for each reachable node in a cluster, how many
// streams it leads, and how many of those lack a copy by want's rule
// (wait_copies, rolling_restart wait_copies). With copies: wanted, it also
// names each short stream with its copies, the copies that are not current and
// their lag, and the members that a node says are behind. With noSingle, it says
// how many records are on one node only.
func describeCopies(r healthRound, want copiesWant) string {
	parts := make([]string, 0, len(r.Nodes))
	var shortNames, behind []string
	for _, h := range r.Nodes {
		switch {
		case !h.Reachable:
			parts = append(parts, fmt.Sprintf("n%d:no-answer", h.Node))
		case !h.Clustered:
			parts = append(parts, fmt.Sprintf("n%d:standalone", h.Node))
		default:
			leads, short := 0, 0
			for name, s := range h.Copies {
				if s.Leader != h.Name {
					continue
				}
				leads++
				if want.short(s, h) {
					short++
					if want.wanted() {
						shortNames = append(shortNames, describeShortStream(name, h.Node, s))
					}
				}
			}
			parts = append(parts, fmt.Sprintf("n%d:leads %d streams, %d short of copies", h.Node, leads, short))
			if want.wanted() && len(h.MembersBehind) > 0 {
				behind = append(behind, fmt.Sprintf("n%d says these members are behind: %s", h.Node, strings.Join(h.MembersBehind, "; ")))
			}
			if want.noSingle && h.SingleCopyRecords > 0 {
				behind = append(behind, fmt.Sprintf("%d records are on n%d only", h.SingleCopyRecords, h.Node))
			}
		}
	}
	if unled := streamsWithoutLeader(r); len(unled) > 0 {
		parts = append(parts, "no node leads "+strings.Join(unled, ", "))
	}
	if len(shortNames) > 0 {
		sort.Strings(shortNames)
		parts = append(parts, "short: "+strings.Join(shortNames, ", "))
	}
	return strings.Join(append(parts, behind...), " ")
}

// describeShortStream names a stream that the node leads and that lacks a copy: how many copies it
// wants and has, and which copies are offline or behind, with the furthest one's lag.
func describeShortStream(name string, node int, s streamCopies) string {
	d := fmt.Sprintf("%s (n%d leads it: %d of %d copies", name, node, s.Actual, s.Desired)
	if len(s.OfflinePeers) > 0 {
		d += fmt.Sprintf(", not current: %s, lag %d", strings.Join(s.OfflinePeers, " "), s.MaxLag)
	} else if s.Offline > 0 {
		d += fmt.Sprintf(", %d not current, lag %d", s.Offline, s.MaxLag)
	}
	return d + ")"
}

// twiceInARow wraps ok so that it holds once two rounds in a row satisfy it. A round
// can be a few seconds old when the step after a wait acts on it, and a copy can
// fall out of the in-sync set in that time, so a wait for copies asks twice.
// waitRoundAfter reads the newest round twice a second and can see the same round
// again: a round counts once, and a round that fails ok starts the count again.
func twiceInARow(ok func(healthRound) bool) func(healthRound) bool {
	var last time.Time
	inARow := 0
	return func(r healthRound) bool {
		if !r.At.IsZero() && r.At.Equal(last) {
			return inARow >= 2
		}
		last = r.At
		if ok(r) {
			inARow++
		} else {
			inARow = 0
		}
		return inARow >= 2
	}
}

// streamsWithoutLeader names, in order, the streams that a node reports in the
// round and that no node that answered says it leads.
func streamsWithoutLeader(r healthRound) []string {
	led := map[string]bool{}
	seen := map[string]bool{}
	for _, h := range r.Nodes {
		if !h.Reachable || !h.Clustered {
			continue
		}
		for name, s := range h.Copies {
			seen[name] = true
			if s.Leader == h.Name {
				led[name] = true
			}
		}
	}
	var unled []string
	for name := range seen {
		if !led[name] {
			unled = append(unled, name)
		}
	}
	sort.Strings(unled)
	return unled
}
