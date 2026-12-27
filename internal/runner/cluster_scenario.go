package runner

// director_cluster_scenario_correctness: drive a director cluster through a
// list of steps (cluster.scenario.steps) under a steady load, measure what
// the cluster does at each step, and check at the end that every record the
// cluster acknowledged arrived.
//
// The load is the http_ack generator. It posts numbered lines to the nodes'
// HTTP device and counts a line only once a post that carried it was
// answered 2xx, retrying a refused post on the next node. The receiver
// tracks which numbered lines arrived (RECEIVER_TRACK_SEQ), so loss is
// exact: acknowledged lines that never arrived. Duplicates are reported.
// A case with several receivers (`receivers:`, one per target of the
// route) needs every acknowledged line at each of them, and its delivery
// steps, timelines and latencies read the first one.
//
// A prober reads every node's /health once a second (cluster_probe.go). The
// waits read it to see a leader, a healthy cluster or a lost one, and the
// leadership analysis counts the time two nodes both named themselves the
// leader.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
	"github.com/VirtualMetric/PipeBench/internal/orchestrator"
	"github.com/VirtualMetric/PipeBench/internal/results"
)

// wait_delivery counts only lines sent at least deliveryMargin after the
// disruption, and needs deliveryLines of them: a tenth of a second of the
// cases' load of 1,000 lines a second.
const (
	deliveryMargin = time.Second
	deliveryLines  = 100
)

// scenarioStepReport is what one step did, for the report.
type scenarioStepReport struct {
	Index      int       `json:"index"`
	Do         string    `json:"do"`
	Node       int       `json:"node,omitempty"`
	Start      time.Time `json:"start"`
	DurationMs int64     `json:"duration_ms"`
	OK         bool      `json:"ok"`
	Soft       bool      `json:"soft,omitempty"`
	Detail     string    `json:"detail,omitempty"`
}

// scenarioEvent is a disruption: delivery and latency are measured after it.
type scenarioEvent struct {
	Step int       `json:"step"`
	Do   string    `json:"do"`
	Node int       `json:"node,omitempty"`
	At   time.Time `json:"at"`
	// Filled in at the end from the receiver's timeline and latency.
	GapMs        int64         `json:"delivery_gap_ms"`
	ResumeMs     int64         `json:"delivery_resumed_after_ms"`
	LatencyAfter *latencyStats `json:"latency_of_lines_sent_next_60s,omitempty"`
}

type scenarioMark struct {
	Label string    `json:"label"`
	At    time.Time `json:"at"`
}

// pendingCount is one count_pending step: the lines sent before a mark that
// were still on their way when the step ran.
type pendingCount struct {
	// Step is the index of the count_pending step in the case's steps.
	Step int `json:"step"`
	// Receiver is the receiver the step counts at: the case's first one.
	Receiver   string    `json:"receiver,omitempty"`
	Name       string    `json:"name"`
	Mark       string    `json:"mark"`
	SentBefore time.Time `json:"sent_before"`
	CountedAt  time.Time `json:"counted_at"`
	// Arrived is how many lines sent before the mark had arrived at the step.
	Arrived int64 `json:"arrived_at_step"`
	// ArrivedLater is how many more arrived after the step, counted after
	// the drain: the lines that were still on their way at the step. It is
	// nil when the count after the drain could not be read, and Unread then
	// says why.
	ArrivedLater *int64 `json:"arrived_later,omitempty"`
	Unread       string `json:"unread,omitempty"`
	// Min is the fewest lines sent before the mark that must have reached the
	// receiver only after the step (the step's min): lines still on their way,
	// in the cluster or in the client. Soft makes a count below it a note.
	Min  *int64 `json:"min,omitempty"`
	Soft bool   `json:"soft,omitempty"`
}

// judgePending returns why a count_pending count fails the run, or "". A count
// that could not be read after the drain fails it, with or without a min: the
// run can't say how many lines were still on their way at the step, and a case
// with a min can't say that the records it needed were there. A count below
// the step's min fails it too.
func judgePending(p pendingCount) string {
	if p.ArrivedLater == nil {
		at := "the receiver"
		if p.Receiver != "" {
			at = "receiver " + p.Receiver
		}
		reason := fmt.Sprintf("step %d (count_pending %s): could not read the counts of %s after the drain, so the lines still on their way at the step were not counted", p.Step, p.Name, at)
		if p.Min != nil {
			reason += fmt.Sprintf(" and min %d is not known to hold", *p.Min)
		}
		if p.Unread != "" {
			reason += ": " + p.Unread
		}
		return reason
	}
	if p.Min == nil {
		return ""
	}
	if *p.ArrivedLater < *p.Min {
		return fmt.Sprintf("%s: %d lines sent before mark %q were still on their way at the step, in the cluster or in the client, fewer than min %d",
			p.Name, *p.ArrivedLater, p.Mark, *p.Min)
	}
	return ""
}

// arrivedCheck is one expect_arrived step: the lines sent between two marks
// that must, or must not, reach a receiver. The step only names the window.
// The run counts after the drain, so that a line still on its way at the step
// counts too.
type arrivedCheck struct {
	Name       string    `json:"name"`
	Receiver   string    `json:"receiver,omitempty"`
	SentAfter  string    `json:"sent_after"`
	SentBefore string    `json:"sent_before"`
	From       time.Time `json:"from"`
	To         time.Time `json:"to"`
	Min        *int64    `json:"min,omitempty"`
	Max        *int64    `json:"max,omitempty"`
	CompareTo  string    `json:"compare_to,omitempty"`
	MinShare   *float64  `json:"min_share,omitempty"`
	MaxShare   *float64  `json:"max_share,omitempty"`
	Soft       bool      `json:"soft,omitempty"`
	// Arrived is how many of the window's lines reached the receiver, counted
	// after the drain. It is nil when the receiver could not be read.
	Arrived *int64 `json:"arrived,omitempty"`
	// ComparedArrived is how many of the window's lines reached the
	// compare_to receiver, when the step names one.
	ComparedArrived *int64 `json:"compared_arrived,omitempty"`

	port        int
	comparePort int
}

// judgeArrived returns why an expect_arrived count fails its bounds, or "".
// compared is what the compare_to receiver got of the window, and is read
// only when the step names one.
func judgeArrived(c arrivedCheck, arrived, compared int64) string {
	at := ""
	if c.Receiver != "" {
		at = " at receiver " + c.Receiver
	}
	switch {
	case c.Min != nil && arrived < *c.Min:
		return fmt.Sprintf("%s: %d lines sent between marks %q and %q arrived%s, fewer than min %d", c.Name, arrived, c.SentAfter, c.SentBefore, at, *c.Min)
	case c.Max != nil && arrived > *c.Max:
		return fmt.Sprintf("%s: %d lines sent between marks %q and %q arrived%s, more than max %d", c.Name, arrived, c.SentAfter, c.SentBefore, at, *c.Max)
	}
	if c.CompareTo == "" || (c.MinShare == nil && c.MaxShare == nil) {
		return ""
	}
	// No line of the window reached the receiver the share is of, so there
	// is nothing to compare with: the window tested nothing.
	if compared == 0 {
		return fmt.Sprintf("%s: no line sent between marks %q and %q reached receiver %s, so the share%s is not known", c.Name, c.SentAfter, c.SentBefore, c.CompareTo, at)
	}
	share := float64(arrived) / float64(compared)
	switch {
	case c.MinShare != nil && share < *c.MinShare:
		return fmt.Sprintf("%s: %d lines sent between marks %q and %q arrived%s, %.3f of the %d that reached receiver %s, less than min_share %v",
			c.Name, arrived, c.SentAfter, c.SentBefore, at, share, compared, c.CompareTo, *c.MinShare)
	case c.MaxShare != nil && share > *c.MaxShare:
		return fmt.Sprintf("%s: %d lines sent between marks %q and %q arrived%s, %.3f of the %d that reached receiver %s, more than max_share %v",
			c.Name, arrived, c.SentAfter, c.SentBefore, at, share, compared, c.CompareTo, *c.MaxShare)
	}
	return ""
}

// receiverReadLimit is the longest that one read of a receiver's counts may
// take: its /metrics, /latency or /seqcheck. The receiver sorts every latency
// sample it holds to answer /latency, and /metrics when it tracks sequence
// numbers. That takes about 8 seconds at 30 million lines on 4 CPUs, and longer
// while the receiver is still taking lines, so a read that is slow but answers
// within this limit counts as read.
//
// afterDrainRetry is how long such a read at the end of the drain, or after it,
// is tried again before the run gives up on it. A receiver that does not
// answer for a few seconds is normal. With these two, a receiver that takes the
// connection and never answers gets two tries. Tests shorten both.
var (
	receiverReadLimit = 20 * time.Second
	afterDrainRetry   = 30 * time.Second
)

// readAfterDrain tries read until it succeeds or window has passed, and
// returns the last error (retryRead).
func (sr *scenarioRun) readAfterDrain(window time.Duration, read func(ctx context.Context) error) error {
	return retryRead(sr.ctx, window, read)
}

// retryRead tries read until it succeeds or window has passed, and returns the
// last error. Each try may take receiverReadLimit at most, and the tries are a
// second apart. A try that is under way when window ends may finish. parent
// ends the tries early.
func retryRead(parent context.Context, window time.Duration, read func(ctx context.Context) error) error {
	if parent == nil {
		parent = context.Background()
	}
	deadline := time.Now().Add(window)
	for {
		ctx, cancel := context.WithTimeout(parent, receiverReadLimit)
		err := read(ctx)
		cancel()
		if err == nil || !time.Now().Before(deadline) {
			return err
		}
		if sleepErr := sleepCtx(parent, min(time.Second, time.Until(deadline))); sleepErr != nil {
			return err
		}
	}
}

// countPendingAfterDrain counts each count_pending step again, now that every
// line that will arrive has arrived: the lines that arrived after the step
// were still on their way when it ran. A count that can't be read, or that is
// below the step's min, fails the run, or is a note when the step is soft.
func (sr *scenarioRun) countPendingAfterDrain() {
	for i := range sr.pending {
		p := &sr.pending[i]
		var ls latencyStats
		err := sr.readAfterDrain(afterDrainRetry, func(ctx context.Context) error {
			return receiverGetCtx(ctx, sr.recvPort, latencyPath(time.Time{}, p.SentBefore), &ls)
		})
		if err != nil {
			p.Unread = err.Error()
			fmt.Printf("  %s: could not be counted after the drain (%v)\n", p.Name, err)
		} else {
			later := arrivedSince(p.Arrived, int64(ls.Count))
			p.ArrivedLater = &later
			fmt.Printf("  %s: %d lines sent before mark %q were still on their way at %s and arrived after it\n",
				p.Name, later, p.Mark, p.CountedAt.UTC().Format("15:04:05.000"))
		}
		if reason := judgePending(*p); reason != "" {
			if p.Soft {
				sr.notes = append(sr.notes, reason)
			} else {
				sr.failures = append(sr.failures, reason)
			}
		}
	}
}

// arrivedSince is how many lines arrived between a count_pending step and
// the end of the run, from the two counts of lines sent before its mark. The
// receiver counts each line once, at its first arrival, so the count cannot
// fall; a smaller second count would mean a restarted receiver, and reads 0.
func arrivedSince(atStep, atEnd int64) int64 {
	return max(atEnd-atStep, 0)
}

// markAt returns the time of the latest mark with the label.
func (sr *scenarioRun) markAt(label string) (time.Time, bool) {
	for i := len(sr.marks) - 1; i >= 0; i-- {
		if sr.marks[i].Label == label {
			return sr.marks[i].At, true
		}
	}
	return time.Time{}, false
}

type latencyStats struct {
	Count     int     `json:"count"`
	P50Ms     float64 `json:"p50_ms"`
	P95Ms     float64 `json:"p95_ms"`
	P99Ms     float64 `json:"p99_ms"`
	MaxMs     float64 `json:"max_ms"`
	MaxSentNs int64   `json:"max_sent_ns,omitempty"`
}

type seqCheckResult struct {
	Acked          int64    `json:"acked"`
	ReceivedAcked  int64    `json:"received_of_acked"`
	Missing        int64    `json:"missing"`
	Extra          int64    `json:"extra"`
	Unique         int64    `json:"unique"`
	Duplicates     int64    `json:"duplicates"`
	Repeats        int64    `json:"repeats"`
	Resends        int64    `json:"resends"`
	TriesMarked    bool     `json:"tries_marked"`
	Unparsed       int64    `json:"unparsed"`
	Cut            int64    `json:"cut"`
	UnexpectedConn []string `json:"unexpected_conns,omitempty"`
	Conns          map[string]struct {
		Acked         int64      `json:"acked"`
		Received      int64      `json:"received"`
		Missing       int64      `json:"missing"`
		Extra         int64      `json:"extra"`
		MissingRanges [][2]int64 `json:"missing_ranges,omitempty"`
		// MissingSentNs: for each missing range, when the last line before it
		// and the first line after it that arrived were sent, in unix nanos
		// (0: not known)
		MissingSentNs [][2]int64 `json:"missing_sent_ns,omitempty"`
	} `json:"conns"`
	// Quiet is set by the drain, not by the receiver: the drain ended because no
	// acknowledged line had arrived for the quiet time (drainSeqCheck).
	Quiet bool `json:"-"`
}

type receiverTimeline struct {
	StartNs  int64   `json:"start_ns"`
	BucketMs int64   `json:"bucket_ms"`
	Unique   []int32 `json:"unique"`
	All      []int32 `json:"all"`
}

// generatorAck is the http_ack summary in the generator's final JSON.
type generatorAck struct {
	LinesSent int64 `json:"lines_sent"`
	Ack       *struct {
		Targets        []string         `json:"targets"`
		LinesAcked     int64            `json:"lines_acked"`
		LinesUnacked   int64            `json:"lines_unacked"`
		Requests       int64            `json:"requests"`
		Failures       int64            `json:"failures"`
		Failovers      int64            `json:"failovers"`
		StatusCounts   map[string]int64 `json:"status_counts"`
		AckedPerConn   map[string]int64 `json:"acked_per_conn"`
		AckedPerTarget map[string]int64 `json:"acked_per_target"`
		MaxAckStallMs  int64            `json:"max_ack_stall_ms"`
		AckLatency     *struct {
			Count int   `json:"count"`
			P50   int64 `json:"p50"`
			P95   int64 `json:"p95"`
			P99   int64 `json:"p99"`
			Max   int64 `json:"max"`
		} `json:"ack_latency_ms"`
		AckLatencyMaxPerSec []int64 `json:"ack_latency_max_ms_per_second"`
		// UntoldResends is the lines that the generator may have put twice
		// under one try mark, once its marks stopped at 63 (kinesis_ack, s3_ack)
		UntoldResends int64 `json:"untold_resends"`
		// Rotations is how many times file_ack rotated its files, and
		// RotationAsked says that it was asked to rotate them
		Rotations     int64 `json:"rotations"`
		RotationAsked bool  `json:"rotation_asked"`
		// RotationMode is how it rotated them: create or copytruncate
		RotationMode string `json:"rotation_mode"`
	} `json:"ack"`
}

// noRotationFailure is why a run whose generator was asked to rotate its files,
// and rotated none, fails, or "" when it rotated them or was not asked to. Such a
// run judges the subject without the rotations that its case is about, as after a
// setting that the generator did not take.
func noRotationFailure(g *generatorAck) string {
	if g == nil || g.Ack == nil || !g.Ack.RotationAsked || g.Ack.Rotations > 0 {
		return ""
	}

	return "the generator was asked to rotate its files (GENERATOR_FILE_ROTATE_EVERY) and rotated none, so the run did not test a rotation"
}

// untoldResendsFailure is why a run whose generator may have put lines twice
// under one try mark fails, or "" when it did not. The receivers count such
// copies as the subject's repeats, so the run can't judge the subject.
func untoldResendsFailure(g *generatorAck) string {
	if g == nil || g.Ack == nil || g.Ack.UntoldResends == 0 {
		return ""
	}

	return fmt.Sprintf("the generator may have put %d lines twice under one try mark: a batch needed more tries than its marks tell apart (63), so the receivers can't tell those copies from the subject's repeats", g.Ack.UntoldResends)
}

// genProgress is the last PROGRESS line the http_ack generator wrote.
type genProgress struct {
	At       time.Time
	Acked    int64
	Failures int64
	Pending  int64
	// LastAck is when the client last got a 2xx; zero before the first one.
	LastAck time.Time
	// AckedPerTarget is how many records each target confirmed, by the
	// target as the generator's target list names it. It is nil on the
	// progress lines of a generator older than PipeBench v0.4.17, which did
	// not report it.
	AckedPerTarget map[string]int64
}

var (
	progressRE = regexp.MustCompile(`PROGRESS t_ms=(\d+) acked=(\d+) unacked=\d+ requests=\d+ failures=(\d+) failovers=\d+ pending=(\d+) last_ack_ns=(\d+)`)
	// The counts per target are a JSON object, which holds no space, ahead
	// of last_error, whose text can hold anything.
	progressPerTargetRE = regexp.MustCompile(` acked_per_target=(\{[^ ]*\})`)
)

type scenarioRun struct {
	r       *Runner
	ctx     context.Context
	tc      *config.TestCase
	sc      *config.ScenarioConfig
	subject config.Subject
	orch    orchestrator.Orchestrator

	containers []string     // every node container, index = node-1, spares included
	active     map[int]bool // the nodes that are cluster members now
	size       int          // the cluster size the node configs name
	tmpDir     string
	configSrc  string
	network    string
	// receivers are the run's receivers, in the case's order. recvPort is
	// the first one's port: the delivery steps, the timelines and the
	// latencies read that receiver.
	receivers []scenarioReceiver
	recvPort  int

	probe *clusterProbe

	// links holds the link faults the steps have put in force, and filled
	// the nodes whose disk a fill_disk step filled.
	links  *linkFaults
	filled map[int]bool
	// slowed holds the disk limits slow_disk steps put in force, by node.
	slowed map[int]diskLimit

	names        map[string]int
	disconnected map[int]bool
	// down holds the members a step took out of service on purpose (killed,
	// stopped, paused). Every other member must be up for the cluster to be
	// healthy, so a probe round taken while a start was still under way
	// cannot pass for a healthy cluster.
	down           map[int]bool
	lastDisruption time.Time
	// disruptionAcked is the client's acknowledged line count at the last
	// disruption. disruptionAckedOK is false when it could not be read.
	disruptionAcked   int64
	disruptionAckedOK bool
	upAt              time.Time
	loadStarted       time.Time
	// stepsEnded is when the last step ended: from then on no step takes a
	// node down, and a node that stops has stopped by itself (stoppedByItself)
	stepsEnded time.Time

	steps    []scenarioStepReport
	events   []scenarioEvent
	marks    []scenarioMark
	pending  []pendingCount
	arrived  []arrivedCheck
	refused  []scenarioRefusal
	measures map[string]float64
	counts   map[string]int64
	failures []string
	notes    []string

	imageID     string
	imageLabels map[string]string

	// copyOutKills counts the kills that waited for a copy out of the in-sync
	// set (wait_copy_out), and copyOutFound the ones that found one.
	copyOutKills, copyOutFound int
	// injected holds the faults that steps put in force on the witness, the
	// proxies and the receivers, until when (zero: until a step ends them).
	// The members' own faults are in down, disconnected, links, filled and
	// slowed (faultsInForce).
	injected map[string]time.Time
	// victimHealth, when a test sets it, answers for the /health of a node
	// that a kill with wait_copy_out reads just before the kill (stillOut)
	victimHealth func(n int) nodeHealth

	// loadPaused says whether a pause_load step froze the load.
	loadPaused bool
	// stage is the stage the members' configs are rendered at
	// ({{@.Stage@}}): 1 at the start, then what a set_stage step sets.
	stage int

	// nodeImage is the image each node runs now, and images every image a
	// node ran, with the step that moved it there (start_image and image).
	nodeImage map[int]string
	images    []scenarioImage
}

// scenarioReceiver is one receiver of a scenario run: the case's one
// `receiver:` (ID empty), or one of its `receivers:`.
type scenarioReceiver struct {
	ID        string
	Container string
	Port      int // the host port of its /metrics and query endpoints
}

// scenarioReceivers lists the run's receivers in the case's order, with the
// host ports the orchestrator gave them (ports, keyed by id, or "default"
// for the one receiver of a case without `receivers:`).
func scenarioReceivers(tc *config.TestCase, ports map[string]int, defaultPort int) []scenarioReceiver {
	if !tc.MultiReceiver() {
		port := defaultPort
		if p, ok := ports["default"]; ok {
			port = p
		}
		return []scenarioReceiver{{Container: "bench-receiver", Port: port}}
	}
	out := make([]scenarioReceiver, 0, len(tc.Receivers))
	for _, rc := range tc.Receivers {
		out = append(out, scenarioReceiver{ID: rc.ID, Container: "bench-receiver-" + rc.ID, Port: ports[rc.ID]})
	}
	return out
}

// receiverByID returns the receiver with that id. An empty id is the case's
// one receiver.
func (sr *scenarioRun) receiverByID(id string) (scenarioReceiver, bool) {
	for _, rc := range sr.receivers {
		if rc.ID == id {
			return rc, true
		}
	}
	return scenarioReceiver{}, false
}

// receiverContainers names the run's receiver containers.
func receiverContainers(recvs []scenarioReceiver) []string {
	out := make([]string, len(recvs))
	for i, rc := range recvs {
		out[i] = rc.Container
	}
	return out
}

func (r *Runner) runClusterScenario(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	sc := tc.Cluster.Scenario

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	// Every node gets a CPU and memory cap. A case or the command line can
	// set them; otherwise each node gets one core and 1 GiB.
	if r.runCPULimit == "" {
		r.runCPULimit = "1"
	}
	if r.runMemLimit == "" {
		r.runMemLimit = "1g"
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s  (cluster scenario: %d nodes + %d spare, %d steps, node limits %s CPU / %s)\n",
		tc.Name, subject.Name, subject.Version, configName, tc.Cluster.Nodes, sc.SpareNodes, len(sc.Steps), r.runCPULimit, r.runMemLimit)
	imageID, imageLabels := imageIdentity(subject.ImageRef())
	fmt.Printf("  image %s is %s %v\n", subject.ImageRef(), imageID, imageLabels)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	if srcCfg, err = filepath.Abs(srcCfg); err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}
	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	if err := os.Chmod(tmpDir, 0o1777); err != nil {
		return results.RunResult{}, fmt.Errorf("chmod tmpdir: %w", err)
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}
	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	// With --subject-data, each node keeps its data in a folder of its own in the run's folder, on
	// the disk being measured, and a latency case measures that disk first
	subjectDataHost, subjectDataDst, err := prepareSubjectData(r.opts.SubjectData, tc.Name, subject.Name, time.Now())
	if err != nil {
		return results.RunResult{}, err
	}
	r.subjectDataHost = subjectDataHost
	if subjectDataHost != "" && !r.opts.NoCleanup {
		defer removeSubjectData(r.opts.GeneratorImage, subjectDataHost)
	}
	var diskBaseline map[string]any
	if tc.Latency != nil && tc.Latency.DiskBaseline && subjectDataHost != "" {
		fmt.Printf("  measuring the disk under %s…\n", subjectDataHost)
		if diskBaseline, err = runDiskBaseline(r.ctx, r.opts.GeneratorImage, subjectDataHost); err != nil {
			fmt.Fprintf(os.Stderr, "  warning: disk baseline: %v\n", err)
		}
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    srcCfg,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
		SubjectDataHost:  subjectDataHost,
		SubjectDataDst:   subjectDataDst,
	})
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	containers := clusterNodeContainers(subject.Name, tc.Cluster.Nodes+sc.SpareNodes)
	recvs := scenarioReceivers(tc, orch.ReceiverMetricsPorts(), r.opts.ReceiverHostPort)
	// bench-receiver stays on the list in every case, so that one an
	// interrupted earlier run left behind goes too.
	extras := []string{"bench-generator", "bench-receiver", "bench-collector", "bench-toxiproxy", "bench-witness-init"}
	if tc.MultiReceiver() {
		extras = append(extras, receiverContainers(recvs)...)
	}
	removeContainers := func() {
		for _, c := range append(append([]string{}, extras...), containers...) {
			_ = exec.Command("docker", "unpause", c).Run()
			_ = exec.Command("docker", "rm", "-f", c).Run()
		}
	}
	removeContainers()
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			// Services under a compose profile (the deferred generator, spare
			// nodes) and paused containers are removed by name first, so
			// `down` can remove the network.
			removeContainers()
			_ = orch.Down()
		}
	}()

	sr := &scenarioRun{
		r: r, ctx: r.ctx, tc: tc, sc: sc, subject: subject, orch: orch,
		containers: containers, active: map[int]bool{}, size: tc.Cluster.Nodes,
		tmpDir: tmpDir, configSrc: srcCfg, receivers: recvs, recvPort: recvs[0].Port,
		names: map[string]int{}, disconnected: map[int]bool{}, down: map[int]bool{}, measures: map[string]float64{},
		counts: map[string]int64{}, imageID: imageID, imageLabels: imageLabels, filled: map[int]bool{},
		nodeImage: map[int]string{}, slowed: map[int]diskLimit{}, stage: 1,
	}
	// The logs of the containers a step replaces belong to this run only.
	replacedLogs.reset()
	defer replacedLogs.reset()
	for i := 1; i <= tc.Cluster.Nodes; i++ {
		sr.active[i] = true
	}

	startTime := time.Now()
	fmt.Printf("  starting %d director nodes…\n", tc.Cluster.Nodes)
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting cluster: %w", err)
	}
	sr.upAt = time.Now()
	sr.lastDisruption = sr.upAt
	sr.noteStartImages()
	sr.network = containerNetwork(containers[0])
	sr.links = newLinkFaults(r.opts.NettoolImage, sr.network)
	// Whatever happens, no link fault or full disk outlives the run: with
	// --no-cleanup the containers stay, and so would their rules.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		sr.restoreAtEnd(ctx)
	}()

	sr.probe = newClusterProbe(containers, sc.ProbeIntervalOrDefault())
	sr.probe.start(r.ctx)
	defer sr.probe.stop()

	// A latency case reads the stage times of node 1, which takes the load
	var sampler *stageSampler
	if tc.Latency != nil && tc.Latency.Stages && subject.Name == "vmetric" {
		sampler = startStageSampler(r.ctx, containers[0], tc.Latency.StageIntervalOrDefault())
		defer sampler.finish(r.ctx)
	}

	if err := sr.runSteps(sc.Steps); err != nil {
		return results.RunResult{}, err
	}
	sr.restoreAtEnd(r.ctx)
	if sr.loadStarted.IsZero() {
		sr.notes = append(sr.notes, "no step started the load, so it ran from the end of the steps")
		if err := sr.startLoad(); err != nil {
			return results.RunResult{}, err
		}
	}

	report, verdict, err := sr.finish()
	if err != nil {
		return results.RunResult{}, err
	}
	sr.probe.stop()

	// Each latency step's end-to-end latency and node 1's stage times, while the receiver still
	// runs
	var latencyResult map[string]any
	if tc.Latency != nil {
		var readings []stageReading
		if sampler != nil {
			readings = sampler.finish(r.ctx)
		}
		latencyResult = collectLatency(r.ctx, orch.GeneratorStdout(), sr.recvPort, readings, diskBaseline, sampler)
	}

	// Keep every container's log next to the report: the evidence for a
	// failure is in the nodes' logs, and teardown removes the containers.
	logged := append(append(append([]string{}, containers...), "bench-generator"), receiverContainers(recvs)...)
	if dir, err := r.saveScenarioLogs(tc.Name, logged); err == nil {
		report.LogsDir = dir
		fmt.Printf("  container logs → %s\n", dir)
	} else {
		fmt.Printf("  (could not save the container logs: %v)\n", err)
	}

	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	passed := verdict.passed
	if passed {
		fmt.Printf("  director cluster scenario: PASSED ✓\n")
	} else {
		fmt.Printf("  director cluster scenario: FAILED ✗\n")
		for _, f := range verdict.reasons {
			fmt.Printf("    - %s\n", f)
		}
		for i, c := range containers {
			if !sr.active[i+1] && i >= tc.Cluster.Nodes {
				continue
			}
			out, _ := exec.Command("docker", "logs", "--tail", "15", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     time.Since(startTime).Seconds(),
		LinesIn:         report.Acked,
		LinesOut:        report.Received,
		CutLines:        report.CutLines,
		UniqueOut:       report.Unique,
		LatencyP50Ms:    report.Latency.P50Ms,
		LatencyP95Ms:    report.Latency.P95Ms,
		LatencyP99Ms:    report.Latency.P99Ms,
		AvgCPUPercent:   metrics.CPUAvg,
		MaxCPUPercent:   metrics.CPUMax,
		AvgMemMB:        metrics.MemAvgMB,
		MaxMemMB:        metrics.MemMaxMB,
		DiskReadBytes:   metrics.DiskRead,
		DiskWriteBytes:  metrics.DiskWrite,
		NetRecvBytes:    metrics.NetRecv,
		NetSendBytes:    metrics.NetSend,
		IOThroughputAvg: metrics.IOThroughputAvg,
		LoadAvg1:        metrics.LoadAvg1,
		LoadAvg5:        metrics.LoadAvg5,
		LoadAvg15:       metrics.LoadAvg15,
		SystemCPUs:      sysCPUs,
		SystemMemMB:     sysMemMB,
		Passed:          &passed,
		Scenario:        report.summary(),
		Latency:         latencyResult,
	}
	if report.Acked > 0 {
		result.LossPercent = 100 * float64(report.Missing) / float64(report.Acked)
	}
	if !passed {
		result.FailReason = strings.Join(verdict.reasons, "; ")
	}

	if path, err := r.writeScenarioReport(tc.Name, report); err == nil {
		fmt.Printf("  scenario report → %s\n", path)
	} else {
		fmt.Printf("  (could not write the scenario report: %v)\n", err)
	}
	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// ===== steps ==================================================================

func (sr *scenarioRun) runStep(i int, st config.ScenarioStep) error {
	rep := scenarioStepReport{Index: i, Do: st.Do, Start: time.Now(), Soft: st.Soft}
	fmt.Printf("  [step %d] %s%s\n", i, st.Do, describeStepArgs(st))
	ok, detail, err := sr.doStep(i, st, &rep)
	if err != nil {
		return err
	}
	rep.OK = ok
	rep.Detail = detail
	rep.DurationMs = time.Since(rep.Start).Milliseconds()
	sr.steps = append(sr.steps, rep)
	switch {
	case ok:
		if detail != "" {
			fmt.Printf("    ✓ %s\n", detail)
		}
	case st.Soft:
		fmt.Printf("    (soft) %s\n", detail)
		sr.notes = append(sr.notes, fmt.Sprintf("step %d (%s): %s", i, st.Do, detail))
	default:
		fmt.Printf("    ✗ %s\n", detail)
		sr.failures = append(sr.failures, fmt.Sprintf("step %d (%s): %s", i, st.Do, detail))
	}
	return nil
}

func describeStepArgs(st config.ScenarioStep) string {
	var parts []string
	add := func(k, v string) {
		if v != "" {
			parts = append(parts, k+"="+v)
		}
	}
	add("node", st.Node)
	add("as", st.As)
	add("within", st.Within)
	add("for", st.For)
	add("record", st.Record)
	add("label", st.Label)
	add("signal", st.Signal)
	add("recover", st.Recover)
	add("proxy", st.Proxy)
	add("latency", st.Latency)
	add("log", st.Log)
	add("logs", strings.Join(st.Logs, " | "))
	add("since", st.Since)
	add("sent_before", st.SentBefore)
	add("receiver", st.Receiver)
	add("peers", strings.Join(st.PeerList(), ","))
	add("loss", st.Loss)
	add("jitter", st.Jitter)
	add("leave", st.Leave)
	add("image", st.Image)
	add("disk_bps", st.DiskBPS)
	if st.DiskIOPS != 0 {
		add("disk_iops", strconv.Itoa(st.DiskIOPS))
	}
	if st.OneWay {
		add("one_way", "true")
	}
	if st.EmptyDisk {
		add("empty_disk", "true")
	}
	if len(st.Groups) > 0 {
		parts := make([]string, len(st.Groups))
		for i, g := range st.Groups {
			parts[i] = strings.Join(g, ",")
		}
		add("groups", strings.Join(parts, " | "))
	}
	if st.Nodes > 0 {
		add("nodes", strconv.Itoa(st.Nodes))
	}
	if st.Stage > 0 {
		add("stage", strconv.Itoa(st.Stage))
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, " ") + ")"
}

// doStep runs one step. It returns whether the step's expectation held, a
// line for the report, and an error only when the run must stop (an
// interrupt).
func (sr *scenarioRun) doStep(i int, st config.ScenarioStep, rep *scenarioStepReport) (bool, string, error) {
	switch st.Do {
	case "wait_ready", "wait_healthy":
		within := st.DurationOr("within", 180*time.Second)
		since := sr.lastDisruption
		if st.Do == "wait_ready" {
			since = sr.upAt
		}
		round, ok, err := sr.waitRound(within, func(r healthRound) bool { return sr.healthy(r) })
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, fmt.Sprintf("the cluster was not healthy within %s: %s", within, describeRound(round)), nil
		}
		ms := time.Since(since).Milliseconds()
		sr.record(st.Record, float64(ms))
		leader, _ := agreedLeader(round)
		return true, fmt.Sprintf("healthy after %s, leader node %d", fmtMs(ms), leader), nil

	case "expect_cluster_ip":
		// The node that leads holds the cluster IP, and no other member does. With
		// for, that has to last, so that a member that takes it up late fails.
		within := st.DurationOr("within", 60*time.Second)
		hold := st.DurationOr("for", 0)
		waited := time.Now()
		ip := sr.tc.Cluster.IP
		var holders []int
		leaderAlone := func(r healthRound) bool {
			leader, agreed := agreedLeader(r)
			if !agreed {
				return false
			}
			holders = sr.clusterIPHolders(ip)
			return len(holders) == 1 && holders[0] == leader
		}
		round, ok, err := sr.waitRound(within, leaderAlone)
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, fmt.Sprintf("the leader alone did not hold the cluster IP %s within %s: nodes %v hold it, %s", ip, within, holders, describeRound(round)), nil
		}
		ms := time.Since(waited).Milliseconds()
		sr.record(st.Record, float64(ms))
		for end := time.Now().Add(hold); time.Now().Before(end); {
			if err := sleepCtx(sr.ctx, time.Second); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
			r, have := sr.probe.latest()
			if have && !leaderAlone(r) {
				return false, fmt.Sprintf("the leader alone held the cluster IP %s after %s, but not for %s: nodes %v hold it, %s", ip, fmtMs(ms), hold, holders, describeRound(r)), nil
			}
		}
		return true, fmt.Sprintf("the leader, node %d, alone holds the cluster IP %s, after %s", holders[0], ip, fmtMs(ms)), nil

	case "wait_copies":
		// Every stream has all its copies, as its leader reports them
		within := st.DurationOr("within", 120*time.Second)
		waited := time.Now()
		round, ok, err := sr.waitCopies(st, sr.lastDisruption, within)
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, fmt.Sprintf("the streams did not have all their copies within %s: %s", within, describeCopies(round, stepCopiesWant(st))), nil
		}
		ms := time.Since(waited).Milliseconds()
		sr.record(st.Record, float64(ms))
		return true, fmt.Sprintf("every stream has all its copies, after %s", fmtMs(ms)), nil

	case "start_load":
		if err := sr.startLoad(); err != nil {
			return false, "", err
		}
		return true, "load started", nil

	case "pause_load", "resume_load":
		return sr.pauseLoad(st.Do == "pause_load")

	case "sleep":
		d, said := sleepLength(st)
		if err := sleepCtx(sr.ctx, d); err != nil {
			return false, "", fmt.Errorf("interrupted: %w", err)
		}
		return true, said, nil

	case "receiver_refuse":
		// The receiver answers 503 for the step's for, as a destination that
		// is down for a moment does. It drops nothing that it took. The run
		// fails if the receiver refused fewer requests than the step's min
		// meanwhile, since the case then tested less than it says
		// (checkRefusals).
		rc, ok := sr.receiverByID(st.Receiver)
		if !ok {
			return false, fmt.Sprintf("receiver %q is not one of the case's receivers", st.Receiver), nil
		}
		before, err := refusedSoFar(rc)
		if err != nil {
			return false, fmt.Sprintf("could not read how many requests %s refused before: %v", rc.describe(), err), nil
		}
		d := st.DurationOr("for", 0)
		if err := receiverPost(rc.Port, "/refuse?for="+d.String()); err != nil {
			return false, fmt.Sprintf("the receiver did not start refusing: %v", err), nil
		}
		sr.disrupt(i, st.Do, 0)
		sr.inject(rc.describe()+" refuses", time.Now().Add(d))
		least := int64(1)
		if st.Min != nil {
			least = *st.Min
		}
		sr.refused = append(sr.refused, scenarioRefusal{step: i, receiver: rc, before: before, least: least})
		return true, fmt.Sprintf("%s refuses for %s", rc.describe(), d), nil

	case "mark":
		sr.marks = append(sr.marks, scenarioMark{Label: st.Label, At: time.Now()})
		return true, "", nil

	case "kill", "stop", "start", "restart", "pause", "unpause", "disconnect", "connect":
		return sr.nodeAction(i, st, rep)

	case "cut_link", "shape_link", "restore_link", "split":
		return sr.linkAction(i, st, rep)

	case "slow_disk", "restore_disk":
		return sr.slowDiskAction(i, st, rep)

	case "fill_disk", "free_disk":
		return sr.diskAction(i, st, rep)

	case "wait_leader":
		within := st.DurationOr("within", 90*time.Second)
		since := sr.lastDisruption
		var exclude int
		if st.Node != "" {
			n, err := sr.resolveNode(st.Node)
			if err != nil {
				return false, err.Error(), nil
			}
			exclude = n
		}
		// With groups, a leader agreed within one group is enough: the sides of
		// a split cannot vote for each other.
		var groups [][]int
		for _, g := range st.Groups {
			var ns []int
			for _, sel := range g {
				n, err := sr.resolveNode(sel)
				if err != nil {
					return false, err.Error(), nil
				}
				ns = append(ns, n)
			}
			groups = append(groups, ns)
		}
		leaderOf := func(r healthRound) (int, []int, bool) {
			if len(groups) == 0 {
				l, ok := agreedLeader(r)
				return l, nil, ok
			}
			return oneSideLeader(r, groups)
		}
		round, ok, err := sr.waitRound(within, func(r healthRound) bool {
			l, _, ok := leaderOf(r)
			return ok && l != exclude && !sr.disconnected[l]
		})
		if err != nil {
			return false, "", err
		}
		if !ok {
			if len(groups) > 0 {
				return false, fmt.Sprintf("not exactly one of the groups %s agreed on a leader within %s: %s", describeSides(groups), within, describeRound(round)), nil
			}
			return false, fmt.Sprintf("no agreed leader within %s: %s", within, describeRound(round)), nil
		}
		ms := round.At.Sub(since).Milliseconds()
		leader, side, _ := leaderOf(round)
		sr.record(st.Record, float64(ms))
		detail := fmt.Sprintf("node %d leads, first seen %s after the disruption", leader, fmtMs(ms))
		if side != nil {
			detail = fmt.Sprintf("node %d leads the side %v, first seen %s after the disruption", leader, side, fmtMs(ms))
		}
		at, found, err := firstLogLineSince(sr.containers[leader-1], "became leader on", since)
		if err != nil {
			return false, fmt.Sprintf("%s, but its log could not be read for when it logged the election: %v", detail, err), nil
		}
		if found {
			logMs := at.Sub(since).Milliseconds()
			sr.record(st.Record+"_log", float64(logMs))
			detail += fmt.Sprintf(" (its log says %s)", fmtMs(logMs))
		}
		return true, detail, nil

	case "expect_no_leader":
		// The cluster must stop naming a leader within `within`, and then
		// name none for `for`. A node that lost its peers can keep naming
		// itself for a few seconds; the time it took is recorded.
		within := st.DurationOr("within", 30*time.Second)
		hold := st.DurationOr("for", 30*time.Second)
		since := sr.lastDisruption
		round, ok, err := sr.waitRound(within, func(r healthRound) bool { return len(claimedLeaders(r)) == 0 })
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, fmt.Sprintf("a node still named itself the leader %s after the disruption: %s", within, describeRound(round)), nil
		}
		lostMs := round.At.Sub(since).Milliseconds()
		sr.record(st.Record, float64(lostMs))
		end := time.Now().Add(hold)
		for time.Now().Before(end) {
			if err := sleepCtx(sr.ctx, time.Second); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
			if r, ok := sr.probe.latest(); ok {
				if claims := claimedLeaders(r); len(claims) > 0 {
					return false, fmt.Sprintf("node(s) %v named themselves the leader while the cluster should have none: %s", claims, describeRound(r)), nil
				}
			}
		}
		return true, fmt.Sprintf("no leader after %s, and none for %s", fmtMs(lostMs), hold), nil

	case "wait_delivery":
		// Delivery is back once lines sent after the disruption arrive, at
		// every receiver of the case: each one takes the records of a target
		// of its own, and one target can be back while another is not. Only
		// lines sent at least deliveryMargin after it count, so that lines
		// already on their way, and a small difference between this host's
		// clock and the containers' clock, cannot satisfy the wait.
		within := st.DurationOr("within", 90*time.Second)
		since := sr.lastDisruption
		deadline := time.Now().Add(within)
		for {
			waiting, unread := sr.receiversWithoutDelivery(since.Add(deliveryMargin))
			if len(waiting) == 0 && len(unread) == 0 {
				ms := time.Since(since).Milliseconds()
				sr.record(st.Record, float64(ms))
				return true, fmt.Sprintf("lines sent after the disruption arrive (seen %s after it)", fmtMs(ms)), nil
			}
			if time.Now().After(deadline) {
				return false, waitDeliveryFailure(waiting, unread, within), nil
			}
			if err := sleepCtx(sr.ctx, 250*time.Millisecond); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
		}

	case "expect_writes_stop":
		// The cluster must stop acknowledging writes within `within` and
		// acknowledge none for `for`. Writes the director keeps on its own
		// disk until the cluster comes back are acknowledged, so the
		// acknowledgements that came after the disruption are recorded.
		within := st.DurationOr("within", 60*time.Second)
		hold := st.DurationOr("for", 20*time.Second)
		since := sr.lastDisruption
		startProg, _ := readGeneratorProgress()
		// Count from the disruption when the client's count at that moment
		// is known, and from the start of this step otherwise.
		base, from := startProg.Acked, "since this step began"
		if sr.disruptionAckedOK {
			base, from = sr.disruptionAcked, "since the disruption"
		}
		deadline := since.Add(within)
		var flatSince time.Time
		var last genProgress
		for {
			p, ok := readGeneratorProgress()
			if ok {
				if p.Acked != last.Acked || flatSince.IsZero() {
					flatSince = time.Now()
					last = p
				}
				if time.Since(flatSince) >= hold {
					after := last.Acked - base
					// The writes stopped with the client's last 2xx, which can
					// be well before this step saw the count stand still.
					stopped := flatSince
					if !last.LastAck.IsZero() {
						stopped = last.LastAck
					}
					stoppedMs := max(stopped.Sub(since).Milliseconds(), 0)
					sr.record(st.Record, float64(stoppedMs))
					sr.recordCount(st.Record, "_acked_after", after)
					return true, fmt.Sprintf("writes stopped %s after the disruption (the client's last 2xx); %d lines were acknowledged %s", fmtMs(stoppedMs), after, from), nil
				}
			}
			if time.Now().After(deadline.Add(hold)) {
				sr.recordCount(st.Record, "_acked_after", last.Acked-base)
				return false, fmt.Sprintf("the cluster kept acknowledging writes: %d lines %s", last.Acked-base, from), nil
			}
			if err := sleepCtx(sr.ctx, 500*time.Millisecond); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
		}

	case "expect_delivery_stops":
		// No line may reach the receiver for `for`, starting within `within`
		// of the disruption: a cluster without a quorum must not pass records
		// on. A director in crash-resistant mode goes on acknowledging what
		// it can keep on its own disk, so this, not expect_writes_stop, is
		// what shows that the cluster stopped. Lines that were already past
		// the cluster's queues may still arrive at first.
		within := st.DurationOr("within", 60*time.Second)
		hold := st.DurationOr("for", 20*time.Second)
		since := sr.lastDisruption
		deadline := since.Add(within).Add(hold)
		var last time.Time
		var after int64
		for {
			tl, readErr := sr.receiverTimeline()
			if readErr == nil {
				last, after = arrivalsAfter(tl, since)
				if time.Since(last) >= hold {
					stoppedMs := max(last.Sub(since).Milliseconds(), 0)
					sr.record(st.Record, float64(stoppedMs))
					sr.recordCount(st.Record, "_lines_after", after)
					return true, fmt.Sprintf("deliveries stopped %s after the disruption; %d lines arrived after it", fmtMs(stoppedMs), after), nil
				}
			}
			if time.Now().After(deadline) {
				sr.recordCount(st.Record, "_lines_after", after)
				// The last read failed, so whatever came before it is out of
				// date: the run can't tell whether deliveries stopped.
				if readErr != nil {
					return false, fmt.Sprintf("could not read the arrivals at %s, so it is not known whether deliveries stopped: %v", sr.firstReceiver().describe(), readErr), nil
				}
				return false, fmt.Sprintf("lines kept arriving: %d since the disruption, the last %s ago", after, fmtMs(time.Since(last).Milliseconds())), nil
			}
			if err := sleepCtx(sr.ctx, time.Second); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
		}

	case "expect_writes_continue":
		hold := st.DurationOr("for", 20*time.Second)
		// The window counts from a progress line read at its start. Without
		// one, the count would include every line confirmed before the window.
		first, ok := readProgressBaseline(sr.ctx, readGeneratorProgress, 5, 500*time.Millisecond)
		if !ok {
			if sr.ctx.Err() != nil {
				return false, "", fmt.Errorf("interrupted: %w", sr.ctx.Err())
			}
			return false, "could not read the client's progress at the start of the window", nil
		}
		gained, maxFlat, err := watchWrites(sr.ctx, first, hold, 500*time.Millisecond, readGeneratorProgress)
		if err != nil {
			return false, "", fmt.Errorf("interrupted: %w", err)
		}
		sr.record(st.Record, float64(maxFlat.Milliseconds()))
		// How many lines the client got confirmed in the window: with the
		// receiver paused, the records a node holds and still has to deliver.
		sr.recordCount(st.Record, "_lines_acked", gained)
		var gap time.Duration
		if st.Gap != "" {
			gap = st.DurationOr("gap", 10*time.Second)
		}
		return judgeWrites(gained, maxFlat, hold, gap)

	case "expect_delivery_continues":
		// Lines sent in the window must keep arriving: the count of lines
		// sent after the window began (and deliveryMargin, so lines already
		// on their way do not count) that reached the receiver must grow at
		// least once every gap. wait_delivery is satisfied by one handful of
		// lines; this shows that delivery went on.
		hold := st.DurationOr("for", 30*time.Second)
		gap := st.DurationOr("gap", 10*time.Second)
		start := time.Now()
		res, err := watchDelivery(sr.ctx, start, hold, gap, 250*time.Millisecond, func() (int64, error) {
			ls, err := sr.receiverLatency(start.Add(deliveryMargin), time.Time{})
			return int64(ls.Count), err
		})
		if err != nil {
			return false, "", err
		}
		sr.record(st.Record, float64(res.longest.Milliseconds()))
		sr.recordCount(st.Record, "_lines", res.lines)
		if !res.ok {
			return false, res.detail, nil
		}
		return true, fmt.Sprintf("%d lines sent in the window arrived in %s (longest stall %s)", res.lines, hold, fmtMs(res.longest.Milliseconds())), nil

	case "witness_down", "witness_up":
		return sr.witnessAction(i, st)

	case "witness_restart":
		return sr.witnessRestart(i, st)

	case "proxy_latency", "proxy_down", "proxy_up":
		return sr.proxyAction(i, st)

	case "receiver_pause", "receiver_unpause":
		// A paused receiver keeps its counts, which a stopped one would lose,
		// and the targets that send to it build a backlog meanwhile.
		rc, ok := sr.receiverByID(st.Receiver)
		if !ok {
			return false, fmt.Sprintf("receiver %q is not one of the case's receivers", st.Receiver), nil
		}
		verb := strings.TrimPrefix(st.Do, "receiver_")
		if err := dockerCmd(sr.ctx, 30*time.Second, verb, rc.Container); err != nil {
			return false, fmt.Sprintf("docker %s %s: %v", verb, rc.Container, err), nil
		}
		sr.disrupt(i, st.Do, 0)
		if verb == "pause" {
			sr.inject(rc.describe()+" is paused", time.Time{})
		} else {
			sr.endInjected(rc.describe() + " is paused")
		}
		if rc.ID != "" {
			return true, fmt.Sprintf("receiver %s %sd", rc.ID, verb), nil
		}
		return true, "", nil

	case "scale_to":
		return sr.scaleTo(i, st)

	case "set_stage":
		return sr.setStage(i, st)

	case "rolling_restart":
		return sr.rollingRestart(i, st)

	case "expect_no_log":
		// The node must not log the text for the window: an old owner that
		// must not collect any more, for one. The window starts at this step,
		// or at the mark that since names, so that it also covers the steps
		// in between. It ends `for` after this step starts. With node all,
		// no node may log it: every node container is read, the stopped ones
		// too, because a node a step stopped in the window logged until then.
		hold := st.DurationOr("for", 30*time.Second)
		nodes, err := sr.noLogNodes(st.Node)
		if err != nil {
			return false, err.Error(), nil
		}
		if st.Node != "all" {
			rep.Node = nodes[0]
		}
		from, fromWhat := time.Now(), "this step"
		if st.Since != "" {
			at, ok := sr.markAt(st.Since)
			if !ok {
				return false, fmt.Sprintf("no mark %q was set before this step", st.Since), nil
			}
			from, fromWhat = at, fmt.Sprintf("mark %q", st.Since)
		}
		end := time.Now().Add(hold)
		if err := sleepCtx(sr.ctx, hold); err != nil {
			return false, "", fmt.Errorf("interrupted: %w", err)
		}
		// The read stops at the window's end: a line logged between the end
		// and the read is outside the window. The first line in time is the
		// one reported. If a log cannot be read, the step fails, because the
		// line may be in that log.
		n, at, line, found, err := earliestLogMatch(nodes, func(n int) (time.Time, string, bool, error) {
			at, line, found, err := firstLogLineInWindow(sr.containers[n-1], st.LogLines(), from, end)
			// A spare node that never started has no container, and so
			// logged nothing.
			if errors.Is(err, errNoContainer) && !sr.active[n] {
				return time.Time{}, "", false, nil
			}
			return at, line, found, err
		})
		if found {
			rep.Node = n
			return false, fmt.Sprintf("node %d logged %q %s after %s", n, line, fmtMs(at.Sub(from).Milliseconds()), fromWhat), nil
		}
		if err != nil {
			return false, fmt.Sprintf("could not read the log, so it is not known whether %s was logged: %v", quoteLines(st.LogLines()), err), nil
		}
		window := fmtMs(end.Sub(from).Milliseconds())
		if st.Node == "all" {
			return true, fmt.Sprintf("no node logged %s from %s for %s", quoteLines(st.LogLines()), fromWhat, window), nil
		}
		return true, fmt.Sprintf("node %d did not log %s from %s for %s", nodes[0], quoteLines(st.LogLines()), fromWhat, window), nil

	case "expect_arrived":
		// Name the window now, while its marks are the latest of their
		// labels. The run counts the window after the drain.
		from, okFrom := sr.markAt(st.SentAfter)
		to, okTo := sr.markAt(st.SentBefore)
		if !okFrom || !okTo {
			return false, fmt.Sprintf("marks %q and %q must both be set before this step", st.SentAfter, st.SentBefore), nil
		}
		if !to.After(from) {
			return false, fmt.Sprintf("mark %q is not before mark %q, so the window is empty", st.SentAfter, st.SentBefore), nil
		}
		rc, ok := sr.receiverByID(st.Receiver)
		if !ok {
			return false, fmt.Sprintf("receiver %q is not one of the case's receivers", st.Receiver), nil
		}
		check := arrivedCheck{
			Name: st.Record, Receiver: rc.ID, SentAfter: st.SentAfter, SentBefore: st.SentBefore,
			From: from, To: to, Min: st.Min, Max: st.Max, Soft: st.Soft, port: rc.Port,
			CompareTo: st.CompareTo, MinShare: st.MinShare, MaxShare: st.MaxShare,
		}
		if st.CompareTo != "" {
			other, ok := sr.receiverByID(st.CompareTo)
			if !ok {
				return false, fmt.Sprintf("receiver %q is not one of the case's receivers", st.CompareTo), nil
			}
			check.comparePort = other.Port
		}
		sr.arrived = append(sr.arrived, check)
		return true, fmt.Sprintf("the lines sent between marks %q and %q are counted at %s after the drain", st.SentAfter, st.SentBefore, rc.describe()), nil

	case "count_pending":
		// Count the lines sent before the mark that have reached the receiver
		// so far. The run counts them again after the drain: the difference
		// is how many were still on their way at this step and arrived later.
		before, ok := sr.markAt(st.SentBefore)
		if !ok {
			return false, fmt.Sprintf("no mark %q was set before this step", st.SentBefore), nil
		}
		rc := sr.firstReceiver()
		ls, err := sr.receiverLatency(time.Time{}, before)
		if err != nil {
			return false, fmt.Sprintf("could not read the counts of %s: %v", rc.describe(), err), nil
		}
		sr.pending = append(sr.pending, pendingCount{Step: i, Receiver: rc.ID, Name: st.Record, Mark: st.SentBefore, SentBefore: before, CountedAt: time.Now(), Arrived: int64(ls.Count), Min: st.Min, Soft: st.Soft})
		return true, fmt.Sprintf("%d lines sent before mark %q had arrived; the ones still on their way are counted after the drain", ls.Count, st.SentBefore), nil

	case "wait_stable":
		// Wait until no running node has logged a sign of the cluster still
		// settling (a stream or consumer moving to another Raft group, a
		// pipeline stage starting) for `for`. A cluster reports itself
		// healthy before every node's pipeline stages have started, and a
		// stage that starts late changes the shared streams; a case that
		// measures something else starts its load after this.
		hold := st.DurationOr("for", 20*time.Second)
		within := st.DurationOr("within", 180*time.Second)
		started := time.Now()
		deadline := started.Add(within)
		for {
			last := time.Time{}
			for n := 1; n <= len(sr.containers); n++ {
				if !sr.active[n] {
					continue
				}
				running, err := containerRunningState(sr.containers[n-1])
				if err != nil {
					return false, fmt.Sprintf("could not tell whether node %d runs, so it is not known whether the cluster settled: %v", n, err), nil
				}
				if !running {
					continue
				}
				at, found, err := lastLogLineSince(sr.containers[n-1], settlingMarkers, time.Now().Add(-hold))
				if err != nil {
					return false, fmt.Sprintf("could not read node %d's log, so it is not known whether the cluster settled: %v", n, err), nil
				}
				if found && at.After(last) {
					last = at
				}
			}
			if last.IsZero() {
				ms := time.Since(started).Milliseconds()
				sr.record(st.Record, float64(ms))
				return true, fmt.Sprintf("no node settled anything for %s (waited %s)", hold, fmtMs(ms)), nil
			}
			if time.Now().After(deadline) {
				return false, fmt.Sprintf("the cluster was still settling after %s (last change at %s)", within, last.UTC().Format("15:04:05")), nil
			}
			if err := sleepCtx(sr.ctx, 2*time.Second); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
		}

	case "wait_version":
		return sr.waitVersion(st)

	case "wait_log":
		within := st.DurationOr("within", 120*time.Second)
		since := sr.lastDisruption
		var nodes []int
		if st.Node != "" {
			n, err := sr.resolveNode(st.Node)
			if err != nil {
				return false, err.Error(), nil
			}
			nodes = []int{n}
		} else {
			for n := range sr.containers {
				nodes = append(nodes, n+1)
			}
		}
		deadline := time.Now().Add(within)
		for {
			// Every node is read, and the first line in time wins, so the
			// measure and the report name the first node to log it. A node
			// whose log cannot be read is read again in the next round. If
			// the wait runs out, the step names the error.
			n, at, line, found, readErr := earliestLogMatch(nodes, func(n int) (time.Time, string, bool, error) {
				// Without a node, only running nodes count: the last lines of a
				// node a step just killed must not satisfy the wait.
				if st.Node == "" {
					running, err := containerRunningState(sr.containers[n-1])
					if err != nil {
						return time.Time{}, "", false, fmt.Errorf("could not tell whether node %d runs: %w", n, err)
					}
					if !running {
						return time.Time{}, "", false, nil
					}
				}
				// The read stops at the deadline: a line logged after it is
				// too late, even when the read happens to see it.
				return firstLogLineInWindow(sr.containers[n-1], st.LogLines(), since, deadline)
			})
			if found {
				ms := at.Sub(since).Milliseconds()
				sr.record(st.Record, float64(ms))
				rep.Node = n
				return true, fmt.Sprintf("node %d logged %q %s after the disruption", n, line, fmtMs(ms)), nil
			}
			if time.Now().After(deadline) {
				if readErr != nil {
					return false, fmt.Sprintf("no node logged %s within %s, and a log could not be read: %v", quoteLines(st.LogLines()), within, readErr), nil
				}
				return false, fmt.Sprintf("no node logged %s within %s", quoteLines(st.LogLines()), within), nil
			}
			if err := sleepCtx(sr.ctx, time.Second); err != nil {
				return false, "", fmt.Errorf("interrupted: %w", err)
			}
		}
	}
	return false, fmt.Sprintf("unknown action %q", st.Do), nil
}

func (sr *scenarioRun) record(name string, v float64) {
	if name != "" {
		sr.measures[name] = v
	}
}

// recordCount stores a number of lines that a step counted beside its time,
// under the step's record name with suffix added. The report keeps counts
// apart from the measures, which are times in milliseconds. A step with no
// record name stores no count.
func (sr *scenarioRun) recordCount(record, suffix string, n int64) {
	if record != "" {
		sr.counts[record+suffix] = n
	}
}

// disrupt notes a disruption: later waits measure from it, and the report
// measures delivery after it.
func (sr *scenarioRun) disrupt(step int, do string, node int) {
	at := time.Now()
	sr.lastDisruption = at
	sr.events = append(sr.events, scenarioEvent{Step: step, Do: do, Node: node, At: at})
	// Remember how many lines the client had acknowledged at this moment, so
	// that a later step can count the acknowledgements that came after it.
	sr.disruptionAcked, sr.disruptionAckedOK = 0, false
	if !sr.loadStarted.IsZero() {
		if p, ok := readGeneratorProgress(); ok {
			sr.disruptionAcked, sr.disruptionAckedOK = p.Acked, true
		}
	}
}

func (sr *scenarioRun) nodeAction(i int, st config.ScenarioStep, rep *scenarioStepReport) (bool, string, error) {
	n, err := sr.resolveNode(st.Node)
	if err != nil {
		return false, err.Error(), nil
	}
	rep.Node = n
	if st.As != "" {
		sr.names[st.As] = n
	}
	c := sr.containers[n-1]
	grace := st.DurationOr("grace", 30*time.Second)
	graceSecs := strconv.Itoa(int(grace.Seconds()))
	start := time.Now()

	switch st.Do {
	case "kill":
		sig := st.Signal
		if sig == "" {
			sig = "SIGKILL"
		}
		found := ""
		if st.WaitCopyOut != "" {
			d, _ := time.ParseDuration(st.WaitCopyOut)
			said, err := sr.waitCopyOut(n, d, st.Record)
			if err != nil {
				return false, "", err
			}
			found = " " + said
		}
		sr.disrupt(i, "kill "+sig, n)
		// SIGCONT wakes a node that SIGSTOP froze; every other signal this
		// step sends takes the node out of service. A node is up again only
		// once the signal went
		if sig != "SIGCONT" {
			sr.down[n] = true
		}
		if err := dockerCmd(sr.ctx, 30*time.Second, "kill", "-s", sig, c); err != nil {
			return false, fmt.Sprintf("docker kill -s %s %s: %v", sig, c, err), nil
		}
		if sig == "SIGCONT" {
			delete(sr.down, n)
		}
		return true, fmt.Sprintf("sent %s to node %d%s", sig, n, found), nil
	case "stop":
		sr.disrupt(i, "stop", n)
		sr.down[n] = true
		if err := dockerCmd(sr.ctx, grace+30*time.Second, "stop", "-t", graceSecs, c); err != nil {
			return false, fmt.Sprintf("docker stop %s: %v", c, err), nil
		}
		if why := ungracefulStop(n, c, grace); why != "" {
			return false, why, nil
		}
		return true, fmt.Sprintf("stopped node %d in %s", n, fmtMs(time.Since(start).Milliseconds())), nil
	case "restart":
		sr.disrupt(i, "restart", n)
		if err := dockerCmd(sr.ctx, grace+60*time.Second, "restart", "-t", graceSecs, c); err != nil {
			return false, fmt.Sprintf("docker restart %s: %v", c, err), nil
		}
		delete(sr.down, n)
		sr.relink(n)
		return true, fmt.Sprintf("restarted node %d in %s", n, fmtMs(time.Since(start).Milliseconds())), nil
	case "start":
		argsFile := orchestrator.NodeArgsPath(sr.tmpDir, n)
		if st.Recover != "" {
			if err := os.WriteFile(argsFile, []byte("-recover="+st.Recover), 0o644); err != nil {
				return false, fmt.Sprintf("writing %s: %v", argsFile, err), nil
			}
		}
		sr.disrupt(i, "start", n)
		if st.Image != "" {
			detail, failure := sr.moveNodeToImage(i, n, st.Image)
			if failure != "" {
				_ = os.Remove(argsFile)
				return false, failure, nil
			}
			delete(sr.down, n)
			sr.active[n] = true
			sr.relink(n)
			if st.Recover == "" {
				return true, detail, nil
			}
			// A start with image and recover goes on below, to check that the
			// node took -recover.
		} else if st.EmptyDisk {
			// A new container from the same service starts on an empty disk, as
			// a node whose disk was replaced does. The director image declares
			// no volume, so its storage lives in the container. The step checks
			// that the container really is a new one: the old one would start
			// on its old disk.
			//
			// Docker drops the old container's log with the container, and that
			// log is the only record of what the node did up to its kill. So the
			// step fails rather than go on without it.
			out, logErr := exec.Command("docker", "logs", "-t", c).CombinedOutput()
			if logErr != nil {
				_ = os.Remove(argsFile)
				return false, fmt.Sprintf("could not keep node %d's log before replacing its container: %v: %s", n, logErr, strings.TrimSpace(string(out))), nil
			}
			replacedLogs.keep(c, keptLog{Step: i, Image: sr.nodeImage[n], Text: string(out)})
			oldID := containerID(sr.ctx, c)
			if err := sr.orch.RecreateServices(fmt.Sprintf("subject-%d", n)); err != nil {
				_ = os.Remove(argsFile)
				return false, fmt.Sprintf("starting a new container for node %d: %v", n, err), nil
			}
			if newID := containerID(sr.ctx, c); newID == "" || newID == oldID {
				_ = os.Remove(argsFile)
				return false, fmt.Sprintf("node %d's container was not replaced (id %.12s before, %.12s after), so its disk is not empty", n, oldID, newID), nil
			}
		} else if err := dockerCmd(sr.ctx, 60*time.Second, "start", c); err != nil {
			_ = os.Remove(argsFile)
			return false, fmt.Sprintf("docker start %s: %v", c, err), nil
		}
		delete(sr.down, n)
		sr.active[n] = true
		sr.relink(n)
		if st.Recover != "" {
			// The wrapper reads the file when the container starts. Remove it
			// once the node said it took it, so the next start is a plain one.
			used := false
			var readErr error
			for range 30 {
				_, found, err := firstLogLineSince(c, "bench: starting with", start)
				if err != nil {
					readErr = err
				} else if found {
					used = true
					break
				}
				if err := sleepCtx(sr.ctx, 500*time.Millisecond); err != nil {
					return false, "", fmt.Errorf("interrupted: %w", err)
				}
			}
			_ = os.Remove(argsFile)
			if !used {
				if readErr != nil {
					return false, fmt.Sprintf("node %d did not report starting with -recover=%s, and its log could not be read: %v", n, st.Recover, readErr), nil
				}
				return false, fmt.Sprintf("node %d did not report starting with -recover=%s", n, st.Recover), nil
			}
			return true, fmt.Sprintf("started node %d once with -recover=%s", n, st.Recover), nil
		}
		if st.EmptyDisk {
			return true, fmt.Sprintf("started node %d on an empty disk", n), nil
		}
		return true, fmt.Sprintf("started node %d", n), nil
	case "pause", "unpause":
		if st.Do == "pause" {
			sr.disrupt(i, "pause", n)
			sr.down[n] = true
		}
		if err := dockerCmd(sr.ctx, 30*time.Second, st.Do, c); err != nil {
			return false, fmt.Sprintf("docker %s %s: %v", st.Do, c, err), nil
		}
		if st.Do == "unpause" {
			delete(sr.down, n)
		}
		return true, fmt.Sprintf("%sd node %d", st.Do, n), nil
	case "disconnect":
		if sr.network == "" {
			return false, "could not find the bench network's name", nil
		}
		sr.disrupt(i, "disconnect", n)
		if err := dockerCmd(sr.ctx, 30*time.Second, "network", "disconnect", sr.network, c); err != nil {
			return false, fmt.Sprintf("docker network disconnect %s %s: %v", sr.network, c, err), nil
		}
		sr.disconnected[n] = true
		return true, fmt.Sprintf("cut node %d off the network", n), nil
	case "connect":
		sr.disrupt(i, "connect", n)
		alias := fmt.Sprintf("subject-%d", n)
		if err := dockerCmd(sr.ctx, 30*time.Second, "network", "connect", "--alias", alias, sr.network, c); err != nil {
			return false, fmt.Sprintf("docker network connect %s %s: %v", sr.network, c, err), nil
		}
		delete(sr.disconnected, n)
		// The node has a new interface, and maybe a new address.
		sr.relink(n)
		return true, fmt.Sprintf("put node %d back on the network", n), nil
	}
	return false, "unknown node action", nil
}

// resolveNode turns a selector into a node number.
func (sr *scenarioRun) resolveNode(sel string) (int, error) {
	switch {
	case strings.HasPrefix(sel, "@"):
		n, ok := sr.names[sel[1:]]
		if !ok {
			return 0, fmt.Errorf("no node was remembered as %q", sel[1:])
		}
		return n, nil
	case sel == "owner":
		// The node the leader last placed a placement-managed device on, from
		// its "Assigned new device" / "Reassigned device" log lines.
		owner := agentlessDeviceOwner(sr.containers)
		n, err := strconv.Atoi(owner)
		if err != nil || n < 1 || n > len(sr.containers) {
			return 0, fmt.Errorf("no device placement found in the logs (owner %q)", owner)
		}
		return n, nil
	case sel == "leader" || sel == "follower":
		// Wait briefly for a round with an agreed leader.
		var leader int
		for range 20 {
			if r, ok := sr.probe.latest(); ok {
				if l, ok := agreedLeader(r); ok {
					leader = l
					break
				}
			}
			if err := sleepCtx(sr.ctx, 500*time.Millisecond); err != nil {
				return 0, err
			}
		}
		if leader == 0 {
			return 0, errors.New("no agreed leader to pick a node by")
		}
		if sel == "leader" {
			return leader, nil
		}
		for n := 1; n <= len(sr.containers); n++ {
			if sr.active[n] && n != leader && !sr.disconnected[n] && !sr.down[n] && containerRunning(sr.containers[n-1]) {
				return n, nil
			}
		}
		return 0, errors.New("no running follower")
	}
	n, err := strconv.Atoi(sel)
	if err != nil || n < 1 || n > len(sr.containers) {
		return 0, fmt.Errorf("node %q is not a node of this run", sel)
	}
	return n, nil
}

// healthy reports whether every member node that is meant to work runs,
// answers, has its message queue up and agrees on one leader, with no
// stream short of replicas. A member that a step took out of service on
// purpose (killed, stopped, paused, cut off) is left out. Any other member
// that is not running yet, such as one a step is still starting, makes the
// cluster not healthy.
func (sr *scenarioRun) healthy(r healthRound) bool {
	leaders := map[string]bool{}
	checked := 0
	for n := range sr.active {
		if sr.down[n] || sr.disconnected[n] {
			continue
		}
		h, ok := r.node(n)
		checked++
		if !ok || h.State != "running" || !h.Reachable || h.Phase != "running" || h.VMMQ != "ok" {
			return false
		}
		if h.Clustered {
			if h.MetaLeader == "" || h.UnderRepl > 0 || h.Reconfiguring {
				return false
			}
			leaders[h.MetaLeader] = true
		}
	}
	return checked > 0 && len(leaders) <= 1
}

// clusterIPHolders lists the cluster's members that hold ip now. A member that a
// step took out of service holds nothing that a client can reach.
func (sr *scenarioRun) clusterIPHolders(ip string) []int {
	var holders []int
	for n := range sr.active {
		if !sr.down[n] && nodeHasClusterIP(sr.containers[n-1], ip) {
			holders = append(holders, n)
		}
	}
	sort.Ints(holders)
	return holders
}

// stepCopiesWant is what a wait_copies step, or a rolling_restart with wait_copies, waits for.
func stepCopiesWant(st config.ScenarioStep) copiesWant {
	return copiesWant{copies: st.Copies, min: st.MinCopies, noSingle: st.NoSingleCopies}
}

// waitCopies waits for a round that began after since in which the cluster is healthy and every
// stream has the copies that st asks for (copiesCompleteFor), for up to within. With copies:
// wanted, two rounds in a row must find it so (twiceInARow). It returns the last round it read.
// With no_single_copies, no node may report a record that is on that node only either.
// The wait reads streams and KV buckets only: the director's health report does not list
// consumers, which keep copies of their own.
func (sr *scenarioRun) waitCopies(st config.ScenarioStep, since time.Time, within time.Duration) (healthRound, bool, error) {
	want := stepCopiesWant(st)
	complete := func(r healthRound) bool { return sr.healthy(r) && copiesCompleteFor(r, want) }
	if want.wanted() {
		complete = twiceInARow(complete)
	}
	return sr.waitRoundAfter(since, within, complete)
}

// waitRound waits for a round that satisfies ok, reading the prober's
// newest round twice a second. Only a round that began after the last
// disruption counts.
func (sr *scenarioRun) waitRound(within time.Duration, ok func(healthRound) bool) (healthRound, bool, error) {
	return sr.waitRoundAfter(sr.lastDisruption, within, ok)
}

// waitRoundAfter waits for a round that began after since and satisfies ok,
// reading the prober's newest round twice a second.
func (sr *scenarioRun) waitRoundAfter(since time.Time, within time.Duration, ok func(healthRound) bool) (healthRound, bool, error) {
	deadline := time.Now().Add(within)
	var last healthRound
	for {
		if r, have := sr.probe.latest(); have {
			last = r
			if r.At.After(since) && ok(r) {
				return r, true, nil
			}
		}
		if time.Now().After(deadline) {
			return last, false, nil
		}
		if err := sleepCtx(sr.ctx, 500*time.Millisecond); err != nil {
			return last, false, fmt.Errorf("interrupted: %w", err)
		}
	}
}

func (sr *scenarioRun) startLoad() error {
	if !sr.loadStarted.IsZero() {
		return nil
	}
	if !sr.tc.HasGenerator() {
		sr.loadStarted = time.Now()
		return nil
	}
	fmt.Println("  starting the load (http_ack generator)…")
	// --no-deps: the generator depends on node 1, and a plain `up` would
	// start node 1 again if a step had stopped it.
	if err := sr.orch.RestartServices("generator"); err != nil {
		return fmt.Errorf("starting the generator: %w", err)
	}
	sr.loadStarted = time.Now()
	return nil
}

// pauseLoad freezes the load's containers (docker pause), or lets them go
// on. A frozen client sends nothing, and the answer to a post it sent just
// before the pause waits until it runs again. A case pauses the load so that
// a node a step stops next holds no record it took in a moment before: a
// stop then shows what the node keeps of its queues, not what it does with
// the records of its last moment.
func (sr *scenarioRun) pauseLoad(pause bool) (bool, string, error) {
	if sr.loadStarted.IsZero() {
		return false, "the load has not started", nil
	}
	verb := "unpause"
	if pause {
		verb = "pause"
	}
	for _, c := range sr.orch.GeneratorContainers() {
		if err := dockerCmd(sr.ctx, 30*time.Second, verb, c); err != nil {
			return false, fmt.Sprintf("docker %s %s: %v", verb, c, err), nil
		}
	}
	sr.loadPaused = pause
	if pause {
		return true, "the load is paused", nil
	}
	return true, "the load goes on", nil
}

func (sr *scenarioRun) witnessAction(i int, st config.ScenarioStep) (bool, string, error) {
	down := st.Do == "witness_down"
	if down {
		sr.disrupt(i, st.Do, 0)
		sr.inject("the witness is down", time.Time{})
	} else {
		sr.endInjected("the witness is down")
	}
	switch sr.sc.Witness {
	case "dir":
		mode := "0777"
		if down {
			mode = "000"
		}
		// Any running node can change the shared volume.
		for n := 1; n <= len(sr.containers); n++ {
			if !containerRunning(sr.containers[n-1]) {
				continue
			}
			if err := dockerCmd(sr.ctx, 30*time.Second, "exec", "-u", "0", sr.containers[n-1], "chmod", mode, sr.sc.WitnessDirOrDefault()); err != nil {
				return false, fmt.Sprintf("chmod %s on the witness directory: %v", mode, err), nil
			}
			if down {
				return true, "the witness directory refuses access (mode 000)", nil
			}
			return true, "the witness directory is writable again", nil
		}
		return false, "no running node to change the witness directory from", nil
	default:
		// A witness behind a proxy named "witness" is cut at the proxy, so
		// the store keeps its records. Otherwise the store is paused.
		for _, p := range sr.sc.Proxies {
			if p.Name == "witness" {
				if err := toxiproxySetEnabled(sr.sc.ToxiproxyHostPortOrDefault(), "witness", !down); err != nil {
					return false, err.Error(), nil
				}
				if down {
					return true, "the witness proxy refuses connections", nil
				}
				return true, "the witness proxy accepts connections again", nil
			}
		}
		container := sr.witnessContainer()
		verb := "unpause"
		if down {
			verb = "pause"
		}
		if err := dockerCmd(sr.ctx, 30*time.Second, verb, container); err != nil {
			return false, fmt.Sprintf("docker %s %s: %v", verb, container, err), nil
		}
		return true, fmt.Sprintf("%sd %s", verb, container), nil
	}
}

// witnessContainer names the container of the store that holds the witness.
func (sr *scenarioRun) witnessContainer() string {
	switch sr.sc.Witness {
	case "s3":
		return "bench-minio"
	case "redis":
		return "bench-redis"
	}
	return "bench-azurite"
}

// witnessRestart kills the witness store with SIGKILL and starts it again, as
// in a crash of the store. The store keeps only what it had written to its disk,
// so a later step that needs the record shows whether the record survived.
func (sr *scenarioRun) witnessRestart(i int, st config.ScenarioStep) (bool, string, error) {
	sr.disrupt(i, st.Do, 0)
	container := sr.witnessContainer()
	if err := dockerCmd(sr.ctx, 30*time.Second, "kill", "-s", "KILL", container); err != nil {
		return false, fmt.Sprintf("docker kill %s: %v", container, err), nil
	}
	if err := dockerCmd(sr.ctx, 60*time.Second, "start", container); err != nil {
		return false, fmt.Sprintf("docker start %s: %v", container, err), nil
	}
	return true, fmt.Sprintf("killed %s with SIGKILL and started it again", container), nil
}

func (sr *scenarioRun) proxyAction(i int, st config.ScenarioStep) (bool, string, error) {
	port := sr.sc.ToxiproxyHostPortOrDefault()
	switch st.Do {
	case "proxy_down", "proxy_up":
		down := st.Do == "proxy_down"
		if down {
			sr.disrupt(i, st.Do, 0)
			sr.inject("proxy "+st.Proxy+" is down", time.Time{})
		} else {
			sr.endInjected("proxy " + st.Proxy + " is down")
		}
		if err := toxiproxySetEnabled(port, st.Proxy, !down); err != nil {
			return false, err.Error(), nil
		}
		return true, "", nil
	}
	latency, _ := time.ParseDuration(st.Latency)
	jitter, _ := time.ParseDuration(st.Jitter)
	sr.disrupt(i, "proxy_latency "+st.Latency, 0)
	if latency > 0 || jitter > 0 {
		sr.inject("proxy "+st.Proxy+" adds latency", time.Time{})
	} else {
		sr.endInjected("proxy " + st.Proxy + " adds latency")
	}
	if err := toxiproxySetLatency(port, st.Proxy, latency, jitter); err != nil {
		return false, err.Error(), nil
	}
	if latency == 0 {
		return true, fmt.Sprintf("removed the latency on %s", st.Proxy), nil
	}
	return true, fmt.Sprintf("%s now adds %s each way", st.Proxy, latency), nil
}

// scaleTo grows or shrinks the cluster: it rewrites every member's config
// to name the new member list, starts the nodes that join and stops the
// nodes that leave.
func (sr *scenarioRun) scaleTo(i int, st config.ScenarioStep) (bool, string, error) {
	target := st.Nodes
	if target == sr.size {
		return true, "already at that size", nil
	}
	sr.disrupt(i, fmt.Sprintf("scale %d→%d", sr.size, target), 0)
	members := max(target, sr.size)
	// Rewrite the configs of every node that stays or joins.
	for n := 1; n <= members; n++ {
		if n > target {
			continue
		}
		path := orchestrator.ClusterNodeConfigPath(sr.tmpDir, n)
		if err := orchestrator.RenderClusterNodeConfig(sr.configSrc, path, n, target, sr.stage); err != nil {
			return false, fmt.Sprintf("rendering node %d's config for %d nodes: %v", n, target, err), nil
		}
	}
	var started, stopped []int
	if target > sr.size {
		var services []string
		for n := sr.size + 1; n <= target; n++ {
			services = append(services, fmt.Sprintf("subject-%d", n))
			started = append(started, n)
			sr.active[n] = true
		}
		if err := sr.orch.RestartServices(services...); err != nil {
			return false, fmt.Sprintf("starting %v: %v", services, err), nil
		}
		for _, n := range started {
			delete(sr.down, n)
			sr.relink(n)
		}
	} else {
		for n := target + 1; n <= sr.size; n++ {
			if err := dockerCmd(sr.ctx, 60*time.Second, "stop", "-t", "30", sr.containers[n-1]); err != nil {
				return false, fmt.Sprintf("stopping node %d: %v", n, err), nil
			}
			delete(sr.active, n)
			stopped = append(stopped, n)
		}
	}
	prev := sr.size
	sr.size = target
	return true, fmt.Sprintf("cluster %d → %d nodes (started %v, stopped %v)", prev, target, started, stopped), nil
}

// waitVersion waits until every node reports st.Version on /health, as nodes
// that update themselves do one at a time. It records when each node first did,
// so that the report shows the order and the gaps.
func (sr *scenarioRun) waitVersion(st config.ScenarioStep) (bool, string, error) {
	within := st.DurationOr("within", 600*time.Second)
	start := time.Now()
	first := map[int]time.Duration{}
	round, ok, err := sr.waitRound(within, func(r healthRound) bool {
		for _, h := range r.Nodes {
			if _, seen := first[h.Node]; !seen && h.Reachable && h.Version == st.Version {
				first[h.Node] = r.At.Sub(start)
			}
		}
		return len(first) == len(sr.containers)
	})
	if err != nil {
		return false, "", err
	}
	parts := make([]string, 0, len(first))
	for n := 1; n <= len(sr.containers); n++ {
		if d, seen := first[n]; seen {
			sr.record(fmt.Sprintf("%s_node%d", defaultStr(st.Record, "version"), n), float64(d.Milliseconds()))
			parts = append(parts, fmt.Sprintf("node %d after %s", n, fmtMs(d.Milliseconds())))
		}
	}
	if !ok {
		return false, fmt.Sprintf("%d of %d nodes reported version %s within %s (%s): %s", len(first), len(sr.containers), st.Version, within, strings.Join(parts, ", "), describeRound(round)), nil
	}
	return true, fmt.Sprintf("every node reports version %s: %s", st.Version, strings.Join(parts, ", ")), nil
}

// setStage renders every member's config again at another stage
// ({{@.Stage@}}): a change of the cluster's settings, such as the platform
// sends every member at once. Each director reads its changed config by
// itself, within a second or so.
func (sr *scenarioRun) setStage(i int, st config.ScenarioStep) (bool, string, error) {
	sr.disrupt(i, fmt.Sprintf("stage %d→%d", sr.stage, st.Stage), 0)
	for n := 1; n <= sr.size; n++ {
		path := orchestrator.ClusterNodeConfigPath(sr.tmpDir, n)
		if err := orchestrator.RenderClusterNodeConfig(sr.configSrc, path, n, sr.size, st.Stage); err != nil {
			return false, fmt.Sprintf("rendering node %d's config at stage %d: %v", n, st.Stage, err), nil
		}
	}
	prev := sr.stage
	sr.stage = st.Stage
	return true, fmt.Sprintf("the configs of the %d members moved from stage %d to stage %d", sr.size, prev, st.Stage), nil
}

// rollingRestart restarts every active node in turn, followers first and
// the leader last, and waits for a healthy cluster after each. With image,
// it stops each node cleanly and starts it on that image instead: a rolling
// upgrade.
func (sr *scenarioRun) rollingRestart(i int, st config.ScenarioStep) (bool, string, error) {
	within := st.DurationOr("within", 180*time.Second)
	grace := st.DurationOr("grace", 30*time.Second)
	leader := 0
	if r, ok := sr.probe.latest(); ok {
		leader, _ = agreedLeader(r)
	}
	var order []int
	for n := 1; n <= len(sr.containers); n++ {
		if sr.active[n] && n != leader {
			order = append(order, n)
		}
	}
	if leader != 0 {
		order = append(order, leader)
	}
	var lines []string
	for _, n := range order {
		start := time.Now()
		label := "rolling restart"
		if st.Image != "" {
			label = "rolling move to " + sr.imageRef(st.Image)
		}
		sr.disrupt(i, label, n)
		failure, err := sr.rollingNode(i, n, st, grace)
		if err != nil {
			return false, "", err
		}
		if failure != "" {
			return false, failure, nil
		}
		// The node is back, also one that a step had stopped
		delete(sr.down, n)
		sr.relink(n)
		// Only a round that began once the node was back counts. The
		// disruption is noted before the node stops, and a round read while
		// it was stopping could still show every node healthy, with every
		// copy.
		back := time.Now()
		round, ok, err := sr.waitRoundAfter(back, within, func(r healthRound) bool { return sr.healthy(r) })
		if err != nil {
			return false, "", err
		}
		ms := time.Since(start).Milliseconds()
		sr.record(fmt.Sprintf("%s_node%d", defaultStr(st.Record, "rolling_restart"), n), float64(ms))
		if !ok {
			return false, fmt.Sprintf("the cluster was not healthy within %s after restarting node %d: %s", within, n, describeRound(round)), nil
		}
		line := fmt.Sprintf("node %d %s", n, fmtMs(ms))
		if st.WaitCopies {
			// Every stream has all its copies back before the next node stops
			waited := time.Now()
			round, ok, err := sr.waitCopies(st, back, within)
			if err != nil {
				return false, "", err
			}
			copiesMs := time.Since(waited).Milliseconds()
			sr.record(fmt.Sprintf("%s_node%d_copies", defaultStr(st.Record, "rolling_restart"), n), float64(copiesMs))
			if !ok {
				return false, fmt.Sprintf("the streams did not have all their copies back within %s after node %d restarted: %s", within, n, describeCopies(round, stepCopiesWant(st))), nil
			}
			line += fmt.Sprintf(" (copies back %s later)", fmtMs(copiesMs))
		}
		lines = append(lines, line)
	}
	if st.Image != "" {
		return true, fmt.Sprintf("moved to %s and healthy again: %s", sr.imageRef(st.Image), strings.Join(lines, ", ")), nil
	}
	return true, "restarted and healthy again: " + strings.Join(lines, ", "), nil
}

// loadPauseLead is how long a rolling_restart step with pause_load_at_stop
// pauses the load before it stops a node: long enough for the node to hand on
// the records it took in last.
const loadPauseLead = 3 * time.Second

// rollingNode stops node n and starts it again, on st.Image when the step
// names one. With pause_load_at_stop the load is paused from a few seconds
// before the stop until the node has stopped. It returns why it failed, or an
// error when the run must stop.
func (sr *scenarioRun) rollingNode(i, n int, st config.ScenarioStep, grace time.Duration) (string, error) {
	c := sr.containers[n-1]
	graceSecs := strconv.Itoa(int(grace.Seconds()))
	if st.Image == "" && !st.PauseLoadAtStop {
		if err := dockerCmd(sr.ctx, grace+60*time.Second, "restart", "-t", graceSecs, c); err != nil {
			return fmt.Sprintf("restarting node %d: %v", n, err), nil
		}
		return "", nil
	}
	if st.PauseLoadAtStop {
		if ok, detail, _ := sr.pauseLoad(true); !ok {
			return "pausing the load before node " + strconv.Itoa(n) + " stops: " + detail, nil
		}
		if err := sleepCtx(sr.ctx, loadPauseLead); err != nil {
			return "", fmt.Errorf("interrupted: %w", err)
		}
	}
	stopErr := dockerCmd(sr.ctx, grace+30*time.Second, "stop", "-t", graceSecs, c)
	why := ""
	if stopErr == nil {
		why = ungracefulStop(n, c, grace)
	}
	if st.PauseLoadAtStop {
		if ok, detail, _ := sr.pauseLoad(false); !ok {
			return "resuming the load after node " + strconv.Itoa(n) + " stopped: " + detail, nil
		}
	}
	switch {
	case stopErr != nil:
		return fmt.Sprintf("docker stop %s: %v", c, stopErr), nil
	case why != "":
		return why, nil
	case st.Image != "":
		_, failure := sr.moveNodeToImage(i, n, st.Image)
		return failure, nil
	}
	if err := dockerCmd(sr.ctx, 60*time.Second, "start", c); err != nil {
		return fmt.Sprintf("docker start %s: %v", c, err), nil
	}
	return "", nil
}

func defaultStr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// ===== end of run =============================================================

// scenarioReport is the run's full record, written next to the results.
type scenarioReport struct {
	Case  string `json:"case"`
	Image string `json:"image"`
	// ImageID and ImageLabels say exactly which build ran: a tag can move,
	// the ID cannot, and a build usually labels the commit it came from.
	ImageID     string            `json:"image_id,omitempty"`
	ImageLabels map[string]string `json:"image_labels,omitempty"`
	// Images lists every image a node ran, and the step that moved it there,
	// in a case whose nodes change image (start_image, image).
	Images  []scenarioImage `json:"images,omitempty"`
	Nodes   int             `json:"nodes"`
	NodeCPU string          `json:"node_cpu_limit"`
	NodeMem string          `json:"node_mem_limit"`
	Acked   int64           `json:"acked"`
	// Received, Unique, Missing, Duplicates and Extra are the receiver's
	// counts. With several receivers they are the counts of the receiver
	// that missed the most lines, and Receivers lists each one. Unread is that
	// receiver's Unread: set when the counts are from its last answer before
	// it stopped answering, and not judged.
	Unread     string                  `json:"unread,omitempty"`
	Received   int64                   `json:"received"`
	CutLines   int64                   `json:"cut_lines"`
	Unique     int64                   `json:"unique"`
	Missing    int64                   `json:"missing"`
	Duplicates int64                   `json:"duplicates"`
	Extra      int64                   `json:"extra"`
	Latency    latencyStats            `json:"latency"`
	Windows    map[string]latencyStats `json:"latency_windows,omitempty"`
	// AckMaxWindows is the slowest acknowledgement the client waited for in
	// each window between marks, in milliseconds.
	AckMaxWindows map[string]int64 `json:"ack_latency_max_ms_windows,omitempty"`
	// WindowRates is how many lines reached the receiver in each window
	// between marks, a second, from the receiver's arrival timeline. The last
	// mark's window has no end, so it has no rate.
	WindowRates map[string]float64 `json:"window_rates,omitempty"`
	Measures    map[string]float64 `json:"measures_ms"`
	// Counts holds the numbers of lines that steps counted beside their
	// times, such as <record>_lines_acked. They are lines, not milliseconds.
	Counts map[string]int64 `json:"counts,omitempty"`
	// Rows compares a database's rows with the rows that arrived
	// (cluster.scenario.rows).
	Rows *rowsCheck `json:"rows,omitempty"`
	// Pending holds the count_pending steps' counts: the lines sent before a
	// mark that were still on their way when the step ran.
	Pending []pendingCount `json:"pending,omitempty"`
	// Arrived holds the expect_arrived steps' counts: the lines sent between
	// two marks that reached a receiver, counted after the drain.
	Arrived    []arrivedCheck       `json:"arrived,omitempty"`
	Events     []scenarioEvent      `json:"events"`
	Steps      []scenarioStepReport `json:"steps"`
	Leadership leadershipStats      `json:"leadership"`
	Generator  *generatorAck        `json:"generator,omitempty"`
	SeqCheck   *seqCheckResult      `json:"seqcheck,omitempty"`
	// Receivers holds each receiver's counts in a case with several
	// (`receivers:`). Every acknowledged line must reach each of them.
	Receivers []receiverResult `json:"receivers,omitempty"`
	// Queues is what each node still had to deliver after the drain, when lines
	// were missing: it tells a line that waits from one that is lost.
	Queues []nodeQueue `json:"queues,omitempty"`
	// DuplicateRanges groups the lines that arrived twice, with when the
	// first copy and the second copy arrived.
	DuplicateRanges []duplicateRange `json:"duplicate_ranges,omitempty"`
	// RepeatOrigins says which sender brought each copy of the lines that
	// arrived twice, when the receiver tracks posts (RECEIVER_TRACK_POSTS).
	// RepeatPairs counts every pair, of which RepeatOrigins keeps the largest,
	// and UnpairedDuplicates the duplicate lines that came in no numbered post.
	RepeatOrigins      []repeatOrigin `json:"repeat_origins,omitempty"`
	RepeatPairs        int            `json:"repeat_pairs,omitempty"`
	UnpairedDuplicates int64          `json:"unpaired_duplicates,omitempty"`
	Failures           []string       `json:"failures,omitempty"`
	Notes              []string       `json:"notes,omitempty"`
	HealthTrail        []string       `json:"health_trail,omitempty"`
	// Timeline is the receiver's count of arrivals per 100 ms, so that a
	// delivery gap can be measured again after the run.
	Timeline *receiverTimeline `json:"timeline,omitempty"`
	// LogsDir holds every container's log of the run, with docker's
	// timestamps.
	LogsDir string `json:"logs_dir,omitempty"`
}

// summary is the compact part of the report kept in the result row.
func (rep scenarioReport) summary() map[string]any {
	out := map[string]any{
		"image":                    rep.Image,
		"image_id":                 rep.ImageID,
		"acked":                    rep.Acked,
		"missing":                  rep.Missing,
		"duplicates":               rep.Duplicates,
		"cut_lines":                rep.CutLines,
		"latency_max_ms":           rep.Latency.MaxMs,
		"split_brain_ms":           rep.Leadership.SplitBrainMs,
		"max_self_claimed_leaders": rep.Leadership.MaxSelfClaimed,
		"stream_split_ms":          rep.Leadership.StreamSplitMs,
		"leader_changes":           rep.Leadership.LeaderChanges,
	}
	for k, v := range rep.ImageLabels {
		if lk := strings.ToLower(k); strings.Contains(lk, "commit") || strings.Contains(lk, "revision") {
			out["image_revision"] = v
		}
	}
	for _, rr := range rep.Receivers {
		out["missing_"+rr.ID] = rr.Missing
		out["duplicates_"+rr.ID] = rr.Duplicates
		if rr.TriesMarked {
			out["repeats_"+rr.ID] = rr.Repeats
			out["resends_"+rr.ID] = rr.Resends
		}
	}
	// The case's repeats and resends are those of the receiver that repeated the
	// most: rep.SeqCheck is the receiver that missed the most, which may have
	// repeated fewer
	if repeats, resends, marked := mostRepeats(rep); marked {
		out["repeats"] = repeats
		out["resends"] = resends
	}
	for k, v := range rep.Measures {
		out["ms_"+k] = v
	}
	for k, v := range rep.Counts {
		out["count_"+k] = v
	}
	if rep.Rows != nil && rep.Rows.Error == "" {
		out["rows_written"] = rep.Rows.Written
		out["rows_missing"] = rep.Rows.Missing
		out["rows_twice"] = rep.Rows.ArrivedTwice
	}
	if len(rep.Images) > 0 {
		var moves []string
		for _, im := range rep.Images {
			moves = append(moves, fmt.Sprintf("node %d at step %d: %s (%s)", im.Node, im.Step, im.Image, im.ImageID))
		}
		out["node_images"] = moves
	}
	for _, p := range rep.Pending {
		// A count that could not be finished is left out, not reported as 0.
		if p.ArrivedLater != nil {
			out["pending_"+p.Name] = *p.ArrivedLater
		}
	}
	for _, a := range rep.Arrived {
		// A window that could not be counted is left out, not reported as 0.
		if a.Arrived != nil {
			out["arrived_"+a.Name] = *a.Arrived
		}
	}
	for i, ev := range rep.Events {
		out[fmt.Sprintf("event%d_%s_gap_ms", i, strings.ReplaceAll(ev.Do, " ", "_"))] = ev.GapMs
	}
	return out
}

// judgeStreamLeaderless returns why the longest stretch a stream had no
// leader fails the case's limit, or "". A limit fails too when no clustered
// node reported a stream: then nothing was measured.
func judgeStreamLeaderless(l leadershipStats, limit *int64) string {
	if limit == nil {
		return ""
	}
	if l.StreamsReported == 0 {
		return "no clustered node reported a stream, so it is not known how long a stream had no leader"
	}
	if l.StreamLeaderlessMs <= *limit {
		return ""
	}
	iv := l.StreamLeaderless
	if iv == nil {
		// Validation refuses a negative limit, the only way to get here.
		return fmt.Sprintf("max_stream_leaderless_ms must not be negative, got %d", *limit)
	}
	return fmt.Sprintf("stream %s had no leader for %s from %s (max_stream_leaderless_ms %d)%s",
		iv.Stream, fmtMs(l.StreamLeaderlessMs), iv.From.UTC().Format("15:04:05.000"), *limit, describeCopiesReports(iv.Copies))
}

// judgeStreamSplit fails a run in which two nodes both named themselves the
// leader of one stream for longer than the limit without a break. It judges the
// longest stretch, never the sum of the stretches. A nil limit judges nothing.
func judgeStreamSplit(l leadershipStats, limit *int64) string {
	if limit == nil {
		return ""
	}
	if l.StreamsReported == 0 {
		return "no clustered node reported a stream, so it is not known whether a stream had two leaders"
	}
	var longest *splitInterval
	for i := range l.StreamSplits {
		if longest == nil || l.StreamSplits[i].LastsMs > longest.LastsMs {
			longest = &l.StreamSplits[i]
		}
	}
	if longest == nil || longest.LastsMs <= *limit {
		return ""
	}
	return fmt.Sprintf("nodes %v both named themselves the leader of stream %s for %s from %s (max_stream_split_ms %d)",
		longest.Nodes, longest.Stream, fmtMs(longest.LastsMs), longest.From.UTC().Format("15:04:05.000"), *limit)
}

// describeCopiesReports says, after a stream without a leader, which nodes reported
// it and which copies they saw down, or that no node did.
func describeCopiesReports(reports []copiesReport) string {
	if len(reports) == 0 {
		return ""
	}
	parts := make([]string, 0, len(reports))
	for _, c := range reports {
		part := fmt.Sprintf("n%d: %d of %d copies", c.Node, c.Actual, c.Desired)
		if len(c.OfflinePeers) > 0 {
			part += ", down or behind " + strings.Join(c.OfflinePeers, " ")
		}
		parts = append(parts, part)
	}
	return "; " + strings.Join(parts, "; ")
}

type scenarioVerdict struct {
	passed  bool
	reasons []string
}

func (sr *scenarioRun) finish() (scenarioReport, scenarioVerdict, error) {
	rep := scenarioReport{
		Case:        sr.tc.Name,
		Image:       sr.subject.ImageRef(),
		ImageID:     sr.imageID,
		ImageLabels: sr.imageLabels,
		Nodes:       sr.tc.Cluster.Nodes,
		Images:      sr.nodeImagesForReport(),
		NodeCPU:     sr.r.runCPULimit,
		NodeMem:     sr.r.runMemLimit,
		Measures:    sr.measures,
		Counts:      sr.counts,
		Notes:       sr.notes,
	}

	if !sr.tc.HasGenerator() {
		return sr.finishWithoutLoad(rep)
	}

	// Validation keeps a case from ending with the load paused. Were that to
	// change, the frozen client would never end, so let it go on.
	if sr.loadPaused {
		if ok, detail, _ := sr.pauseLoad(false); !ok {
			sr.failures = append(sr.failures, "the load was still paused at the end, and could not be resumed: "+detail)
		} else {
			sr.notes = append(sr.notes, "the load was still paused at the end, and was resumed")
		}
	}

	// The load ends after its duration plus the generator's drain timeout,
	// in which it retries any batch not yet acknowledged.
	genBudget := sr.tc.DurationOrDefault(2*time.Minute) + 3*time.Minute
	fmt.Printf("  waiting for the load to finish (up to %s)…\n", genBudget.Round(time.Second))
	if err := sr.orch.WaitForGeneratorExit(genBudget); err != nil {
		if sr.ctx.Err() != nil {
			return rep, scenarioVerdict{}, fmt.Errorf("interrupted: %w", sr.ctx.Err())
		}
		sr.failures = append(sr.failures, fmt.Sprintf("the generator did not finish cleanly: %v", firstLine(err.Error())))
	}
	gen := parseGeneratorAck(sr.orch.GeneratorStdout())
	rep.Generator = gen
	acked := map[string]int64{}
	if gen != nil && gen.Ack != nil {
		acked = gen.Ack.AckedPerConn
		rep.Acked = gen.Ack.LinesAcked
		fmt.Printf("  generator: %d lines acknowledged, %d requests, %d failed, %d failovers, %d left unacknowledged\n",
			gen.Ack.LinesAcked, gen.Ack.Requests, gen.Ack.Failures, gen.Ack.Failovers, gen.Ack.LinesUnacked)
	} else {
		sr.failures = append(sr.failures, "the generator's acknowledgement summary is missing")
	}
	if why := untoldResendsFailure(gen); why != "" {
		sr.failures = append(sr.failures, why)
	}
	if why := noRotationFailure(gen); why != "" {
		sr.failures = append(sr.failures, why)
	}
	if gen != nil && gen.Ack != nil && gen.Ack.RotationAsked {
		fmt.Printf("  generator: rotated its files %d times, by %s\n", gen.Ack.Rotations, gen.Ack.RotationMode)
	}

	// Drain: wait until every acknowledged line arrived at every receiver,
	// or nothing new arrives at one for the quiet time, within the drain budget.
	drain := sr.sc.DrainOrDefault()
	fmt.Printf("  draining (up to %s)…\n", drain)
	deadline := time.Now().Add(drain)
	recvResults := make([]receiverResult, 0, len(sr.receivers))
	for _, rc := range sr.receivers {
		res, err := sr.checkReceiver(rc, acked, deadline)
		if err != nil {
			return rep, scenarioVerdict{}, err
		}
		recvResults = append(recvResults, res)
	}
	// The top-level counts are those of the receiver that missed the most
	// lines; with one receiver, its own. A case with several receivers
	// lists each of them too.
	takeWorstReceiver(&rep, recvResults)
	for _, res := range recvResults {
		rep.CutLines += res.CutLines
	}
	if sr.tc.MultiReceiver() {
		rep.Receivers = recvResults
	}
	if slices.ContainsFunc(recvResults, receiverResult.missesLines) {
		rep.Queues = queuesAfterDrain(sr.ctx, sr.containers, sr.active)
	}
	// A case can collect database rows beside the load: compare them now
	// that the load has ended. The rows check stops the row writer first.
	if sr.sc.Rows != nil {
		rows := sr.checkRows()
		rep.Rows = &rows
	}
	rep, v := sr.judgeAfterDrain(rep, gen, recvResults)
	return rep, v, nil
}

// judgeAfterDrain is the end of a run with the load, once every line that will
// arrive has arrived (finish): the steps' counts and windows, the latencies,
// the leader timeline, and the verdict. It reads the receivers and the
// prober's rounds only, so a test can drive it.
func (sr *scenarioRun) judgeAfterDrain(rep scenarioReport, gen *generatorAck, recvResults []receiverResult) (scenarioReport, scenarioVerdict) {
	sr.checkRefusals()
	// The count_pending steps: count again, now that every line that will
	// arrive has arrived.
	sr.countPendingAfterDrain()
	// The receiver counts lines by when they were sent, whether or not the
	// client had them confirmed. The client retries a batch until it is
	// confirmed, so only lines still unconfirmed at the end of the run can be
	// counted without a confirmation. Say so when there are any.
	if len(sr.pending) > 0 && gen != nil && gen.Ack != nil && gen.Ack.LinesUnacked > 0 {
		sr.notes = append(sr.notes, fmt.Sprintf("the client left %d lines unconfirmed; a count_pending count can include those of them sent before its mark", gen.Ack.LinesUnacked))
	}
	rep.Pending = sr.pending

	// The expect_arrived steps: count each window now that every line that
	// will arrive has arrived. Each read gets the same tries as the other
	// reads after the drain.
	for i := range sr.arrived {
		c := &sr.arrived[i]
		var ls, cs latencyStats
		err := sr.readAfterDrain(afterDrainRetry, func(ctx context.Context) error {
			return receiverGetCtx(ctx, c.port, latencyPath(c.From, c.To), &ls)
		})
		if err == nil && c.CompareTo != "" {
			err = sr.readAfterDrain(afterDrainRetry, func(ctx context.Context) error {
				return receiverGetCtx(ctx, c.comparePort, latencyPath(c.From, c.To), &cs)
			})
		}
		if err != nil {
			reason := fmt.Sprintf("%s: could not count the lines that arrived, so the expectation is not known to hold: %v", c.Name, err)
			if c.Soft {
				sr.notes = append(sr.notes, reason)
			} else {
				sr.failures = append(sr.failures, reason)
			}
			continue
		}
		arrived, compared := int64(ls.Count), int64(cs.Count)
		c.Arrived = &arrived
		at := ""
		if c.Receiver != "" {
			at = " at receiver " + c.Receiver
		}
		of := ""
		if c.CompareTo != "" {
			c.ComparedArrived = &compared
			of = fmt.Sprintf(", and %d at receiver %s", compared, c.CompareTo)
		}
		fmt.Printf("  %s: %d lines sent between marks %q and %q arrived%s%s\n", c.Name, arrived, c.SentAfter, c.SentBefore, at, of)
		if reason := judgeArrived(*c, arrived, compared); reason != "" {
			if c.Soft {
				sr.notes = append(sr.notes, reason)
			} else {
				sr.failures = append(sr.failures, reason)
			}
		}
	}
	rep.Arrived = sr.arrived

	// Latency: the whole run, each window between marks, and the lines
	// sent in the minute after each disruption.
	if ls, err := sr.receiverLatency(time.Time{}, time.Time{}); err == nil {
		rep.Latency = ls
		fmt.Printf("  latency (first arrival): p50 %.0f ms, p95 %.0f ms, p99 %.0f ms, max %.0f ms over %d lines\n",
			ls.P50Ms, ls.P95Ms, ls.P99Ms, ls.MaxMs, ls.Count)
	}
	if len(sr.marks) > 0 {
		rep.Windows = map[string]latencyStats{}
		for i, m := range sr.marks {
			var to time.Time
			if i+1 < len(sr.marks) {
				to = sr.marks[i+1].At
			}
			if ls, err := sr.receiverLatency(m.At, to); err == nil {
				rep.Windows[m.Label] = ls
				fmt.Printf("    window %-16s p50 %6.0f ms  p95 %6.0f ms  p99 %6.0f ms  max %6.0f ms  (%d lines)\n",
					m.Label, ls.P50Ms, ls.P95Ms, ls.P99Ms, ls.MaxMs, ls.Count)
			}
		}
		// The client's slowest confirmation per window, from the generator's
		// per-second maxima. The generator's second 0 is the start of the
		// load, give or take its start-up.
		if gen != nil && gen.Ack != nil && len(gen.Ack.AckLatencyMaxPerSec) > 0 && !sr.loadStarted.IsZero() {
			rep.AckMaxWindows = map[string]int64{}
			for i, m := range sr.marks {
				from := int(m.At.Sub(sr.loadStarted) / time.Second)
				to := len(gen.Ack.AckLatencyMaxPerSec)
				if i+1 < len(sr.marks) {
					to = int(sr.marks[i+1].At.Sub(sr.loadStarted)/time.Second) + 1
				}
				var worst int64
				for s := max(from, 0); s < min(to, len(gen.Ack.AckLatencyMaxPerSec)); s++ {
					worst = max(worst, gen.Ack.AckLatencyMaxPerSec[s])
				}
				rep.AckMaxWindows[m.Label] = worst
			}
		}
	}
	if gen != nil && gen.Ack != nil && gen.Ack.AckLatency != nil {
		a := gen.Ack.AckLatency
		fmt.Printf("  confirmations (client post to 2xx): p50 %d ms, p95 %d ms, p99 %d ms, max %d ms over %d posts\n",
			a.P50, a.P95, a.P99, a.Max, a.Count)
	}
	timeline, terr := sr.receiverTimeline()
	if terr == nil {
		rep.Timeline = &timeline
		if len(sr.marks) > 0 {
			rep.WindowRates = windowRates(sr.marks, timeline)
			for _, m := range sr.marks {
				if rate, ok := rep.WindowRates[m.Label]; ok {
					fmt.Printf("    window %-16s %10.0f lines a second arrived\n", m.Label, rate)
				}
			}
		}
	}
	for i := range sr.events {
		ev := &sr.events[i]
		// A gap belongs to this disruption if it starts before the next one,
		// so that a later disruption's gap is not reported again here.
		window := 120 * time.Second
		if i+1 < len(sr.events) {
			window = min(window, sr.events[i+1].At.Sub(ev.At))
		}
		if terr == nil {
			ev.GapMs, ev.ResumeMs = deliveryGapAfter(timeline, ev.At, window)
		}
		if ls, err := sr.receiverLatency(ev.At.Add(-2*time.Second), ev.At.Add(60*time.Second)); err == nil && ls.Count > 0 {
			ev.LatencyAfter = &ls
		}
		lat := ""
		if ev.LatencyAfter != nil {
			lat = fmt.Sprintf(", max latency %.0f ms", ev.LatencyAfter.MaxMs)
		}
		fmt.Printf("    event %-22s node %d: longest delivery gap %s, resumed %s after%s\n",
			ev.Do, ev.Node, fmtMs(ev.GapMs), fmtMs(ev.ResumeMs), lat)
	}
	rep.Events = sr.events
	rep.Steps = sr.steps

	rounds := sr.probe.all()
	rep.Leadership = analyzeLeadership(rounds, time.Now())
	rep.HealthTrail = healthTrail(rounds)
	fmt.Printf("  leadership: %d rounds read, %d leader changes, most self-named leaders at once %d, two-leader time %s, stream two-leader time %s, longest time a stream had no leader %s\n",
		rep.Leadership.Rounds, rep.Leadership.LeaderChanges, rep.Leadership.MaxSelfClaimed,
		fmtMs(rep.Leadership.SplitBrainMs), fmtMs(rep.Leadership.StreamSplitMs), fmtMs(rep.Leadership.StreamLeaderlessMs))

	// Verdict.
	v := scenarioVerdict{reasons: append(append([]string(nil), sr.failures...), sr.stoppedAtVerdict(rounds)...)}
	ex := sr.sc.Expect
	if ex.MinAcked > 0 && rep.Acked < ex.MinAcked {
		v.reasons = append(v.reasons, fmt.Sprintf("only %d lines were acknowledged, fewer than min_acked %d", rep.Acked, ex.MinAcked))
	}
	if len(rep.Receivers) > 0 {
		v.reasons = append(v.reasons, receiverVerdict(rep.Receivers, ex)...)
		v.reasons = append(v.reasons, sr.countedLossVerdict(rep.Receivers, ex)...)
	} else {
		// The counts of a receiver that stopped answering are from its last
		// answer, and the run failed for that already.
		known := rep.Unread == ""
		if known && ex.MaxLoss != nil && rep.Missing > *ex.MaxLoss {
			v.reasons = append(v.reasons, fmt.Sprintf("%d acknowledged lines never arrived (max_loss %d)", rep.Missing, *ex.MaxLoss))
		}
		if known && ex.MaxDuplicates != nil && rep.Duplicates > *ex.MaxDuplicates {
			v.reasons = append(v.reasons, fmt.Sprintf("%d lines arrived more than once (max_duplicates %d)", rep.Duplicates, *ex.MaxDuplicates))
		}
		v.reasons = append(v.reasons, oneReceiverRepeatVerdict(recvResults, ex)...)
	}
	if said := describeQueues(rep.Queues, stillArriving(recvResults)); said != "" {
		fmt.Printf("  %s\n", said)
		if len(v.reasons) > 0 {
			v.reasons = append(v.reasons, said)
		} else {
			sr.notes = append(sr.notes, said)
		}
	}
	v.reasons = append(v.reasons, unparsedVerdict(recvResults, ex.MaxUnparsed)...)
	if ex.MaxSplitBrainMs != nil && rep.Leadership.SplitBrainMs > *ex.MaxSplitBrainMs {
		v.reasons = append(v.reasons, fmt.Sprintf("two nodes named themselves the leader for %s (max_split_brain_ms %d)",
			fmtMs(rep.Leadership.SplitBrainMs), *ex.MaxSplitBrainMs))
	}
	if reason := judgeStreamLeaderless(rep.Leadership, ex.MaxStreamLeaderlessMs); reason != "" {
		v.reasons = append(v.reasons, reason)
	}
	if reason := judgeStreamSplit(rep.Leadership, ex.MaxStreamSplitMs); reason != "" {
		v.reasons = append(v.reasons, reason)
	}
	v.reasons = append(v.reasons, judgeThroughput(rep.WindowRates, ex.Throughput)...)
	v.reasons = append(v.reasons, copyOutVerdict(rep, ex)...)
	// A judged rows check that never ran fails here instead of passing
	// unseen.
	if reason, _ := judgeRows(rep.Rows, ex.MaxMissingRows, ex.MaxRowsTwice); reason != "" {
		v.reasons = append(v.reasons, reason)
	}
	rep.Failures = v.reasons
	rep.Notes = sr.notes
	v.passed = len(v.reasons) == 0
	return rep, v
}

// windowRates counts the lines that first reached the receiver in each
// window between marks, from the receiver's arrival timeline, and divides
// them by the window's length in seconds. A window runs from its mark to the
// next one, so the last mark has no rate. It counts the buckets that start
// in the window, and a bucket after the last one the receiver has counts as
// one in which nothing arrived. While a cluster is behind its load, which a
// throughput case makes sure of, the rate is how many lines a second the
// cluster delivers.
func windowRates(marks []scenarioMark, tl receiverTimeline) map[string]float64 {
	rates := map[string]float64{}
	if tl.BucketMs <= 0 {
		return rates
	}
	for i := 0; i+1 < len(marks); i++ {
		from, to := bucketAtOrAfter(tl, marks[i].At), bucketAtOrAfter(tl, marks[i+1].At)
		if to <= from || !marks[i+1].At.After(marks[i].At) {
			continue
		}
		var lines int64
		for b := from; b < to && b < len(tl.Unique); b++ {
			lines += int64(tl.Unique[b])
		}
		seconds := marks[i+1].At.Sub(marks[i].At).Seconds()
		rates[marks[i].Label] = float64(lines) / seconds
	}
	return rates
}

// judgeThroughput compares the windows' rates as expect.throughput asks, and
// returns a reason for each comparison that falls short.
func judgeThroughput(rates map[string]float64, expects []config.ScenarioThroughputExpect) []string {
	var reasons []string
	for _, e := range expects {
		window, okWindow := rates[e.Window]
		over, okOver := rates[e.Over]
		switch {
		case !okWindow || !okOver:
			reasons = append(reasons, fmt.Sprintf("windows %q and %q could not be compared: the receiver gave no count for one of them", e.Window, e.Over))
		case over <= 0:
			reasons = append(reasons, fmt.Sprintf("no line sent in window %q arrived, so window %q has nothing to compare with", e.Over, e.Window))
		default:
			ratio := window / over
			fmt.Printf("  throughput: window %q took %.0f lines a second, %.2f times the %.0f of window %q (min_ratio %.2f)\n",
				e.Window, window, ratio, over, e.Over, e.MinRatio)
			if ratio < e.MinRatio {
				reasons = append(reasons, fmt.Sprintf("window %q took %.0f lines a second, %.2f times the %.0f of window %q, less than min_ratio %.2f",
					e.Window, window, ratio, over, e.Over, e.MinRatio))
			}
		}
	}
	return reasons
}

// receiverResult is what one receiver got. In a case with several receivers
// (`receivers:`) every acknowledged line must reach each of them, and the
// report lists each one.
type receiverResult struct {
	ID string `json:"id"`
	// Checked is false when the receiver never answered the sequence check,
	// so that its loss is unknown.
	Checked bool `json:"checked"`
	// Unread is set when the receiver answered the sequence check during the
	// drain but stopped answering before the drain ended. The counts here are
	// then from its last answer, and the run fails because its loss is
	// unknown.
	Unread     string `json:"unread,omitempty"`
	Received   int64  `json:"received"`
	CutLines   int64  `json:"cut_lines"`
	Unique     int64  `json:"unique"`
	Missing    int64  `json:"missing"`
	Duplicates int64  `json:"duplicates"`
	Extra      int64  `json:"extra"`
	// Repeats are the duplicates that the subject delivered twice, and
	// Resends those that the client sent again, when the generator marks its
	// tries (TriesMarked). Without marks, both are 0.
	Repeats     int64           `json:"repeats"`
	Resends     int64           `json:"resends"`
	TriesMarked bool            `json:"tries_marked"`
	SeqCheck    *seqCheckResult `json:"seqcheck,omitempty"`
	// DuplicateRanges groups the lines that arrived at this receiver twice.
	DuplicateRanges []duplicateRange `json:"duplicate_ranges,omitempty"`
	// RepeatOrigins groups them by the posts that brought their copies, when
	// the receiver tracks posts (RECEIVER_TRACK_POSTS): the largest 100 of
	// RepeatPairs pairs. UnpairedDuplicates counts the duplicate lines that
	// came in no numbered post, and so in no pair: over TCP, or in one of the
	// PostsUntracked posts after the receiver's limit.
	RepeatOrigins      []repeatOrigin `json:"repeat_origins,omitempty"`
	RepeatPairs        int            `json:"repeat_pairs,omitempty"`
	UnpairedDuplicates int64          `json:"unpaired_duplicates,omitempty"`
	PostsUntracked     int64          `json:"posts_untracked,omitempty"`
}

// countsKnown reports whether the receiver's counts are its final counts:
// it answered the sequence check, and was still answering when the drain
// ended. Only such counts are judged against the case's limits.
func (r receiverResult) countsKnown() bool {
	return r.Checked && r.Unread == ""
}

// missesLines reports whether acknowledged lines are missing in the receiver's
// final counts.
func (r receiverResult) missesLines() bool {
	return r.countsKnown() && r.Missing > 0
}

// takeWorstReceiver puts the counts of the receiver that missed the most lines
// in the report, and with one receiver, its own (worstReceiver).
func takeWorstReceiver(rep *scenarioReport, recvResults []receiverResult) {
	worst := recvResults[worstReceiver(recvResults)]
	rep.Unread = worst.Unread
	rep.SeqCheck = worst.SeqCheck
	rep.Missing = worst.Missing
	rep.Duplicates = worst.Duplicates
	rep.Extra = worst.Extra
	rep.Unique = worst.Unique
	rep.Received = worst.Received
	rep.DuplicateRanges = worst.DuplicateRanges
	rep.RepeatOrigins = worst.RepeatOrigins
	rep.RepeatPairs = worst.RepeatPairs
	rep.UnpairedDuplicates = worst.UnpairedDuplicates
}

// describe names the receiver in a sentence.
func (rc scenarioReceiver) describe() string {
	if rc.ID == "" {
		return "the receiver"
	}
	return "receiver " + rc.ID
}

// drainReceiver reads receiver rc's sequence check every 2 seconds,
// until every acknowledged line arrived there, or nothing new arrived for the
// case's quiet time, until deadline (drainSeqCheck). It also returns when the
// receiver last answered.
func (sr *scenarioRun) drainReceiver(rc scenarioReceiver, acked map[string]int64, deadline time.Time) (seqCheckResult, bool, time.Time, error) {
	var answered time.Time
	check, checked, err := drainSeqCheck(sr.ctx, func() (seqCheckResult, error) {
		c, err := receiverSeqCheckAt(rc.Port, acked)
		if err == nil {
			answered = time.Now()
		}
		return c, err
	}, deadline, sr.sc.DrainQuietOrDefault(), 2*time.Second)
	return check, checked, answered, err
}

// describeMissing lists missing ranges of SEQs, each with when the lines around
// it were sent where the receiver knows it: "[12 40] sent 10:01:02.250 to
// 10:01:02.900". The missing lines were sent between those two times, so a
// reader can tell which disruption lost them.
func describeMissing(ranges, sentNs [][2]int64) string {
	at := func(ns int64) string {
		if ns <= 0 {
			return "?"
		}
		return time.Unix(0, ns).UTC().Format("15:04:05.000")
	}
	parts := make([]string, len(ranges))
	for i, r := range ranges {
		parts[i] = fmt.Sprintf("[%d %d]", r[0], r[1])
		if i < len(sentNs) && (sentNs[i][0] > 0 || sentNs[i][1] > 0) {
			parts[i] += fmt.Sprintf(" sent %s to %s", at(sentNs[i][0]), at(sentNs[i][1]))
		}
	}
	return strings.Join(parts, ", ")
}

// checkReceiver drains one receiver and reads its counts. It waits until
// every acknowledged line arrived there, or nothing new arrives for the
// case's quiet time (drain_quiet_seconds, 30 seconds by default), until the
// deadline. A receiver that never answers is a failure: a zero count would
// pass max_loss on a check that never ran. So is one that stopped answering
// before the drain ended: its last answer leaves out what arrived after it,
// such as the repeats that max_repeats judges.
//
// When the drain ends on a failed read, the receiver first gets the same tries
// as the reads after the drain (readAfterDrain), for no longer than the drain's
// own limit. A receiver that misses one read at that moment is no reason to
// fail the run.
func (sr *scenarioRun) checkReceiver(rc scenarioReceiver, acked map[string]int64, deadline time.Time) (receiverResult, error) {
	check, checked, answered, err := sr.drainReceiver(rc, acked, deadline)
	if sr.ctx.Err() != nil {
		return receiverResult{}, fmt.Errorf("interrupted: %w", sr.ctx.Err())
	}
	if err != nil {
		err = sr.readAfterDrain(min(afterDrainRetry, sr.sc.DrainOrDefault()), func(ctx context.Context) error {
			c, readErr := receiverSeqCheckCtx(ctx, rc.Port, acked)
			if readErr == nil {
				check, checked, answered = c, true, time.Now()
			}
			return readErr
		})
		if sr.ctx.Err() != nil {
			return receiverResult{}, fmt.Errorf("interrupted: %w", sr.ctx.Err())
		}
	}
	res := receiverResult{ID: rc.ID, Checked: checked, SeqCheck: &check,
		Unique: check.Unique, Missing: check.Missing, Duplicates: check.Duplicates, Extra: check.Extra, CutLines: check.Cut,
		Repeats: check.Repeats, Resends: check.Resends, TriesMarked: check.TriesMarked}
	switch {
	case !checked:
		sr.failures = append(sr.failures, fmt.Sprintf("%s never answered the sequence check, so loss is unknown: %v", rc.describe(), err))
	case err != nil:
		at := answered.UTC().Format("15:04:05.000")
		res.Unread = fmt.Sprintf("the counts are from its last answer at %s UTC, and it did not answer after that: %v", at, err)
		sr.failures = append(sr.failures, fmt.Sprintf("%s last answered the sequence check at %s UTC and stopped answering before the drain ended, so its loss is unknown: %v",
			rc.describe(), at, err))
		fmt.Printf("  %s stopped answering before the drain ended. Its counts below are from its last answer at %s UTC (%v)\n", rc.describe(), at, err)
	}
	// The loss and the repeats come from the sequence check above. This is the
	// count of every line that arrived, which the report shows and no limit
	// judges, so a receiver that answered the sequence check and not this gets
	// a note.
	var m ReceiverMetrics
	metricsErr := sr.readAfterDrain(afterDrainRetry, func(ctx context.Context) error {
		return receiverGetCtx(ctx, rc.Port, "/metrics", &m)
	})
	switch {
	case metricsErr == nil:
		res.Received = m.LinesReceived
	case checked && err == nil:
		sr.notes = append(sr.notes, fmt.Sprintf("could not read how many lines %s received after the drain, so the report shows 0: %v", rc.describe(), metricsErr))
	}
	at := ""
	if rc.ID != "" {
		at = " at receiver " + rc.ID
	}
	fmt.Printf("  delivery%s: %d acknowledged, %d of them arrived, %d missing, %d duplicates, %d extra, %d cut lines\n",
		at, check.Acked, check.ReceivedAcked, check.Missing, check.Duplicates, check.Extra, check.Cut)
	if check.TriesMarked {
		fmt.Printf("    of the duplicates%s, %d are the subject's repeats and %d the client's resends\n", at, check.Repeats, check.Resends)
	}
	for conn, cc := range check.Conns {
		if cc.Missing > 0 {
			fmt.Printf("    conn %s: missing %d, first ranges %s\n", conn, cc.Missing, describeMissing(cc.MissingRanges, cc.MissingSentNs))
		}
	}
	if check.Duplicates > 0 {
		var d duplicatesView
		if err := receiverGetAt(rc.Port, "/duplicates", &d); err == nil {
			res.DuplicateRanges = summarizeDuplicates(d.Samples, 50)
			for i, dr := range res.DuplicateRanges {
				if i == 10 {
					fmt.Printf("    … %d duplicate ranges in all, see the report\n", len(res.DuplicateRanges))
					break
				}
				fmt.Printf("    duplicates conn %d seq %d-%d: sent %s, the copy arrived %s after the first\n",
					dr.Conn, dr.FromSeq, dr.ToSeq, dr.Sent.UTC().Format("15:04:05.000"), fmtMs(dr.CopyAfterMs))
			}
			if len(d.Origins) > 0 {
				res.RepeatOrigins = summarizeOrigins(d, nodeNames(sr.ctx, sr.containers), 100)
			}
			res.RepeatPairs, res.PostsUntracked = len(d.Origins), d.PostsUntracked
			if d.TracksPosts {
				res.UnpairedDuplicates = unpairedDuplicates(d)
			}
			for i, o := range res.RepeatOrigins {
				if i == 12 {
					fmt.Printf("    … %d pairs of posts in all, the largest %d in repeat_origins in the report\n", res.RepeatPairs, len(res.RepeatOrigins))
					break
				}
				fmt.Printf("    %s\n", o.describe())
			}
			if res.UnpairedDuplicates > 0 {
				fmt.Printf("    %d of the %d duplicate lines came in no numbered post, so no pair names them (%d posts came after the receiver's limit)\n",
					res.UnpairedDuplicates, d.Count, d.PostsUntracked)
			}
		}
	}
	return res, nil
}

// worstReceiver returns the index of the receiver that missed the most
// lines, the first of them on a tie. A receiver whose loss is unknown comes
// before one whose loss is known: one that never answered, or one that
// stopped answering before the drain ended.
func worstReceiver(rs []receiverResult) int {
	worst := 0
	for i, r := range rs {
		w := rs[worst]
		if (!r.countsKnown() && w.countsKnown()) || (r.countsKnown() == w.countsKnown() && r.Missing > w.Missing) {
			worst = i
		}
	}
	return worst
}

// receiverVerdict judges each receiver of a case with several against
// max_loss and max_duplicates: every acknowledged line must reach each one.
// A receiver that expect.receivers names is judged by its own limits there,
// and must miss at least its min_loss.
func receiverVerdict(rs []receiverResult, ex config.ScenarioExpect) []string {
	var reasons []string
	for _, r := range rs {
		// A receiver that stopped answering failed the run already, and its last
		// answer is not its final count.
		if r.Unread != "" {
			continue
		}
		maxLoss, maxDuplicates, minLoss := ex.ReceiverLimits(r.ID)
		if minLoss != nil && r.Missing < *minLoss {
			reasons = append(reasons, fmt.Sprintf("only %d acknowledged lines never arrived at receiver %s, fewer than min_loss %d: the loss the case tests did not happen", r.Missing, r.ID, *minLoss))
		}
		if maxLoss != nil && r.Missing > *maxLoss {
			reasons = append(reasons, fmt.Sprintf("%d acknowledged lines never arrived at receiver %s (max_loss %d)", r.Missing, r.ID, *maxLoss))
		}
		if maxDuplicates != nil && r.Duplicates > *maxDuplicates {
			reasons = append(reasons, fmt.Sprintf("%d lines arrived at receiver %s more than once (max_duplicates %d)", r.Duplicates, r.ID, *maxDuplicates))
		}
		reasons = append(reasons, repeatVerdict(r, ex.ReceiverRepeatLimit(r.ID), ex.ReceiverRepeatFloor(r.ID))...)
	}
	return reasons
}

// mostRepeats answers the repeats and the resends of the receiver whose lines
// the subject repeated the most, and whether any receiver's lines carried try
// marks. A case with one receiver answers that receiver's.
func mostRepeats(rep scenarioReport) (repeats, resends int64, marked bool) {
	if len(rep.Receivers) == 0 {
		if rep.SeqCheck == nil || !rep.SeqCheck.TriesMarked {
			return 0, 0, false
		}
		return rep.SeqCheck.Repeats, rep.SeqCheck.Resends, true
	}
	for _, r := range rep.Receivers {
		if !r.TriesMarked {
			continue
		}
		if !marked || r.Repeats > repeats {
			repeats, resends = r.Repeats, r.Resends
		}
		marked = true
	}
	return repeats, resends, marked
}

// unparsedVerdict judges the lines that reached each receiver without a line
// number that it could read (seqCheckResult.Unparsed). A line of the load that
// arrived cut in two is one of them: the piece that starts with the number counts
// as the line, so the loss and repeat checks pass it. A garbled line, or a line
// that the subject wrote itself, counts too. The limit is max_unparsed, and 0
// when the case does not set it. A receiver that never answered the sequence
// check counts none, and the run fails for that already. A receiver that
// stopped answering before the drain ended is not judged either, because its
// counts are from its last answer.
func unparsedVerdict(recvResults []receiverResult, maxUnparsed *int64) []string {
	limit := int64(0)
	if maxUnparsed != nil {
		limit = *maxUnparsed
	}
	var reasons []string
	for _, r := range recvResults {
		if r.SeqCheck == nil || r.SeqCheck.Unparsed <= limit || r.Unread != "" {
			continue
		}
		at := "the receiver"
		if r.ID != "" {
			at = "receiver " + r.ID
		}
		reasons = append(reasons, fmt.Sprintf("%d lines reached %s without a line number that it could read (max_unparsed %d)", r.SeqCheck.Unparsed, at, limit))
	}
	return reasons
}

// oneReceiverRepeatVerdict judges max_repeats and min_repeats in a case with one
// receiver, whose limits are the case's own. A control case with one receiver
// is judged here, so its min_repeats is too.
func oneReceiverRepeatVerdict(recvResults []receiverResult, ex config.ScenarioExpect) []string {
	if len(recvResults) != 1 {
		return nil
	}
	return repeatVerdict(recvResults[0], ex.MaxRepeats, ex.MinRepeats)
}

// repeatVerdict judges max_repeats and min_repeats at one receiver. Without
// marked tries the receiver can not tell a repeat from a resend, so a limit fails
// rather than pass on a count of 0 that nobody took. So does a duplicate whose
// copy lost its mark on the way, which is neither kind and would escape the
// limit. min_repeats fails a control case whose subject repeated fewer lines than
// it must: the repeats that the case shows did not happen, so it tested nothing.
// A receiver that stopped answering before the drain ended is not judged: its
// counts are from its last answer, and the run failed for that already.
func repeatVerdict(r receiverResult, maxRepeats, minRepeats *int64) []string {
	if (maxRepeats == nil && minRepeats == nil) || r.Unread != "" {
		return nil
	}
	name := "the receiver"
	if r.ID != "" {
		name = "receiver " + r.ID
	}
	limit := "max_repeats"
	if maxRepeats == nil {
		limit = "min_repeats"
	}
	switch {
	case !r.Checked:
		return []string{fmt.Sprintf("%s never answered the sequence check, so %s was not checked", name, limit)}
	case !r.TriesMarked:
		return []string{fmt.Sprintf("no line at %s carried a try mark, so %s was not checked: the generator needs GENERATOR_MARK_TRIES", name, limit)}
	case r.Duplicates > r.Repeats+r.Resends:
		return []string{fmt.Sprintf("%d of the lines that arrived at %s more than once carried no try mark, so %s can not tell whether the subject repeated them", r.Duplicates-r.Repeats-r.Resends, name, limit)}
	case maxRepeats != nil && r.Repeats > *maxRepeats:
		return []string{fmt.Sprintf("the subject delivered %d lines to %s more than once (max_repeats %d)", r.Repeats, name, *maxRepeats)}
	case minRepeats != nil && r.Repeats < *minRepeats:
		return []string{fmt.Sprintf("the subject delivered only %d lines to %s more than once, fewer than min_repeats %d: the repeats that the case shows did not happen", r.Repeats, name, *minRepeats)}
	}
	return nil
}

// nodeLogText returns a node container's whole log. A variable, so that tests can
// stand in for docker.
var nodeLogText = func(container string) (string, error) {
	out, err := exec.Command("docker", "logs", container).CombinedOutput()
	if err != nil && len(out) == 0 {
		return "", err
	}
	return string(out), nil
}

// countedLossVerdict judges each receiver that expect.receivers gives a
// counted_loss: the numbers that the nodes' logs report must add up to the lines
// missing at the receiver, within max_gap_pct of them. A subject that loses
// records on purpose must say how many, or its reader learns less than happened.
func (sr *scenarioRun) countedLossVerdict(rs []receiverResult, ex config.ScenarioExpect) []string {
	var reasons []string
	for _, r := range rs {
		own, ok := ex.Receivers[r.ID]
		if !ok || own.CountedLoss == nil || r.Unread != "" {
			continue
		}
		if !r.Checked {
			reasons = append(reasons, fmt.Sprintf("receiver %s never answered the sequence check, so its loss cannot be compared with what the nodes counted", r.ID))
			continue
		}
		re := regexp.MustCompile(own.CountedLoss.Pattern)
		var counted int64
		for _, c := range sr.containers {
			text, err := nodeLogText(c)
			if err != nil {
				reasons = append(reasons, fmt.Sprintf("the log of %s could not be read, so what it counted for receiver %s is not known: %v", c, r.ID, err))
				continue
			}
			for _, m := range re.FindAllStringSubmatch(text, -1) {
				if n, err := strconv.ParseInt(m[1], 10, 64); err == nil {
					counted += n
				}
			}
		}
		reason := ""
		if c := own.CountedLoss; c.OneSided() {
			reason = judgeCountedLossSides(r.ID, counted, r.Missing, *c.MaxUnderPct, *c.MaxOver)
		} else {
			reason = judgeCountedLoss(r.ID, counted, r.Missing, c.MaxGapPct)
		}
		if reason != "" {
			reasons = append(reasons, reason)
		}
	}
	return reasons
}

// judgeCountedLossSides judges each side of a count apart. Below the missing
// lines, it may be off by maxUnderPct of them at most, because a count that is
// too low hides a loss. Above them, it may be off by maxOver lines at most, the
// records that a subject can count as lost while it still delivers them.
func judgeCountedLossSides(id string, counted, missing int64, maxUnderPct float64, maxOver int64) string {
	if counted < missing {
		pct := float64(missing-counted) * 100 / float64(missing)
		if pct <= maxUnderPct {
			return ""
		}
		return fmt.Sprintf("the nodes counted %d lost lines for receiver %s, and %d are missing there: %.1f%% too few (counted_loss.max_under_pct %v)",
			counted, id, missing, pct, maxUnderPct)
	}
	if over := counted - missing; over > maxOver {
		return fmt.Sprintf("the nodes counted %d lost lines for receiver %s, and %d are missing there: %d too many (counted_loss.max_over %d)",
			counted, id, missing, over, maxOver)
	}
	return ""
}

// judgeCountedLoss compares what the nodes counted for a receiver with the lines
// missing there.
func judgeCountedLoss(id string, counted, missing int64, maxGapPct float64) string {
	gap := counted - missing
	if gap < 0 {
		gap = -gap
	}
	if missing == 0 {
		if counted == 0 {
			return ""
		}
		return fmt.Sprintf("the nodes counted %d lost lines for receiver %s, and none is missing there", counted, id)
	}
	pct := float64(gap) * 100 / float64(missing)
	if pct <= maxGapPct {
		return ""
	}
	return fmt.Sprintf("the nodes counted %d lost lines for receiver %s, and %d are missing there: %.0f%% apart (counted_loss.max_gap_pct %v)",
		counted, id, missing, pct, maxGapPct)
}

// judgeRows judges the rows check of a case whose data came from a database
// (cluster.scenario.rows; config validation allows it only without a
// generator). It returns a reason the run fails, or a note when the case does
// not judge its rows, or neither.
func judgeRows(rows *rowsCheck, maxMissing, maxTwice *int64) (reason, note string) {
	// Either limit makes the comparison one the run depends on.
	judge := maxMissing != nil || maxTwice != nil
	if rows == nil {
		if judge {
			return "the database rows were not compared with what arrived", ""
		}
		return "", ""
	}
	var reasons []string
	switch {
	case rows.Error != "" && judge:
		// An unknown count is not zero.
		return "the database rows could not be compared with what arrived: " + rows.Error, ""
	case rows.Error != "":
		return "", "the database rows could not be compared with what arrived: " + rows.Error
	case judge && rows.Written == 0:
		return "the rows query returned no rows, so nothing was compared", ""
	}
	if maxMissing != nil && rows.Missing > *maxMissing {
		reasons = append(reasons, fmt.Sprintf("%d of %d database rows never arrived (max_missing_rows %d); the first: %s",
			rows.Missing, rows.Written, *maxMissing, strings.Join(rows.MissingKeys, ", ")))
	}
	if maxTwice != nil && rows.ArrivedTwice > *maxTwice {
		reasons = append(reasons, fmt.Sprintf("%d of %d database rows arrived more than once (max_rows_twice %d); the first: %s",
			rows.ArrivedTwice, rows.Written, *maxTwice, strings.Join(rows.TwiceKeys, ", ")))
	}
	return strings.Join(reasons, "; "), ""
}

// finishWithoutLoad ends a scenario whose data came from a device the
// cluster collected itself: there are no acknowledged lines, so the receiver's
// own counts (and its hash-based duplicate check, when the case turns it on)
// are reported as they are.
func (sr *scenarioRun) finishWithoutLoad(rep scenarioReport) (scenarioReport, scenarioVerdict, error) {
	sr.checkRefusals()
	if sr.sc.Rows != nil {
		rows := sr.checkRows()
		rep.Rows = &rows
	}
	m, metricsErr := sr.r.queryReceiverMetrics(sr.recvPort, 10*time.Second)
	if metricsErr == nil {
		rep.Received = m.LinesReceived
		rep.Unique = m.UniqueLines
		rep.Duplicates = m.Duplicates
		fmt.Printf("  delivery: %d lines received, %d distinct, %d duplicates\n", m.LinesReceived, m.UniqueLines, m.Duplicates)
	}
	rep.Events = sr.events
	rep.Steps = sr.steps
	rounds := sr.probe.all()
	rep.Leadership = analyzeLeadership(rounds, time.Now())
	rep.HealthTrail = healthTrail(rounds)
	fmt.Printf("  leadership: %d rounds read, %d leader changes, most self-named leaders at once %d, two-leader time %s\n",
		rep.Leadership.Rounds, rep.Leadership.LeaderChanges, rep.Leadership.MaxSelfClaimed, fmtMs(rep.Leadership.SplitBrainMs))
	v := scenarioVerdict{reasons: append(append([]string(nil), sr.failures...), sr.stoppedAtVerdict(rounds)...)}
	reasons, notes := withoutLoadVerdict(rep, sr.sc.Expect, sr.tc.Correctness.ValidateDedup, metricsErr)
	v.reasons = append(v.reasons, reasons...)
	sr.notes = append(sr.notes, notes...)
	rep.Failures = v.reasons
	rep.Notes = sr.notes
	v.passed = len(v.reasons) == 0
	return rep, v, nil
}

// withoutLoadVerdict judges a run whose data came from a device the cluster
// collected itself. dedup says whether the receiver hashes every line
// (correctness.validate_dedup), which is the only duplicate count such a run
// has. metricsErr is the error of reading the receiver's counts.
//
// A count that was never taken is not zero. The first version of these cases
// judged max_duplicates over a count that the receiver's sequence tracker had
// replaced with zero, so rows that arrived twice went unseen.
func withoutLoadVerdict(rep scenarioReport, ex config.ScenarioExpect, dedup bool, metricsErr error) (reasons, notes []string) {
	reasons = append(reasons, copyOutVerdict(rep, ex)...)
	if ex.MinReceived > 0 {
		switch {
		case !dedup:
			reasons = append(reasons, "min_received needs correctness.validate_dedup: without it, the receiver counts no distinct lines")
		case metricsErr != nil:
			reasons = append(reasons, "the receiver's counts could not be read, so min_received was not checked: "+metricsErr.Error())
		case rep.Unique < ex.MinReceived:
			reasons = append(reasons, fmt.Sprintf("%d distinct lines arrived, fewer than min_received %d", rep.Unique, ex.MinReceived))
		}
	}
	if ex.MaxDuplicates != nil {
		switch {
		case !dedup:
			reasons = append(reasons, "max_duplicates needs correctness.validate_dedup: without a generator, the receiver counts duplicates only by hashing every line")
		case metricsErr != nil:
			reasons = append(reasons, "the receiver's counts could not be read, so duplicates were not checked: "+metricsErr.Error())
		case rep.Received > 0 && rep.Unique == 0:
			reasons = append(reasons, fmt.Sprintf("the receiver got %d lines and counted none as distinct, so duplicates were not checked", rep.Received))
		case rep.Duplicates > *ex.MaxDuplicates:
			reasons = append(reasons, fmt.Sprintf("%d lines arrived more than once (max_duplicates %d)", rep.Duplicates, *ex.MaxDuplicates))
		}
	}
	// No limit judges the counts then, but the report still shows them, so a
	// count that could not be read gets a note instead of a silent 0.
	if metricsErr != nil && ex.MinReceived <= 0 && ex.MaxDuplicates == nil {
		notes = append(notes, "could not read the receiver's counts at the end of the run, so the report shows 0 lines received: "+metricsErr.Error())
	}
	if ex.MaxSplitBrainMs != nil && rep.Leadership.SplitBrainMs > *ex.MaxSplitBrainMs {
		reasons = append(reasons, fmt.Sprintf("two nodes named themselves the leader for %s (max_split_brain_ms %d)",
			fmtMs(rep.Leadership.SplitBrainMs), *ex.MaxSplitBrainMs))
	}
	if reason := judgeStreamLeaderless(rep.Leadership, ex.MaxStreamLeaderlessMs); reason != "" {
		reasons = append(reasons, reason)
	}
	if reason := judgeStreamSplit(rep.Leadership, ex.MaxStreamSplitMs); reason != "" {
		reasons = append(reasons, reason)
	}
	// The rows are judged here, in the only verdict a case with rows reaches.
	// A proof run found them reported and never judged: a row was missing, and
	// the case passed.
	reason, note := judgeRows(rep.Rows, ex.MaxMissingRows, ex.MaxRowsTwice)
	if reason != "" {
		reasons = append(reasons, reason)
	}
	if note != "" {
		notes = append(notes, note)
	}
	return reasons, notes
}

// drainSeqCheck reads the receiver's sequence check until every acknowledged
// line has arrived, until the count of arrived lines has not changed for
// quiet, or until deadline. It returns the last check that succeeded, with Quiet
// set when the drain ended because of quiet.
// checked is false when no read succeeded at all, and err is then the last
// error. The loss of such a run is unknown, not zero.
//
// A read that fails is tried again at the next poll, so a receiver that does
// not answer for a few seconds is no problem. But when the deadline comes and
// the last read failed, err is that read's error, even if an earlier read
// succeeded. The check is then out of date: lines and repeats that arrived
// after it are not in it, so the caller must not judge it as the receiver's
// final count.
//
// When the lines carry try marks, the case counts the subject's repeats, and a
// repeat can arrive after the last acknowledged line has: a retry stream that
// waits, or a receiver that reads its destination once a poll. So then the
// drain goes on once nothing is missing, until the count of duplicates has not
// changed for quiet either.
func drainSeqCheck(ctx context.Context, read func() (seqCheckResult, error), deadline time.Time, quiet, poll time.Duration) (check seqCheckResult, checked bool, err error) {
	var lastReceived int64 = -1
	quietSince := time.Now()
	var lastDuplicates int64 = -1
	var duplicatesSince time.Time
	for {
		c, readErr := read()
		if readErr == nil {
			check, checked, err = c, true, nil
			if c.Missing == 0 {
				if !c.TriesMarked {
					return check, true, nil
				}
				if c.Duplicates != lastDuplicates {
					lastDuplicates, duplicatesSince = c.Duplicates, time.Now()
				} else if time.Since(duplicatesSince) > quiet {
					return check, true, nil
				}
			} else {
				lastDuplicates = -1
			}
			if c.ReceivedAcked != lastReceived {
				lastReceived = c.ReceivedAcked
				quietSince = time.Now()
			} else if time.Since(quietSince) > quiet {
				check.Quiet = true
				return check, true, nil
			}
		} else {
			err = readErr
		}
		if time.Now().After(deadline) {
			return check, checked, err
		}
		if sleepErr := sleepCtx(ctx, poll); sleepErr != nil {
			return check, checked, sleepErr
		}
	}
}

// deliveryGapAfter finds the longest stretch without a first arrival that
// starts within window after at, and how long after at arrivals resumed. A
// gap that starts within the window is measured to its end, even past the
// window: the window says which gaps belong to this disruption, not how long
// they may last.
func deliveryGapAfter(tl receiverTimeline, at time.Time, window time.Duration) (gapMs, resumeMs int64) {
	if tl.BucketMs <= 0 || len(tl.Unique) == 0 {
		return 0, 0
	}
	bucket := time.Duration(tl.BucketMs) * time.Millisecond
	// A gap starts where its first empty bucket starts. The gaps of this
	// disruption start at or after at and before at+window.
	first := min(bucketAtOrAfter(tl, at), len(tl.Unique))
	last := min(bucketAtOrAfter(tl, at.Add(window)), len(tl.Unique))
	i := first
	// A gap already under way at the first bucket started before at, so it
	// belongs to an earlier disruption: skip it, and look for gaps that
	// start after it.
	if i > 0 && i < len(tl.Unique) && tl.Unique[i-1] == 0 {
		for i < len(tl.Unique) && tl.Unique[i] == 0 {
			i++
		}
	}
	bestLen, bestEnd := 0, -1
	for i < last {
		if tl.Unique[i] != 0 {
			i++
			continue
		}
		start := i
		for i < len(tl.Unique) && tl.Unique[i] == 0 {
			i++
		}
		if i-start > bestLen {
			bestLen, bestEnd = i-start, i
		}
	}
	if bestLen == 0 {
		return 0, 0
	}
	gapMs = int64(bestLen) * tl.BucketMs
	resumeAt := tl.StartNs + int64(bestEnd)*int64(bucket)
	resumeMs = (resumeAt - at.UnixNano()) / int64(time.Millisecond)
	if resumeMs < 0 {
		resumeMs = 0
	}
	return gapMs, resumeMs
}

// bucketAtOrAfter returns the index of the first timeline bucket that starts
// at or after t.
func bucketAtOrAfter(tl receiverTimeline, t time.Time) int {
	b := tl.BucketMs * int64(time.Millisecond)
	off := t.UnixNano() - tl.StartNs
	if off <= 0 {
		return 0
	}
	return int((off + b - 1) / b)
}

// duplicatesView is the receiver's /duplicates answer. Origins and Posts are
// there when the receiver tracks posts (RECEIVER_TRACK_POSTS).
type duplicatesView struct {
	Count     int64       `json:"count"`
	Samples   []dupSample `json:"samples"`
	Truncated bool        `json:"truncated"`
	Origins   []dupOrigin `json:"origins"`
	Posts     []dupPost   `json:"posts"`
	// PostsUntracked counts the posts after the receiver's limit, which
	// numbers none of them, and TracksPosts says that it numbers posts.
	PostsUntracked int64 `json:"posts_untracked"`
	TracksPosts    bool  `json:"tracks_posts"`
}

// unpairedDuplicates counts the duplicate lines that no pair of posts names:
// those that came in no numbered post.
func unpairedDuplicates(d duplicatesView) int64 {
	paired := int64(0)
	for _, o := range d.Origins {
		paired += o.Lines
	}
	return max(d.Count-paired, 0)
}

// dupOrigin counts the lines that came again in one pair of posts: the post
// that first brought them (0 when it is not known), and the post of the copy.
type dupOrigin struct {
	FirstPost int64  `json:"first_post"`
	Post      int64  `json:"post"`
	Kind      string `json:"kind"`
	Lines     int64  `json:"lines"`
}

// dupPost is one post that the receiver numbered: who sent it, when it
// arrived, its lines, how many of them had come before, and the span of their
// send times.
type dupPost struct {
	ID        int64  `json:"id"`
	From      string `json:"from"`
	Name      string `json:"name"`
	AtNs      int64  `json:"at_ns"`
	Lines     int64  `json:"lines"`
	Again     int64  `json:"again"`
	MinSentNs int64  `json:"min_sent_ns"`
	MaxSentNs int64  `json:"max_sent_ns"`
}

// repeatOrigin counts the lines that came again in one pair of posts. First is
// the post that first brought them, nil when the receiver does not know it, and
// Again the post of the copy. Kind is "repeat" for a copy that the subject
// delivered twice and "resend" for one that the client sent again.
type repeatOrigin struct {
	Kind  string      `json:"kind,omitempty"`
	Lines int64       `json:"lines"`
	First *postReport `json:"first,omitempty"`
	Again postReport  `json:"again"`
}

// postReport is one post in the report: its number at the receiver, its
// sender, when it arrived, its lines and how many of them had come before, and
// when the client sent its first and its last line.
type postReport struct {
	ID        int64     `json:"id"`
	Sender    string    `json:"sender"`
	At        time.Time `json:"at"`
	Lines     int64     `json:"lines"`
	Again     int64     `json:"again"`
	FirstSent time.Time `json:"first_sent,omitzero"`
	LastSent  time.Time `json:"last_sent,omitzero"`
}

// nodeNames maps each address of the node containers to the node's name, "node
// 1" for the first, and the address of a case's Toxiproxy to toxiproxyName.
//
// Two limits stay. A node that a step restarted, killed and started, or
// connected again may have had another address earlier in the run: a post from
// that address keeps the receiver's name for it, or, if Docker gave the address
// to another node since, that node's name. And behind Toxiproxy, every post
// comes from the proxy, so the nodes behind it cannot be told apart.
func nodeNames(ctx context.Context, containers []string) map[string]string {
	names := map[string]string{}
	name := func(container, as string) {
		inspect, cancel := context.WithTimeout(ctx, nodeNamesWait)
		defer cancel()
		out, err := exec.CommandContext(inspect, "docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", container).Output()
		if err != nil {
			return
		}
		for _, addr := range strings.Fields(string(out)) {
			names[addr] = as
		}
	}
	for i, c := range containers {
		name(c, fmt.Sprintf("node %d", i+1))
	}
	name(toxiproxyContainer, toxiproxyName)
	return names
}

const (
	// nodeNamesWait is how long nodeNames waits for each docker inspect.
	nodeNamesWait = 10 * time.Second
	// toxiproxyContainer is the container of a case's Toxiproxy, and
	// toxiproxyName what a post from it is named.
	toxiproxyContainer = "bench-toxiproxy"
	toxiproxyName      = "Toxiproxy (the nodes behind it can't be told apart)"
)

// summarizeOrigins turns the receiver's pairs of posts into the report's, the
// most lines first, at most limit of them. names maps a sender's address to a
// node's name (nodeNames). A sender that it does not name keeps the name the
// receiver found, or its address.
func summarizeOrigins(d duplicatesView, names map[string]string, limit int) []repeatOrigin {
	posts := make(map[int64]postReport, len(d.Posts))
	for _, p := range d.Posts {
		sender := names[p.From]
		if sender == "" {
			sender = p.Name
		}
		if sender == "" {
			sender = p.From
		}
		r := postReport{ID: p.ID, Sender: sender, At: time.Unix(0, p.AtNs).UTC(), Lines: p.Lines, Again: p.Again}
		if p.MinSentNs > 0 {
			r.FirstSent = time.Unix(0, p.MinSentNs).UTC()
		}
		if p.MaxSentNs > 0 {
			r.LastSent = time.Unix(0, p.MaxSentNs).UTC()
		}
		posts[p.ID] = r
	}
	var out []repeatOrigin
	for _, o := range d.Origins {
		if len(out) == limit {
			break
		}
		again, ok := posts[o.Post]
		if !ok {
			continue
		}
		ro := repeatOrigin{Kind: o.Kind, Lines: o.Lines, Again: again}
		if first, ok := posts[o.FirstPost]; ok {
			ro.First = &first
		}
		out = append(out, ro)
	}
	return out
}

// describe says in one line which posts brought the two copies.
func (o repeatOrigin) describe() string {
	at := func(p postReport) string {
		s := fmt.Sprintf("post %d from %s at %s", p.ID, p.Sender, p.At.Format("15:04:05.000"))
		if !p.FirstSent.IsZero() {
			s += fmt.Sprintf(" (%d lines sent %s to %s)", p.Lines, p.FirstSent.Format("15:04:05.0"), p.LastSent.Format("15:04:05.0"))
		}
		return s
	}
	kind := "duplicate"
	if o.Kind != "" {
		kind = o.Kind
	}
	first := "a post the receiver does not know"
	if o.First != nil {
		first = at(*o.First)
	}
	return fmt.Sprintf("%d %s lines came first in %s, and again in %s", o.Lines, kind, first, at(o.Again))
}

// dupSample is one arrival of a line that had arrived before. FirstNs is
// zero when the receiver does not know the first arrival.
type dupSample struct {
	Conn    int64 `json:"conn"`
	Seq     int64 `json:"seq"`
	SentNs  int64 `json:"sent_ns"`
	FirstNs int64 `json:"first_ns"`
	AtNs    int64 `json:"at_ns"`
}

// duplicateRange is a run of consecutive lines of one CONN that arrived
// twice. Sent is the send time of its first line, First the earliest first
// arrival, Again the earliest arrival of a copy, and CopyAfterMs how long
// after the first copy the second one came.
type duplicateRange struct {
	Conn        int64     `json:"conn"`
	FromSeq     int64     `json:"from_seq"`
	ToSeq       int64     `json:"to_seq"`
	Copies      int       `json:"copies"`
	Sent        time.Time `json:"sent"`
	First       time.Time `json:"first_arrival"`
	Again       time.Time `json:"copy_arrival"`
	CopyAfterMs int64     `json:"copy_after_first_ms"`
}

// summarizeDuplicates groups duplicate arrivals into runs of consecutive
// lines per CONN, at most limit runs.
func summarizeDuplicates(samples []dupSample, limit int) []duplicateRange {
	s := append([]dupSample(nil), samples...)
	sort.Slice(s, func(i, j int) bool {
		if s[i].Conn != s[j].Conn {
			return s[i].Conn < s[j].Conn
		}
		if s[i].Seq != s[j].Seq {
			return s[i].Seq < s[j].Seq
		}
		return s[i].AtNs < s[j].AtNs
	})
	var out []duplicateRange
	minTime := func(cur time.Time, ns int64) time.Time {
		if ns <= 0 {
			return cur
		}
		t := time.Unix(0, ns)
		if cur.IsZero() || t.Before(cur) {
			return t
		}
		return cur
	}
	for _, d := range s {
		n := len(out)
		if n > 0 && out[n-1].Conn == d.Conn && d.Seq <= out[n-1].ToSeq+1 {
			r := &out[n-1]
			r.ToSeq = max(r.ToSeq, d.Seq)
			r.Copies++
			r.Sent = minTime(r.Sent, d.SentNs)
			r.First = minTime(r.First, d.FirstNs)
			r.Again = minTime(r.Again, d.AtNs)
			continue
		}
		if len(out) == limit {
			break
		}
		out = append(out, duplicateRange{
			Conn: d.Conn, FromSeq: d.Seq, ToSeq: d.Seq, Copies: 1,
			Sent: minTime(time.Time{}, d.SentNs), First: minTime(time.Time{}, d.FirstNs), Again: minTime(time.Time{}, d.AtNs),
		})
	}
	for i := range out {
		if !out[i].First.IsZero() && !out[i].Again.IsZero() {
			out[i].CopyAfterMs = out[i].Again.Sub(out[i].First).Milliseconds()
		}
	}
	return out
}

// arrivalsAfter returns when the last line reached the receiver, and how
// many distinct lines arrived after at. When none arrived after at, last is
// at itself.
func arrivalsAfter(tl receiverTimeline, at time.Time) (last time.Time, count int64) {
	last = at
	if tl.BucketMs <= 0 {
		return last, 0
	}
	bucket := time.Duration(tl.BucketMs) * time.Millisecond
	first := max(int((at.UnixNano()-tl.StartNs)/int64(bucket)), 0)
	for i := first; i < len(tl.Unique); i++ {
		if tl.Unique[i] == 0 {
			continue
		}
		count += int64(tl.Unique[i])
		if end := time.Unix(0, tl.StartNs+int64(i+1)*int64(bucket)); end.After(last) {
			last = end
		}
	}
	return last, count
}

// runSteps runs the case's steps in order, and notes when the last one ended
// (stepsEnded): from then on no step takes a node down, and a node that stops
// has stopped by itself (stoppedByItself).
func (sr *scenarioRun) runSteps(steps []config.ScenarioStep) error {
	for i, st := range steps {
		if err := sr.ctx.Err(); err != nil {
			return fmt.Errorf("interrupted: %w", err)
		}
		if err := sr.runStep(i, st); err != nil {
			return err
		}
	}
	sr.stepsEnded = time.Now()
	return nil
}

// testContainerStates, when a test sets it, answers for containerStates at the
// verdict (stoppedAtVerdict). Tests only.
var testContainerStates func(containers []string) map[string]string

// stoppedAtVerdict reads every node's container once more as the verdict is
// made, and returns the failures of stoppedByItself over the probe's rounds
// and that read. The probe's newest round is a few seconds old by then, and a
// node that stopped since would pass. A case without a generator has no
// drain, so it is checked only up to its verdict.
func (sr *scenarioRun) stoppedAtVerdict(rounds []healthRound) []string {
	if sr.stepsEnded.IsZero() {
		return nil
	}
	read := testContainerStates
	if read == nil {
		read = func(containers []string) map[string]string { return containerStates(sr.ctx, containers) }
	}
	states := read(sr.containers)
	last := healthRound{At: time.Now()}
	for i, c := range sr.containers {
		last.Nodes = append(last.Nodes, nodeHealth{Node: i + 1, State: states[c]})
	}
	return sr.stoppedByItself(append(append([]healthRound(nil), rounds...), last))
}

// stoppedByItself returns a failure for each node that stopped by itself
// after the last step: a node that is a member, and that no step took down or
// paused, whose container a round read after the steps found not running, up
// to the verdict. A node that a step cut off still runs its container, so it
// counts. Before, nothing looked at the nodes after the last step, and a node
// that stopped by itself, crashed or ran out of memory there passed unseen as
// long as no confirmed line was lost.
func (sr *scenarioRun) stoppedByItself(rounds []healthRound) []string {
	if sr.stepsEnded.IsZero() {
		return nil
	}
	stopped := map[int]bool{}
	var out []string
	for _, r := range rounds {
		if r.At.Before(sr.stepsEnded) {
			continue
		}
		for _, h := range r.Nodes {
			n := h.Node
			if !sr.active[n] || sr.down[n] || stopped[n] || h.State == "" || h.State == "running" {
				continue
			}
			stopped[n] = true
			out = append(out, fmt.Sprintf("node %d stopped by itself: its container was %s at %s UTC, after the last step, and no step had taken it down",
				n, h.State, r.At.UTC().Format("15:04:05.000")))
		}
	}
	return out
}

// healthTrail keeps one line for every round whose state differs from the
// round before, so the report shows what changed without every round.
func healthTrail(rounds []healthRound) []string {
	var out []string
	prev := ""
	for _, r := range rounds {
		d := describeRound(r)
		if d != prev {
			out = append(out, r.At.UTC().Format("15:04:05.000")+" "+d)
			prev = d
		}
	}
	return out
}

// saveScenarioLogs writes each container's log, with docker's timestamps, to
// <results>/<hardware>/scenarios/<case>-logs/<container>.log. A container
// that does not exist (a spare node that never started) is skipped.
func (r *Runner) saveScenarioLogs(name string, containers []string) (string, error) {
	dir := filepath.Join(r.opts.ResultsDir, hardwareID(), "scenarios", name+"-logs")
	if err := os.RemoveAll(dir); err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	for _, c := range containers {
		// The containers a step replaced with another image first, each in a
		// file of its own named after the step that replaced it.
		for _, kl := range replacedLogs.all(c) {
			name := fmt.Sprintf("%s.before-step-%d.log", c, kl.Step)
			if werr := os.WriteFile(filepath.Join(dir, name), []byte(kl.Text), 0o644); werr != nil {
				return "", werr
			}
		}
		out, err := exec.Command("docker", "logs", "-t", c).CombinedOutput()
		if err != nil && len(out) == 0 {
			continue
		}
		if werr := os.WriteFile(filepath.Join(dir, c+".log"), out, 0o644); werr != nil {
			return "", werr
		}
	}
	return dir, nil
}

func (r *Runner) writeScenarioReport(name string, rep scenarioReport) (string, error) {
	dir := filepath.Join(r.opts.ResultsDir, hardwareID(), "scenarios")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, name+".json")
	return path, os.WriteFile(path, b, 0o644)
}

// ===== helpers ================================================================

func fmtMs(ms int64) string {
	if ms < 1000 {
		return fmt.Sprintf("%d ms", ms)
	}
	return fmt.Sprintf("%.1f s", float64(ms)/1000)
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// ungracefulStop returns why node n, which docker stop ended, did not stop by
// itself, or "" when it did. docker stop sends SIGTERM, and then SIGKILL when
// the grace period runs out. Exit code 137 means that the node needed the
// SIGKILL.
func ungracefulStop(n int, container string, grace time.Duration) string {
	code, oom, err := containerExit(container)
	switch {
	case err != nil:
		return fmt.Sprintf("could not read how node %d's process ended: %v", n, err)
	case oom:
		return fmt.Sprintf("node %d ran out of memory, so its process did not stop by itself", n)
	case code == 137:
		return fmt.Sprintf("node %d did not exit within %s of the SIGTERM, so Docker killed it (exit code 137)", n, grace)
	}
	return ""
}

// dockerCmd runs one docker command with a timeout. Tests replace it.
var dockerCmd = func(ctx context.Context, timeout time.Duration, args ...string) error {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := exec.CommandContext(cctx, "docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// containerID returns a container's full id, or "" when docker cannot inspect
// it. Tests replace it.
var containerID = func(ctx context.Context, container string) string {
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, "docker", "inspect", "-f", "{{.Id}}", container).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// containerNetwork returns the name of the (only) network the container is on.
func containerNetwork(container string) string {
	out, err := exec.Command("docker", "inspect", "-f", "{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}", container).Output()
	if err != nil {
		return ""
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// firstLogLineSince returns the docker timestamp of the first line since t
// that contains needle. It returns an error when the log cannot be read, so
// that a caller does not take an unread log for a log without the line.
func firstLogLineSince(container, needle string, t time.Time) (time.Time, bool, error) {
	at, _, found, err := firstLogLineInWindow(container, []string{needle}, t, time.Time{})
	return at, found, err
}

// errNoContainer is the error readLogWindow returns for a container that does
// not exist: a spare node that never started.
var errNoContainer = errors.New("no such container")

// readLogWindow returns what a container logged from since up to until, as
// `docker logs -t` prints it. A zero until reads up to the moment of the read.
// Tests replace it.
var readLogWindow = func(container string, since, until time.Time) (string, error) {
	args := []string{"logs", "-t", "--since", since.UTC().Format(time.RFC3339Nano)}
	if !until.IsZero() {
		args = append(args, "--until", until.UTC().Format(time.RFC3339Nano))
	}
	out, err := exec.Command("docker", append(args, container)...).CombinedOutput()
	if err != nil {
		if strings.Contains(string(out), "No such container") {
			return "", fmt.Errorf("%w: %s", errNoContainer, container)
		}
		return "", fmt.Errorf("docker logs %s: %w: %s", container, err, strings.TrimSpace(string(out)))
	}
	// What the containers a step replaced logged comes first: it is older.
	return replacedLogs.window(container, since, until) + string(out), nil
}

// firstLogLineInWindow returns the docker timestamp of the first line from
// since up to until that contains any of the needles, and the needle it
// contains. A zero until leaves the window open: up to the moment of the read.
// It returns an error when the log cannot be read.
func firstLogLineInWindow(container string, needles []string, since, until time.Time) (time.Time, string, bool, error) {
	out, err := readLogWindow(container, since, until)
	if err != nil {
		return time.Time{}, "", false, err
	}
	at, needle, found := firstMatchingLine(out, needles, until)
	return at, needle, found, nil
}

// firstMatchingLine finds the first line of `docker logs -t` output that
// contains any of the needles, and returns its timestamp and that needle. A
// line stamped after a non-zero until is outside the window and does not count.
func firstMatchingLine(out string, needles []string, until time.Time) (time.Time, string, bool) {
	for _, line := range strings.Split(out, "\n") {
		for _, needle := range needles {
			if !strings.Contains(line, needle) {
				continue
			}
			ts, _, _ := strings.Cut(line, " ")
			at, perr := time.Parse(time.RFC3339Nano, ts)
			if perr != nil || (!until.IsZero() && at.After(until)) {
				continue
			}
			return at, needle, true
		}
	}
	return time.Time{}, "", false
}

// readProgressBaseline reads the client's progress, trying up to tries times,
// wait apart. It reports false when no read succeeded or the run stopped.
func readProgressBaseline(ctx context.Context, read func() (genProgress, bool), tries int, wait time.Duration) (genProgress, bool) {
	for i := 0; i < tries; i++ {
		if p, ok := read(); ok {
			return p, true
		}
		if i+1 < tries {
			if err := sleepCtx(ctx, wait); err != nil {
				return genProgress{}, false
			}
		}
	}
	return genProgress{}, false
}

// noLogNodes returns the nodes an expect_no_log step reads: every node
// container for "all", else the one node the selector names.
func (sr *scenarioRun) noLogNodes(sel string) ([]int, error) {
	if sel == "all" {
		nodes := make([]int, len(sr.containers))
		for i := range sr.containers {
			nodes[i] = i + 1
		}
		return nodes, nil
	}
	n, err := sr.resolveNode(sel)
	if err != nil {
		return nil, err
	}
	return []int{n}, nil
}

// earliestLogMatch asks each node for its first matching line and returns the
// node whose line came first, its time and the text it matched. find reports
// a node's first match, or false when it has none, or an error when it cannot
// read the node's log. The returned error names every node whose log could not
// be read. A step that checks that a line was not logged must not pass on a
// log it never read.
func earliestLogMatch(nodes []int, find func(n int) (time.Time, string, bool, error)) (int, time.Time, string, bool, error) {
	bestNode, bestAt, bestLine := 0, time.Time{}, ""
	var errs []error
	for _, n := range nodes {
		at, line, found, err := find(n)
		if err != nil {
			errs = append(errs, fmt.Errorf("node %d: %w", n, err))
			continue
		}
		if !found {
			continue
		}
		if bestNode == 0 || at.Before(bestAt) {
			bestNode, bestAt, bestLine = n, at, line
		}
	}
	return bestNode, bestAt, bestLine, bestNode != 0, errors.Join(errs...)
}

// quoteLines names the texts a log step looks for: one quoted text, or the
// quoted texts joined with "or".
func quoteLines(lines []string) string {
	quoted := make([]string, len(lines))
	for i, l := range lines {
		quoted[i] = strconv.Quote(l)
	}
	return strings.Join(quoted, " or ")
}

// readGeneratorProgress returns the generator's last PROGRESS line.
func readGeneratorProgress() (genProgress, bool) {
	return readGeneratorProgressOf("bench-generator")
}

// readGeneratorProgressOf returns the last PROGRESS line of the generator
// container with that name.
func readGeneratorProgressOf(container string) (genProgress, bool) {
	out, err := exec.Command("docker", "logs", "--tail", "6", container).CombinedOutput()
	if err != nil {
		return genProgress{}, false
	}
	return parseGeneratorProgress(string(out))
}

// parseGeneratorProgress returns the last PROGRESS line of a generator's log.
func parseGeneratorProgress(out string) (genProgress, bool) {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		m := progressRE.FindStringSubmatch(lines[i])
		if m == nil {
			continue
		}
		tms, _ := strconv.ParseInt(m[1], 10, 64)
		acked, _ := strconv.ParseInt(m[2], 10, 64)
		fails, _ := strconv.ParseInt(m[3], 10, 64)
		pending, _ := strconv.ParseInt(m[4], 10, 64)
		p := genProgress{At: time.UnixMilli(tms), Acked: acked, Failures: fails, Pending: pending}
		if ns, _ := strconv.ParseInt(m[5], 10, 64); ns > 0 {
			p.LastAck = time.Unix(0, ns)
		}
		if pt := progressPerTargetRE.FindStringSubmatch(lines[i]); pt != nil {
			var perTarget map[string]int64
			if json.Unmarshal([]byte(pt[1]), &perTarget) == nil {
				p.AckedPerTarget = perTarget
			}
		}
		return p, true
	}
	return genProgress{}, false
}

// parseGeneratorAck reads the generator's final JSON.
func parseGeneratorAck(stdout string) *generatorAck {
	dec := json.NewDecoder(strings.NewReader(stdout))
	for {
		var g generatorAck
		if err := dec.Decode(&g); err != nil {
			return nil
		}
		if g.Ack != nil {
			return &g
		}
	}
}

// receiverClient bounds every receiver query: a step may have paused the
// receiver, and a query to a paused container would otherwise wait forever.
var receiverClient = &http.Client{Timeout: 10 * time.Second}

// receiverGet queries the first receiver, which the delivery steps, the
// timelines and the latencies read.
func (sr *scenarioRun) receiverGet(path string, out any) error {
	return receiverGetAt(sr.recvPort, path, out)
}

// firstReceiver is the receiver on recvPort, the case's first one: the
// receiver that count_pending, expect_delivery_stops, the timeline and the
// latencies read.
func (sr *scenarioRun) firstReceiver() scenarioReceiver {
	if len(sr.receivers) > 0 {
		return sr.receivers[0]
	}
	return scenarioReceiver{Port: sr.recvPort}
}

// scenarioRefusal is a receiver_refuse step: the receiver it asked to refuse,
// how many requests that receiver had refused before, and the fewest it must
// refuse during the step's refusal.
type scenarioRefusal struct {
	step     int
	receiver scenarioReceiver
	before   int64
	least    int64
}

// refusedSoFar reads how many requests the receiver has refused so far,
// within receiverClient's time limit.
func refusedSoFar(rc scenarioReceiver) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), receiverClient.Timeout)
	defer cancel()
	return refusedSoFarCtx(ctx, rc)
}

// refusedSoFarCtx is refusedSoFar within ctx, which must end the read
// (receiverGetCtx).
func refusedSoFarCtx(ctx context.Context, rc scenarioReceiver) (int64, error) {
	var m struct {
		Refused *int64 `json:"refused_requests"`
	}
	if err := receiverGetCtx(ctx, rc.Port, "/metrics", &m); err != nil {
		return 0, err
	}
	if m.Refused == nil {
		return 0, fmt.Errorf("its /metrics has no refused_requests, so its image cannot refuse")
	}
	return *m.Refused, nil
}

// checkRefusals counts the requests that each receiver_refuse step's receiver
// refused during that step's refusal: from the step to the receiver's next
// refusal, or to the end of the run. A step whose receiver refused fewer than
// the step's least fails the run: too little reached the receiver while it
// refused, so the case tested less than it says, and its verdict says nothing
// about the rest.
func (sr *scenarioRun) checkRefusals() {
	for k, r := range sr.refused {
		after := int64(-1)
		for _, next := range sr.refused[k+1:] {
			if next.receiver.ID == r.receiver.ID {
				after = next.before
				break
			}
		}
		if after < 0 {
			var now int64
			err := sr.readAfterDrain(afterDrainRetry, func(ctx context.Context) error {
				var err error
				now, err = refusedSoFarCtx(ctx, r.receiver)
				return err
			})
			if err != nil {
				sr.failures = append(sr.failures, fmt.Sprintf("step %d (receiver_refuse): could not read how many requests %s refused, so the refusal is not known to have happened: %v", r.step, r.receiver.describe(), err))
				continue
			}
			after = now
		}
		refused := after - r.before
		sr.counts[fmt.Sprintf("refused_requests_step_%d", r.step)] = refused
		fmt.Printf("  step %d: %s refused %d requests\n", r.step, r.receiver.describe(), refused)
		if refused < r.least {
			sr.failures = append(sr.failures, fmt.Sprintf("step %d (receiver_refuse): %s refused %d requests, fewer than the %d the step needs, so the case tested less than it says: too little was sent to it while it refused", r.step, r.receiver.describe(), refused, r.least))
		}
	}
}

// sleepLength returns how long a sleep step sleeps: its for, or a random time between its for and
// its up_to, and the text that says which.
func sleepLength(st config.ScenarioStep) (time.Duration, string) {
	lo := st.DurationOr("for", 0)
	if st.UpTo == "" {
		return lo, ""
	}
	hi, err := time.ParseDuration(st.UpTo)
	if err != nil || hi <= lo {
		return lo, ""
	}
	d := lo + time.Duration(rand.Int64N(int64(hi-lo)))
	d = d.Round(100 * time.Millisecond)
	return d, fmt.Sprintf("slept %s (between %s and %s)", d, lo, hi)
}

// receiverPost asks the receiver whose endpoints are on port to do path.
func receiverPost(port int, path string) error {
	resp, err := receiverClient.Post(fmt.Sprintf("http://localhost:%d%s", port, path), "text/plain", nil) //nolint:noctx // short local call
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// receiverGetAt queries the receiver whose endpoints are on port, within
// receiverClient's time limit.
func receiverGetAt(port int, path string, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), receiverClient.Timeout)
	defer cancel()
	return receiverGetCtx(ctx, port, path, out)
}

// receiverCountClient makes the reads of receiverGetCtx. It has no time limit
// of its own: each read's context sets one, so a read after the drain can take
// the receiverReadLimit that a receiver with many lines needs.
var receiverCountClient = &http.Client{}

// receiverGetCtx queries the receiver whose endpoints are on port, within
// ctx, which must end the read.
func receiverGetCtx(ctx context.Context, port int, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://localhost:%d%s", port, path), nil)
	if err != nil {
		return err
	}
	resp, err := receiverCountClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("receiver %s: %s: %s", path, resp.Status, strings.TrimSpace(string(body)))
	}
	return json.Unmarshal(body, out)
}

// receiverSeqCheckAt asks the receiver on port which acknowledged lines it
// got, within receiverClient's time limit.
func receiverSeqCheckAt(port int, acked map[string]int64) (seqCheckResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), receiverClient.Timeout)
	defer cancel()
	return receiverSeqCheckCtx(ctx, port, acked)
}

// receiverSeqCheckCtx is receiverSeqCheckAt within ctx, which must end the
// read (receiverGetCtx).
func receiverSeqCheckCtx(ctx context.Context, port int, acked map[string]int64) (seqCheckResult, error) {
	keys := make([]string, 0, len(acked))
	for k := range acked {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+":"+strconv.FormatInt(acked[k], 10))
	}
	var out seqCheckResult
	err := receiverGetCtx(ctx, port, "/seqcheck?acked="+url.QueryEscape(strings.Join(parts, ",")), &out)
	return out, err
}

func (sr *scenarioRun) receiverLatency(from, to time.Time) (latencyStats, error) {
	var out latencyStats
	err := sr.receiverGet(latencyPath(from, to), &out)
	return out, err
}

// receiversWithoutDelivery names the receivers that have not yet got
// deliveryLines lines sent from from on: "the receiver" in a case with one, and
// "receiver <id>" for each one of several. A receiver whose counts could not
// be read is in unread instead, with the error.
func (sr *scenarioRun) receiversWithoutDelivery(from time.Time) (waiting, unread []string) {
	recvs := sr.receivers
	if len(recvs) == 0 {
		recvs = []scenarioReceiver{{Port: sr.recvPort}}
	}
	for _, rc := range recvs {
		var ls latencyStats
		switch err := receiverGetAt(rc.Port, latencyPath(from, time.Time{}), &ls); {
		case err != nil:
			unread = append(unread, fmt.Sprintf("%s (%v)", rc.describe(), err))
		case ls.Count < deliveryLines:
			waiting = append(waiting, rc.describe())
		}
	}
	return waiting, unread
}

// waitDeliveryFailure says why a wait_delivery step failed: no line sent after
// the disruption arrived at the receivers in waiting, and the counts of the
// receivers in unread could not be read, so it is not known whether any did.
func waitDeliveryFailure(waiting, unread []string, within time.Duration) string {
	var parts []string
	if len(waiting) > 0 {
		parts = append(parts, fmt.Sprintf("no line sent after the disruption arrived at %s within %s", strings.Join(waiting, ", "), within))
	}
	if len(unread) > 0 {
		parts = append(parts, fmt.Sprintf("could not read the counts of %s, so it is not known whether lines sent after the disruption arrived there within %s", strings.Join(unread, ", "), within))
	}
	return strings.Join(parts, "; ")
}

// latencyPath is the receiver query for the lines sent from from up to to. A
// zero time leaves that end open.
func latencyPath(from, to time.Time) string {
	q := url.Values{}
	if !from.IsZero() {
		q.Set("from_ns", strconv.FormatInt(from.UnixNano(), 10))
	}
	if !to.IsZero() {
		q.Set("to_ns", strconv.FormatInt(to.UnixNano(), 10))
	}
	return "/latency?" + q.Encode()
}

func (sr *scenarioRun) receiverTimeline() (receiverTimeline, error) {
	var out receiverTimeline
	err := sr.receiverGet("/timeline", &out)
	return out, err
}

// ===== Toxiproxy ==============================================================

func toxiproxyDo(port int, method, path string, body any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = strings.NewReader(string(b))
	}
	// Toxiproxy's API is published on IPv4 loopback only, so name it exactly.
	req, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", port, path), rd) //nolint:noctx // short local call
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return fmt.Errorf("toxiproxy %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 && !(method == http.MethodDelete && resp.StatusCode == http.StatusNotFound) {
		return fmt.Errorf("toxiproxy %s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

func toxiproxySetEnabled(port int, proxy string, enabled bool) error {
	return toxiproxyDo(port, http.MethodPost, "/proxies/"+proxy, map[string]any{"enabled": enabled})
}

// toxiproxySetLatency replaces the proxy's latency, in both directions.
// Zero removes it.
func toxiproxySetLatency(port int, proxy string, latency, jitter time.Duration) error {
	for _, stream := range []string{"downstream", "upstream"} {
		name := "bench_latency_" + stream
		if err := toxiproxyDo(port, http.MethodDelete, "/proxies/"+proxy+"/toxics/"+name, nil); err != nil {
			return err
		}
		if latency <= 0 {
			continue
		}
		toxic := map[string]any{
			"name":     name,
			"type":     "latency",
			"stream":   stream,
			"toxicity": 1.0,
			"attributes": map[string]any{
				"latency": int(latency.Milliseconds()),
				"jitter":  int(jitter.Milliseconds()),
			},
		}
		if err := toxiproxyDo(port, http.MethodPost, "/proxies/"+proxy+"/toxics", toxic); err != nil {
			return err
		}
	}
	return nil
}

// imageIdentity returns the local image's short ID and its labels, so a
// result always says which build it ran on.
func imageIdentity(ref string) (string, map[string]string) {
	// The whole config, not .Config.Labels: an image built without labels
	// has no Labels key, and the template fails on a missing key.
	out, err := exec.Command("docker", "image", "inspect", "-f", "{{.Id}}|{{json .Config}}", ref).Output()
	if err != nil {
		return "", nil
	}
	id, configJSON, _ := strings.Cut(strings.TrimSpace(string(out)), "|")
	id = strings.TrimPrefix(id, "sha256:")
	if len(id) > 12 {
		id = id[:12]
	}
	var cfg struct {
		Labels map[string]string `json:"Labels"`
	}
	_ = json.Unmarshal([]byte(configJSON), &cfg)
	return id, cfg.Labels
}

// settlingMarkers are director log lines that mean the cluster is still
// settling: a stream or consumer moved to a new Raft group (its replica
// count changed), or a pipeline stage started or retried its start.
var settlingMarkers = []string{
	"stream remapping",
	"consumer remapping",
	"workqueue service started",
	"Initialization attempt",
}

// lastLogLineSince returns the docker timestamp of the last line since t that
// contains any of the needles. It returns an error when the log cannot be
// read.
func lastLogLineSince(container string, needles []string, t time.Time) (time.Time, bool, error) {
	out, err := readLogWindow(container, t, time.Time{})
	if err != nil {
		return time.Time{}, false, err
	}
	var last time.Time
	found := false
	for _, line := range strings.Split(out, "\n") {
		for _, needle := range needles {
			if !strings.Contains(line, needle) {
				continue
			}
			ts, _, _ := strings.Cut(line, " ")
			if at, perr := time.Parse(time.RFC3339Nano, ts); perr == nil && at.After(last) {
				last, found = at, true
			}
			break
		}
	}
	return last, found, nil
}
