package config

import (
	"encoding/base64"
	"fmt"
	"net"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The actions a director_shared_state_correctness case can run once its
// replicas are up and its placed devices are running. Each one disrupts the
// replica set in the way a serverless platform (Azure Container Apps) or its
// store can, and the driver then checks that the replicas recover.
const (
	// SharedStateActionNone checks the start only: every replica's state bus
	// connects, one replica leads, each placed device runs on one replica, and
	// data flows.
	SharedStateActionNone = ""
	// SharedStateActionPlacement watches the replicas for hold_seconds after the
	// start and checks that no placed device ever runs on two replicas.
	SharedStateActionPlacement = "placement"
	// SharedStateActionKillLeader kills the leader with SIGKILL.
	SharedStateActionKillLeader = "kill_leader"
	// SharedStateActionKillOwner kills, with SIGKILL, a replica that runs a
	// placed device and does not lead.
	SharedStateActionKillOwner = "kill_owner"
	// SharedStateActionKillReceiver kills, with SIGKILL, a replica that a
	// generator sends to and that does not lead: the replica that took the
	// records in. Then it replaces the replica with a new container on an
	// empty disk, as a container platform replaces a replica that failed.
	// What the replica took in and had not passed on is gone with its disk,
	// so a stream shows whether the subject confirmed records it still held
	// only there.
	SharedStateActionKillReceiver = "kill_receiver"
	// SharedStateActionStopLeader stops the leader gracefully (docker stop).
	SharedStateActionStopLeader = "stop_leader"
	// SharedStateActionPauseStore pauses Azurite for outage_seconds, so no
	// replica can reach the store, and then lets it go on.
	SharedStateActionPauseStore = "pause_store"
	// SharedStateActionIsolateReplica disconnects the leader from the network
	// for outage_seconds, so it reaches neither the store nor the other
	// replicas, and then connects it again.
	SharedStateActionIsolateReplica = "isolate_replica"
	// SharedStateActionScaleOutIn starts the standby replica, as a scale-out
	// does, and later stops it gracefully, as a scale-in does.
	SharedStateActionScaleOutIn = "scale_out_in"
	// SharedStateActionColdRestart stops every replica and starts new
	// containers for all of them, on empty disks.
	SharedStateActionColdRestart = "cold_restart"
	// SharedStateActionWrongCredentials runs one replica (bad_replica) with a
	// config whose store credentials are wrong. It has no action after the
	// start: the start is the test.
	SharedStateActionWrongCredentials = "wrong_credentials"
	// SharedStateActionStoreCalls counts the store calls while no data flows
	// (idle_seconds) and under load (load_seconds).
	SharedStateActionStoreCalls = "store_calls"
	// SharedStateActionScaleBacklog stops the receiver of scale_stream, so the
	// replica that stream's generator sends to keeps a backlog, and reads
	// /scale on every replica. Every other replica must report that backlog
	// beyond its own (scale_min_share).
	SharedStateActionScaleBacklog = "scale_backlog"
	// SharedStateActionMoveThenKill stops, gracefully, a replica that runs a
	// placed device and does not lead, so the leader moves the device at once,
	// and kills the replica that runs the shared bus with SIGKILL as soon as
	// the device's new owner says it took the device over.
	SharedStateActionMoveThenKill = "move_then_kill"
	// SharedStateActionStopOwner stops, gracefully, a replica that runs placed
	// devices and does not lead, and does not replace it: a scale-in of a
	// replica that has work.
	SharedStateActionStopOwner = "stop_owner"
	// SharedStateActionRollingRestart stops each replica in turn, gracefully,
	// and replaces it with a new container on an empty disk, as a new revision
	// of a container app does. It waits for each new replica to rejoin and for
	// the replica set to settle before it stops the next. The leader goes last.
	SharedStateActionRollingRestart = "rolling_restart"
	// SharedStateActionRollingKill kills each replica in turn with SIGKILL and
	// replaces it with a new container on an empty disk, as a container
	// platform replaces a replica that failed. Like rolling_restart, it waits
	// for each new replica to rejoin and for the replica set to settle before
	// it kills the next, and the leader goes last. Unlike a graceful stop, a
	// kill gives no replica the time to pass on what it holds, so each kill
	// shows whether the subject confirmed records that were still only on
	// that replica's disk.
	SharedStateActionRollingKill = "rolling_kill"
	// SharedStateActionMoveAcrossCutLink cuts the link between the replica that
	// runs move_device, which does not lead, and another replica that does not
	// lead, while both keep the store and the leader. Then it renders the
	// config's third stage, in which {{@.MoveTarget@}} is the second replica's
	// member name: the case allows the device only there, so the leader moves
	// it across the cut link at once. The device must start on the second
	// replica and must never run on both. A case that names move_devices
	// instead lets the action move the first of them that runs on a replica
	// that does not lead, and the third stage reads which one from
	// {{@.MoveDevice@}}.
	SharedStateActionMoveAcrossCutLink = "move_across_cut_link"
	// SharedStateActionKillAll kills every replica at once with SIGKILL, as
	// the loss of the host or the zone that runs them does, and then starts
	// new containers for all of them, on empty disks. No replica passes on
	// what it holds, so the store is the only place the queue is left in.
	SharedStateActionKillAll = "kill_all"
	// SharedStateActionRevisionUpdate does what a new revision of a container
	// app does: it starts every standby replica, waits until each one is
	// ready, and then stops every replica that ran before, all at once, each
	// with grace_seconds to stop. The old replicas are not replaced: the new
	// ones go on alone, as the new revision.
	SharedStateActionRevisionUpdate = "revision_update"
	// SharedStateActionPauseReceivers pauses every receiver for
	// outage_seconds, as a target that is down does, while the senders go
	// on. The replicas keep what they take in as a backlog, and must deliver
	// all of it once the receivers go on.
	SharedStateActionPauseReceivers = "pause_receivers"
	// SharedStateActionSlowStore delays every answer of the store to the
	// replicas by store_delay_ms for outage_seconds, as a store that is far
	// away or under load does, and then lets the answers go at full speed
	// again. Only Azurite can be slowed down.
	SharedStateActionSlowStore = "slow_store"
	// SharedStateActionSplitLeader cuts the links between the leader and
	// every other replica, both ways, for outage_seconds, while every
	// replica still reaches the store and the senders. The others must lead
	// without it, and it must stop leading. Then the links come back.
	SharedStateActionSplitLeader = "split_leader"
	// SharedStateActionCutFollower cuts the links between the leader and one
	// other replica, both ways, for outage_seconds. Every other replica still
	// reaches both, and all of them reach the store and the senders. Then the
	// links come back.
	SharedStateActionCutFollower = "cut_follower"
	// SharedStateActionStarveLeader gives the leader's container only
	// starve_cpus of a CPU for outage_seconds, as a host with too much work
	// does, and then its own limit again.
	SharedStateActionStarveLeader = "starve_leader"
	// SharedStateActionSilenceLeader makes the leader leave the requests to
	// its queue unanswered for outage_seconds, while its heartbeats go on, so
	// that it keeps the lead. silence says whose requests. It needs a director
	// built with fault points, whose environment names the switch's file in
	// VMETRIC_FAULT_SILENCE.
	SharedStateActionSilenceLeader = "silence_leader"
	// SharedStateActionReplaceAndGrow replaces the leader with a new container
	// on an empty disk and then starts the standby replicas one after the
	// other, step_pause_seconds apart, as a container platform does that
	// replaces a replica and then scales out.
	SharedStateActionReplaceAndGrow = "replace_and_grow"
)

// What silence_leader makes the leader leave unanswered.
const (
	// SharedStateSilenceOthers is every request that another replica sent: the
	// leader still answers its own client.
	SharedStateSilenceOthers = "others"
	// SharedStateSilenceAll is every request, its own client's among them.
	SharedStateSilenceAll = "all"
)

var sharedStateActions = []string{
	SharedStateActionNone,
	SharedStateActionPlacement,
	SharedStateActionKillLeader,
	SharedStateActionKillOwner,
	SharedStateActionKillReceiver,
	SharedStateActionStopLeader,
	SharedStateActionPauseStore,
	SharedStateActionIsolateReplica,
	SharedStateActionScaleOutIn,
	SharedStateActionColdRestart,
	SharedStateActionWrongCredentials,
	SharedStateActionStoreCalls,
	SharedStateActionScaleBacklog,
	SharedStateActionMoveThenKill,
	SharedStateActionStopOwner,
	SharedStateActionRollingRestart,
	SharedStateActionRollingKill,
	SharedStateActionMoveAcrossCutLink,
	SharedStateActionKillAll,
	SharedStateActionRevisionUpdate,
	SharedStateActionPauseReceivers,
	SharedStateActionSlowStore,
	SharedStateActionSplitLeader,
	SharedStateActionCutFollower,
	SharedStateActionStarveLeader,
	SharedStateActionSilenceLeader,
	SharedStateActionReplaceAndGrow,
}

// replacingActions are the actions that replace a replica with a new
// container: the replica that action ended, or every replica in turn.
var replacingActions = []string{
	SharedStateActionKillLeader,
	SharedStateActionKillOwner,
	SharedStateActionKillReceiver,
	SharedStateActionStopLeader,
	SharedStateActionColdRestart,
	SharedStateActionMoveThenKill,
	SharedStateActionRollingRestart,
	SharedStateActionRollingKill,
	SharedStateActionKillAll,
	SharedStateActionReplaceAndGrow,
}

// SharedStateConfig describes the replicas of one serverless director that
// keep the state they share in a store (the director's `shared_state`
// setting): which replica leads, which replica runs which device, and every
// device's checkpoint. The harness starts Replicas director containers from
// one config, with no node list, the way Azure Container Apps starts the
// replicas of one app, and the store is the harness's Azurite.
type SharedStateConfig struct {
	// Replicas is how many replicas the harness starts (at least 2). They are
	// subject-1 to subject-<Replicas>.
	Replicas int `yaml:"replicas"`
	// Standby is how many more replicas the harness renders without starting
	// them, for actions that scale out. They follow the started ones.
	Standby int `yaml:"standby"`
	// StartOrder starts the replicas in groups, one group after the other: a
	// group starts once every replica of the group before it has a connected
	// state bus. The first replica to connect takes the store's lease and
	// leads, so this decides which replica leads at the start. Replicas left
	// out start in a last group. Empty starts every replica at once.
	StartOrder [][]int `yaml:"start_order"`
	// Mode is how the replicas share their state, which sets what the driver
	// expects to see: "state_bus" (the default) when shared_state names a store
	// and the pipeline bus is not embedded, "embedded" when the director's own
	// bus runs shared on the store, "store_cluster" when the director's own bus
	// runs as a store cluster (vmmq.cluster.mode store), and "memory" for
	// shared_state.type memory.
	Mode string `yaml:"mode"`
	// SecondStage renders every replica's config again, with {{@.Stage@}} set
	// to 2, once every replica runs and every placed device the first stage
	// enabled runs. A case uses it to enable devices after the leader has
	// placed the first ones: the leader then puts the new devices on the
	// replica that runs the fewest.
	SecondStage bool `yaml:"second_stage"`
	// FirstStageDevices are placed devices the first stage enables. The
	// driver renders the second stage only once each runs on one replica.
	FirstStageDevices []int64 `yaml:"first_stage_devices"`
	// Action is the disruption to run (see the SharedStateAction constants).
	Action string `yaml:"action"`
	// SettleSeconds bounds the wait for the replicas to recover after the
	// action: a new leader, the placed devices running again (default 60).
	SettleSeconds int `yaml:"settle_seconds"`
	// HoldSeconds is how long the placement action watches the replicas
	// (default 60).
	HoldSeconds int `yaml:"hold_seconds"`
	// PlacedDevices are the ids of the devices the leader places on one
	// replica each. The driver follows them through the ownership lease lines
	// the replicas log.
	PlacedDevices []int64 `yaml:"placed_devices"`
	// MaxFailoverSeconds fails the case when a placed device the action moved
	// takes longer than this to run again, counted from the action. For
	// isolate_replica it is how soon another replica must run each device of
	// the cut-off replica, counted from the cut. 0 only reports the time.
	MaxFailoverSeconds float64 `yaml:"max_failover_seconds"`
	// ExpectHealth is the status the director's /health endpoint must report
	// for its shared_state component on every running replica: "ok" (the
	// default) for a state bus, "not_configured" when no state bus runs.
	ExpectHealth string `yaml:"expect_health"`
	// StoreContainer is the blob container that holds the shared state, so the
	// driver can count the store calls the replicas make (default
	// "director-state").
	StoreContainer string `yaml:"store_container"`
	// Store is where the replicas keep their shared state. It tells the driver
	// what pause_store takes away and whether it can count the store calls:
	// "azure_blob" (the default) is Azurite, "s3" is the case's MinIO
	// (`minio:`), "redis" is the case's endpoint named redis, and "share" is
	// a directory every replica mounts at SharePath.
	Store string `yaml:"store"`
	// SharePath is where every replica mounts the share (store "share").
	SharePath string `yaml:"share_path"`
	// ShareServer is what serves the share (store "share"). Empty keeps it in
	// one Docker volume on the host's disk. "smb" puts it on a Samba server,
	// which Docker mounts over SMB 3.1.1, as Container Apps mounts Azure Files.
	// "nfs" puts it on the kernel's NFS server, which Docker mounts over NFS
	// 4.2. Either way the replicas see one directory, and pause_store pauses
	// the server. The host's kernel needs the cifs or nfs module, which the
	// server's container loads when it starts.
	ShareServer string `yaml:"share_server"`
	// SecretValues must never appear in a replica's log or in its /health
	// answer: the store's account key, for one. The driver also looks for
	// three 16-character pieces of each, from its start, its middle and its
	// end.
	SecretValues []string `yaml:"secret_values"`
	// Streams say how the data of each generator must arrive at its receiver.
	Streams []SharedStateStream `yaml:"streams"`

	// OutageSeconds is how long pause_store pauses the store, how long
	// isolate_replica keeps the replica off the network, how long
	// scale_backlog and pause_receivers pause the receivers, how long
	// slow_store slows the store down, how long split_leader and cut_follower
	// keep the links cut, and how long starve_leader and silence_leader keep
	// the leader short of CPU or silent (default 30).
	OutageSeconds int `yaml:"outage_seconds"`
	// OutageStreams are streams that must go on arriving while the store is
	// away: their senders feed devices that keep no shared state.
	OutageStreams []string `yaml:"outage_streams"`
	// OutageHoldOthersSeconds makes pause_store freeze every replica but the
	// one that led before the outage while the store comes back, and for
	// this many seconds after (0, the default, freezes none). The replica
	// that led is then the only one that can take the store's lease again,
	// which is the takeover a director must survive most carefully: its own
	// state from before the outage meets its new state. It must stay under
	// the 15 seconds after which a replica that renews nothing counts as
	// gone.
	OutageHoldOthersSeconds int `yaml:"outage_hold_others_seconds"`
	// BadReplica is the replica whose config carries wrong store credentials
	// (wrong_credentials). The case's config gives it them through
	// {{@.NodeID@}}.
	BadReplica int `yaml:"bad_replica"`
	// BadHealth is the shared_state status /health must report on the bad
	// replica (default "error").
	BadHealth string `yaml:"bad_health"`
	// IdleSeconds and LoadSeconds are the windows store_calls counts the store
	// calls over, before the generators start and while they run (default 60
	// each).
	IdleSeconds int `yaml:"idle_seconds"`
	LoadSeconds int `yaml:"load_seconds"`
	// MaxStoreWritesPerSec and MaxStoreReadsPerSec fail store_calls when the
	// replicas make more calls a second than this under load. 0 only reports.
	MaxStoreWritesPerSec float64 `yaml:"max_store_writes_per_sec"`
	MaxStoreReadsPerSec  float64 `yaml:"max_store_reads_per_sec"`
	// ScaleStream is the stream whose receiver scale_backlog stops, so the
	// replica its generator sends to builds a backlog.
	ScaleStream string `yaml:"scale_stream"`
	// ScaleMinShare is the share of the loaded replica's own backlog that
	// /scale must report (default 0.5): as its total on the loaded replica, and
	// beyond its own backlog on every other replica. The share is rounded up,
	// and is at least 1.
	ScaleMinShare float64 `yaml:"scale_min_share"`
	// StateWriteIntervalSeconds is how often the replica that runs the shared
	// bus should write the state to the store, when the case sets the
	// director's write interval. store_calls then checks, under load, that
	// each gap between two rounds of that replica's segment writes lasts the
	// interval, give or take StateWriteToleranceSeconds. A round is the writes
	// that come within a second of each other, or within a tenth of the
	// interval when that is shorter: a snapshot writes a segment for each
	// stream. A round that comes with a snapshot counts as an interval write,
	// because a bus takes its snapshots with its interval writes.
	// Membership and lease writes keep their own pace and are not judged. 0
	// only reports the gaps.
	StateWriteIntervalSeconds int `yaml:"state_write_interval_seconds"`
	// StateWriteToleranceSeconds is how far a gap may stray from the interval
	// (default: a tenth of the interval, at least 2 seconds).
	StateWriteToleranceSeconds int `yaml:"state_write_tolerance_seconds"`
	// MoveKillWithinMs is how soon after the moved device's new owner took it
	// over move_then_kill must have sent SIGKILL to the replica that runs the
	// shared bus (default 2000).
	MoveKillWithinMs int `yaml:"move_kill_within_ms"`
	// ActionDelaySeconds is how long the driver waits, once every stream has
	// reached its baseline, before it runs the action (default 0). A director
	// that writes its state to the store only every so often has more to lose
	// the longer it has run since its last write.
	ActionDelaySeconds int `yaml:"action_delay_seconds"`
	// MoveDevice is the placed device move_across_cut_link moves.
	MoveDevice int64 `yaml:"move_device"`
	// MoveDevices are the placed devices move_across_cut_link may move, in
	// place of move_device. The action moves the first of them, in this order,
	// that runs on a replica that does not lead. The leader may place a new
	// device on itself, so a case that names one device cannot be sure that
	// the device runs where the move needs it. The config's third stage reads
	// the device that moves from {{@.MoveDevice@}}.
	MoveDevices []int64 `yaml:"move_devices"`
	// CutHoldSeconds is how long move_across_cut_link keeps the link cut
	// before it moves the device, so both replicas notice the cut first
	// (default 10).
	CutHoldSeconds int `yaml:"cut_hold_seconds"`
	// ExpectLogOnce are lines each replica must log exactly once for every
	// time its director starts, matched as plain text.
	ExpectLogOnce []string `yaml:"expect_log_once"`
	// GraceSeconds is how long revision_update gives each old replica to
	// stop before Docker kills it (default 30): a container app's
	// terminationGracePeriodSeconds.
	GraceSeconds int `yaml:"grace_seconds"`
	// BacklogSeconds makes revision_update pause every receiver this long before
	// it starts the new replicas, as a target that is down does. The replicas
	// then hold a backlog all through the update. The receivers go on once the
	// update is over.
	BacklogSeconds int `yaml:"backlog_seconds"`
	// StoreClusterWithinSeconds says that the new revision moves the director
	// from shared mode to the store cluster. The old replicas run mode embedded,
	// and the new ones are set to the store cluster in their config. After it
	// stops the old replicas, revision_update waits this long for /health of
	// every new replica to report store_cluster ok.
	StoreClusterWithinSeconds int `yaml:"store_cluster_within_seconds"`
	// StoreDelayMs is how long slow_store delays each answer of the store
	// (default 200).
	StoreDelayMs int `yaml:"store_delay_ms"`
	// MinCopies is the fewest current copies every stream must have, as its
	// leader reports them on /health, at every read from the start of a
	// scale_out_in to its end. A copy that is offline, or more than a few
	// operations behind, does not count. A rolling action (rolling_kill,
	// rolling_restart) reads it as the fewest copies a stream may want when
	// it waits for the copies before it ends the next replica, as a
	// wait_copies step with copies: wanted reads min_copies. 0: not judged.
	MinCopies int `yaml:"min_copies"`
	// ScaledOutCopies is how many current copies every stream must have
	// once the standby replica of a scale_out_in has joined, within
	// settle_seconds: the copies the director's rule gives a cluster of that
	// size. 0: not judged.
	ScaledOutCopies int `yaml:"scaled_out_copies"`
	// StoreCPULimit and StoreMemLimit cap the store emulator that keeps the
	// replicas' shared state, Azurite or MinIO, in place of the one CPU and
	// the gigabyte that every other container beside the replicas gets. A
	// store cluster in crash-resistant mode confirms a record only once the
	// store holds it, so a store emulator at its CPU limit sets the rate of
	// the whole run, and Azurite needs more CPU for each request as the
	// objects that it keeps in memory pile up. Empty keeps the helpers' limit.
	StoreCPULimit string `yaml:"store_cpu_limit"`
	StoreMemLimit string `yaml:"store_mem_limit"`
	// HelperMemLimit is the memory of every container beside the replicas, in
	// place of a gigabyte: the generators, the receivers and the store
	// emulator, unless store_mem_limit sets the store's own. A receiver keeps
	// every line it gets, so a case that sends more lines than a gigabyte
	// holds needs more. Empty keeps a gigabyte.
	HelperMemLimit string `yaml:"helper_mem_limit"`
	// NextOnReadyPort makes a rolling action (rolling_kill, rolling_restart)
	// end the next replica as soon as the replica that replaced the last one
	// answers 200 on /ready of this port, inside its container, as a
	// platform's rolling update does with its readiness probe. The action then
	// waits neither for the set to settle nor for the streams' copies between
	// two replicas, only once after the last one. The director must open the
	// port (probe.port in its config). 0: the action waits for the set to
	// settle and for every stream's copies, as before.
	NextOnReadyPort int `yaml:"next_on_ready_port"`
	// MaxQueueRestarts is how many times one replica may start its message
	// queue again from the start of the action to the end of the run, by the
	// line that the director logs for each restart. A new container that
	// replaces a replica is not a restart. Unset: not judged.
	MaxQueueRestarts *int `yaml:"max_queue_restarts"`
	// WatchSeconds is how long the driver goes on watching the replicas under
	// load once the action is over, before the final checks (default 0). A
	// fault that comes minutes after an action needs it. The case fails when
	// its generators or its timeout would end before the watch does. It is
	// refused when a generator has total_lines, which can end the load sooner.
	WatchSeconds int `yaml:"watch_seconds"`
	// StarveCPUs is how much of a CPU starve_leader leaves the leader, such as
	// "0.05". It must be less than the leader's own limit.
	StarveCPUs string `yaml:"starve_cpus"`
	// Silence is whose requests silence_leader makes the leader leave
	// unanswered: "others" or "all".
	Silence string `yaml:"silence"`
	// MaxLeadMoveSeconds fails silence_leader and starve_leader when no other
	// replica leads within this time of the start of the outage. 0 only
	// reports the time.
	MaxLeadMoveSeconds float64 `yaml:"max_lead_move_seconds"`
	// StepPauseSeconds is how long replace_and_grow waits after each step
	// before it takes the next one (default 0).
	StepPauseSeconds int `yaml:"step_pause_seconds"`
}

// StateWriteToleranceOrDefault returns StateWriteToleranceSeconds, or a tenth
// of the interval, at least 2 seconds.
func (s *SharedStateConfig) StateWriteToleranceOrDefault() time.Duration {
	if s.StateWriteToleranceSeconds > 0 {
		return time.Duration(s.StateWriteToleranceSeconds) * time.Second
	}
	return max(2*time.Second, time.Duration(s.StateWriteIntervalSeconds)*time.Second/10)
}

// StoreDelayOrDefault returns StoreDelayMs as a duration, or 200 ms.
func (s *SharedStateConfig) StoreDelayOrDefault() time.Duration {
	if s == nil || s.StoreDelayMs <= 0 {
		return 200 * time.Millisecond
	}
	return time.Duration(s.StoreDelayMs) * time.Millisecond
}

// GraceOrDefault returns GraceSeconds, or 30.
func (s *SharedStateConfig) GraceOrDefault() int {
	if s == nil || s.GraceSeconds <= 0 {
		return 30
	}
	return s.GraceSeconds
}

// CutHoldOrDefault returns CutHoldSeconds, or 10.
func (s *SharedStateConfig) CutHoldOrDefault() int {
	if s.CutHoldSeconds > 0 {
		return s.CutHoldSeconds
	}
	return 10
}

// MoveKillWithinOrDefault returns MoveKillWithinMs, or 2 seconds.
func (s *SharedStateConfig) MoveKillWithinOrDefault() time.Duration {
	if s.MoveKillWithinMs > 0 {
		return time.Duration(s.MoveKillWithinMs) * time.Millisecond
	}
	return 2 * time.Second
}

// MinOutageForStreamsSeconds is the shortest outage whose outage_streams the
// driver can judge: it counts them first 15 seconds into the outage, and a
// stream needs a few seconds after that to show it still arrives.
const MinOutageForStreamsSeconds = 20

// OutageOrDefault returns OutageSeconds, or 30.
func (s *SharedStateConfig) OutageOrDefault() int {
	if s == nil || s.OutageSeconds <= 0 {
		return 30
	}
	return s.OutageSeconds
}

// BadHealthOrDefault returns BadHealth, or "error".
func (s *SharedStateConfig) BadHealthOrDefault() string {
	if s == nil || s.BadHealth == "" {
		return "error"
	}
	return s.BadHealth
}

// IdleOrDefault and LoadOrDefault return the store_calls windows, or 60.
func (s *SharedStateConfig) IdleOrDefault() int {
	if s == nil || s.IdleSeconds <= 0 {
		return 60
	}
	return s.IdleSeconds
}

func (s *SharedStateConfig) LoadOrDefault() int {
	if s == nil || s.LoadSeconds <= 0 {
		return 60
	}
	return s.LoadSeconds
}

// ScaleMinShareOrDefault returns ScaleMinShare, or 0.5.
func (s *SharedStateConfig) ScaleMinShareOrDefault() float64 {
	if s == nil || s.ScaleMinShare <= 0 {
		return 0.5
	}
	return s.ScaleMinShare
}

// SharedStateStream ties one generator to the receiver its records reach, and
// says how many may be missing or repeated.
type SharedStateStream struct {
	// Name labels the stream in the driver's output (default: the receiver id).
	Name string `yaml:"name"`
	// Generator is the id of the generator that sends the records.
	Generator string `yaml:"generator"`
	// Receiver is the id of the receiver they reach.
	Receiver string `yaml:"receiver"`
	// MinBaseline is how many records the receiver must hold before the action
	// runs (default 1).
	MinBaseline int64 `yaml:"min_baseline"`
	// MinAfterAction is how many records the sender must get confirmed after
	// the action starts. It shows that the replicas take records again once
	// the action is over, for example that a replaced receiver answers posts
	// again. Only a generator in http_ack mode reports what it got confirmed,
	// so only its streams can set it. The count starts from the sender's last
	// progress line before the action, which can be up to a second old.
	// Default 0: not judged.
	MinAfterAction int64 `yaml:"min_after_action"`
	// MinAfterRejoin is how many records the sender must get confirmed
	// through each replica the action replaced, after that replica rejoined.
	// It shows that every new replica takes records again. min_after_action
	// cannot show that when the sender posts to several replicas, because a
	// sender whose post fails moves on to the next replica, and gets its
	// records confirmed there even if one replica never answers again. The
	// count starts from the sender's first progress line after the replica
	// rejoined, and ends with the sender's final count, so a replica
	// replaced near the end of the run has less time to reach it. Only a
	// generator in http_ack mode whose target names a replica can set it,
	// and only with an action that replaces replicas. It needs the
	// generator of PipeBench v0.4.17 or later, which reports on each
	// progress line what each target confirmed. Default 0: not judged.
	MinAfterRejoin int64 `yaml:"min_after_rejoin"`
	// MinEachAfterOutage is how many records the sender must get confirmed
	// through each replica it posts to after the store came back, in a
	// pause_store case. It shows that every replica takes records again.
	// min_after_action cannot show that, because a sender whose post fails
	// moves on to the next replica. The count starts from the sender's first
	// progress line after the store came back, and ends with its final
	// count. Only a generator in http_ack mode whose target names a replica
	// can set it. Default 0: not judged.
	MinEachAfterOutage int64 `yaml:"min_each_after_outage"`
	// MaxConfirmedDuringOutage is how many records the sender may get
	// confirmed while the store is away, in a pause_store case: from 15
	// seconds into the outage to its end. A director that confirms a record
	// only once the store holds it confirms none then. The first 15 seconds
	// are left out, as for outage_streams: a post sent before the outage can
	// still be confirmed in them. Only a generator in http_ack mode reports
	// what it got confirmed. Unset: not judged.
	MaxConfirmedDuringOutage *int64 `yaml:"max_confirmed_during_outage"`
	// MaxLoss is how many of the generator's records may never arrive
	// (default 0).
	MaxLoss int64 `yaml:"max_loss"`
	// MaxDuplicatePct is how many repeated records may arrive, as a percentage
	// of the distinct ones (default 0).
	MaxDuplicatePct float64 `yaml:"max_duplicate_pct"`
	// MaxDuplicates is how many repeated records may arrive, as a count. When
	// set, it replaces max_duplicate_pct: a bound such as "no more than one
	// write interval of records" is a number of records, not a share.
	MaxDuplicates *int64 `yaml:"max_duplicates"`
	// MaxCutLines is how many pieces of a line may arrive (default 0). Only a
	// case that pauses its receivers may set it. While a receiver reads nothing,
	// the sender's write deadline cuts its connection, and once the receiver goes
	// on it reads what it holds of the last line, with no newline. It forgives the
	// piece and nothing else: the piece never counts as the record, so a record
	// must still arrive whole, or it counts as lost. A line that has its newline
	// and no record's number is garbled, and always fails. Every run reports the
	// count as cut_lines, so a jump is visible.
	MaxCutLines int64 `yaml:"max_cut_lines"`
	// ExpectNothing says that no record of the stream may arrive: its devices
	// must not run at all, as on a director before 2.7.0 that keeps its
	// shared state in memory. A newer one runs them at risk (VM-8626). Loss is
	// not judged then.
	ExpectNothing bool `yaml:"expect_nothing"`
}

// StreamName returns the stream's label.
func (s SharedStateStream) StreamName() string {
	if s.Name != "" {
		return s.Name
	}
	return s.Receiver
}

// SettleOrDefault returns SettleSeconds, or 60.
func (s *SharedStateConfig) SettleOrDefault() int {
	if s == nil || s.SettleSeconds <= 0 {
		return 60
	}
	return s.SettleSeconds
}

// HoldOrDefault returns HoldSeconds, or 60.
func (s *SharedStateConfig) HoldOrDefault() int {
	if s == nil || s.HoldSeconds <= 0 {
		return 60
	}
	return s.HoldSeconds
}

// The modes a shared-state case can run in.
const (
	SharedStateModeStateBus = "state_bus"
	SharedStateModeEmbedded = "embedded"
	SharedStateModeMemory   = "memory"
	// SharedStateModeStoreCluster is a director whose own bus runs as a store
	// cluster: every replica runs the queue and keeps copies of its streams,
	// and the store keeps the members' records under cluster/members/ and a
	// copy of every stream, which the leader of each stream writes. The driver
	// expects what it does in embedded mode, and also that /health reports
	// store_cluster ok on every replica once the replicas settle.
	SharedStateModeStoreCluster = "store_cluster"
)

// MoveCandidates returns the devices move_across_cut_link may move, in order:
// move_devices, or else move_device alone.
func (s *SharedStateConfig) MoveCandidates() []int64 {
	if s == nil {
		return nil
	}
	if len(s.MoveDevices) > 0 {
		return s.MoveDevices
	}
	if s.MoveDevice != 0 {
		return []int64{s.MoveDevice}
	}
	return nil
}

// ModeOrDefault returns Mode, or "state_bus".
func (s *SharedStateConfig) ModeOrDefault() string {
	if s == nil || s.Mode == "" {
		return SharedStateModeStateBus
	}
	return s.Mode
}

// ExpectHealthOrDefault returns ExpectHealth, or what the mode implies: "ok"
// for a state bus, "not_configured" otherwise. ExpectedHealth is what the
// driver accepts.
func (s *SharedStateConfig) ExpectHealthOrDefault() string {
	switch {
	case s != nil && s.ExpectHealth != "":
		return s.ExpectHealth
	case s.ModeOrDefault() == SharedStateModeStateBus:
		return "ok"
	default:
		return "not_configured"
	}
}

// ExpectedHealth returns the statuses the director's /health may report for
// its shared_state component on every running replica: ExpectHealth when the
// case sets it, or else what the mode implies. A state bus is "ok", and a
// memory queue, which keeps no shared state, is "not_configured".
//
// An embedded queue and a store cluster keep their shared state in their own
// bus, on the store. A director released after 2.7.0 reports "ok" for them and
// names the store. An older one reports "not_configured". Both are right for
// their release, so both pass.
func (s *SharedStateConfig) ExpectedHealth() []string {
	switch {
	case s != nil && s.ExpectHealth != "":
		return []string{s.ExpectHealth}
	case s.ModeOrDefault() == SharedStateModeStateBus:
		return []string{"ok"}
	case s.ModeOrDefault() == SharedStateModeEmbedded, s.ModeOrDefault() == SharedStateModeStoreCluster:
		return []string{"ok", "not_configured"}
	default:
		return []string{"not_configured"}
	}
}

// SharesBus reports whether the replicas coordinate through a shared bus,
// with a leader and ownership leases: a state bus or an embedded queue.
func (s *SharedStateConfig) SharesBus() bool {
	return s.ModeOrDefault() != SharedStateModeMemory
}

// KeepsStreamCopies reports whether the replicas' own bus keeps copies of its
// streams on more than one replica: an embedded queue or a store cluster. With
// a state bus, the replicas share their state through the store, and each
// replica's own bus keeps its streams alone, so there are no copies to wait
// for. A memory queue keeps none.
func (s *SharedStateConfig) KeepsStreamCopies() bool {
	switch s.ModeOrDefault() {
	case SharedStateModeEmbedded, SharedStateModeStoreCluster:
		return true
	default:
		return false
	}
}

// The stores the replicas can keep their shared state in (Store).
const (
	SharedStateStoreAzureBlob = "azure_blob"
	SharedStateStoreS3        = "s3"
	SharedStateStoreRedis     = "redis"
	SharedStateStoreShare     = "share"
)

// StoreOrDefault returns Store, or "azure_blob".
func (s *SharedStateConfig) StoreOrDefault() string {
	if s == nil || s.Store == "" {
		return SharedStateStoreAzureBlob
	}
	return s.Store
}

// The servers a share can sit on (ShareServer).
const (
	SharedStateShareServerSMB = "smb"
	SharedStateShareServerNFS = "nfs"
)

// ShareServerService is the compose service of the server that serves the
// share (ShareServer).
const ShareServerService = "share-server"

// ShareInVolume reports whether the replicas keep their state in a share that
// is one Docker volume on the host's disk, with no server in front of it.
func (s *SharedStateConfig) ShareInVolume() bool {
	return s.StoreOrDefault() == SharedStateStoreShare && s.ShareServer == ""
}

// ShareServerImage returns the harness's image of the share's server, or ""
// when the share is a Docker volume. make build-containers builds both.
func (s *SharedStateConfig) ShareServerImage() string {
	switch s.ShareServer {
	case SharedStateShareServerSMB:
		return "vmetric/bench-share-smb:latest"
	case SharedStateShareServerNFS:
		return "vmetric/bench-share-nfs:latest"
	}
	return ""
}

// StoreService returns the compose service that serves the store, which
// pause_store pauses: azurite, minio, redis or the share's server. A share in
// a Docker volume has none.
func (s *SharedStateConfig) StoreService() string {
	switch s.StoreOrDefault() {
	case SharedStateStoreAzureBlob:
		return "azurite"
	case SharedStateStoreS3:
		return "minio"
	case SharedStateStoreRedis:
		return "redis"
	case SharedStateStoreShare:
		if s.ShareServer != "" {
			return ShareServerService
		}
	}
	return ""
}

// StoreName names the store for people: Azurite, MinIO, Redis or the share.
func (s *SharedStateConfig) StoreName() string {
	switch s.StoreOrDefault() {
	case SharedStateStoreAzureBlob:
		return "Azurite"
	case SharedStateStoreS3:
		return "MinIO"
	case SharedStateStoreRedis:
		return "Redis"
	}
	switch s.ShareServer {
	case SharedStateShareServerSMB:
		return "the SMB share"
	case SharedStateShareServerNFS:
		return "the NFS share"
	}
	return "the share"
}

// CountsStoreCalls reports whether the driver can count the replicas' store
// calls. It reads them from Azurite's access log, and no other store here
// logs every request.
func (s *SharedStateConfig) CountsStoreCalls() bool {
	return s.StoreOrDefault() == SharedStateStoreAzureBlob
}

// StoreContainerOrDefault returns StoreContainer, or "director-state".
func (s *SharedStateConfig) StoreContainerOrDefault() string {
	if s == nil || s.StoreContainer == "" {
		return "director-state"
	}
	return s.StoreContainer
}

// StartGroups returns the replica numbers in the groups they start in: the
// configured start order, then the replicas it leaves out, all at once.
func (s *SharedStateConfig) StartGroups() [][]int {
	listed := map[int]bool{}
	var groups [][]int
	for _, g := range s.StartOrder {
		if len(g) == 0 {
			continue
		}
		groups = append(groups, slices.Clone(g))
		for _, n := range g {
			listed[n] = true
		}
	}
	var rest []int
	for n := 1; n <= s.Replicas; n++ {
		if !listed[n] {
			rest = append(rest, n)
		}
	}
	if len(rest) > 0 {
		groups = append(groups, rest)
	}
	return groups
}

// TargetReplicas returns the replicas that a generator's target names: the
// number of each subject-<n> host in it. The target can be host:port
// (subject-2:9000), a URL (http://subject-2:9000/) or a comma-separated list
// of either, as the http_ack generator takes. Hosts that are not a replica,
// such as azurite, are left out.
func TargetReplicas(target string) []int {
	var out []int
	for _, part := range strings.Split(target, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		host := part
		// A host:port parses as a URL whose scheme is the host, with no
		// authority, so only a URL with one is read as a URL.
		if u, err := url.Parse(part); err == nil && u.Host != "" {
			host = u.Hostname()
		} else if h, _, err := net.SplitHostPort(part); err == nil {
			host = h
		}
		num, isReplica := strings.CutPrefix(host, "subject-")
		n, err := strconv.Atoi(num)
		if !isReplica || err != nil || n < 1 || slices.Contains(out, n) {
			continue
		}
		out = append(out, n)
	}
	return out
}

// IsDirectorSharedStateType reports whether the case drives replicas of one
// director that share their state through a store
// (runDirectorSharedStateCorrectness).
func (tc *TestCase) IsDirectorSharedStateType() bool {
	return tc.Type == "director_shared_state_correctness"
}

// ReplicaNodes returns how many director containers the compose file renders
// one config each for: the nodes of a director cluster, or the replicas of a
// director that shares its state through a store (started and standby). 0
// means one singular subject.
func (tc *TestCase) ReplicaNodes() int {
	switch {
	case tc.Cluster != nil && tc.Cluster.Nodes > 0:
		return tc.Cluster.Nodes
	case tc.SharedState != nil && tc.SharedState.Replicas > 0:
		return tc.SharedState.Replicas + max(tc.SharedState.Standby, 0)
	default:
		return 0
	}
}

// StandbyReplica reports whether replica n (1-based) is rendered but not
// started with the others.
func (tc *TestCase) StandbyReplica(n int) bool {
	return tc.SharedState != nil && n > tc.SharedState.Replicas
}

// validateSharedState checks the `shared_state:` block and the
// director_shared_state_correctness type's requirements.
func (tc *TestCase) validateSharedState() error {
	if !tc.IsDirectorSharedStateType() {
		if tc.SharedState != nil {
			return fmt.Errorf("case %q: `shared_state:` is only valid for type director_shared_state_correctness", tc.Name)
		}
		return nil
	}
	s := tc.SharedState
	if s == nil {
		return fmt.Errorf("case %q: type director_shared_state_correctness requires a `shared_state:` block", tc.Name)
	}
	if tc.Azure == nil {
		return fmt.Errorf("case %q: type director_shared_state_correctness requires an `azure:` block: Azurite serves the blob pollers' data, and the shared state unless shared_state.store names another store", tc.Name)
	}
	if s.Replicas < 2 {
		return fmt.Errorf("case %q: shared_state.replicas must be at least 2, got %d", tc.Name, s.Replicas)
	}
	if s.Standby < 0 {
		return fmt.Errorf("case %q: shared_state.standby must not be negative, got %d", tc.Name, s.Standby)
	}
	if !slices.Contains(sharedStateActions, s.Action) {
		return fmt.Errorf("case %q: unknown shared_state.action %q", tc.Name, s.Action)
	}
	switch s.ModeOrDefault() {
	case SharedStateModeStateBus, SharedStateModeEmbedded, SharedStateModeStoreCluster, SharedStateModeMemory:
	default:
		return fmt.Errorf("case %q: shared_state.mode must be state_bus, embedded, store_cluster or memory, got %q", tc.Name, s.Mode)
	}
	switch s.StoreOrDefault() {
	case SharedStateStoreAzureBlob:
	case SharedStateStoreS3:
		if !tc.UsesMinio() {
			return fmt.Errorf("case %q: shared_state.store s3 needs a `minio:` block: MinIO serves the bucket", tc.Name)
		}
	case SharedStateStoreRedis:
		if !slices.ContainsFunc(tc.Endpoints, func(e Endpoint) bool { return e.Name == "redis" }) {
			return fmt.Errorf("case %q: shared_state.store redis needs an endpoint named redis, which serves the store", tc.Name)
		}
	case SharedStateStoreShare:
		if !path.IsAbs(s.SharePath) || path.Clean(s.SharePath) == "/" {
			return fmt.Errorf("case %q: shared_state.store share needs shared_state.share_path: the absolute path, below /, at which every replica mounts the share", tc.Name)
		}
	default:
		return fmt.Errorf("case %q: shared_state.store must be azure_blob, s3, redis or share, got %q", tc.Name, s.Store)
	}
	if s.SharePath != "" && s.StoreOrDefault() != SharedStateStoreShare {
		return fmt.Errorf("case %q: shared_state.share_path is only used by shared_state.store share", tc.Name)
	}
	switch s.ShareServer {
	case "", SharedStateShareServerSMB, SharedStateShareServerNFS:
	default:
		return fmt.Errorf("case %q: shared_state.share_server must be smb or nfs, or be left out for a Docker volume, got %q", tc.Name, s.ShareServer)
	}
	if s.ShareServer != "" && s.StoreOrDefault() != SharedStateStoreShare {
		return fmt.Errorf("case %q: shared_state.share_server is only used by shared_state.store share", tc.Name)
	}
	if !s.CountsStoreCalls() && s.Action == SharedStateActionStoreCalls {
		return fmt.Errorf("case %q: shared_state.action %s counts store calls in Azurite's access log, so it needs shared_state.store azure_blob", tc.Name, s.Action)
	}
	if s.StoreOrDefault() == SharedStateStoreShare && s.Action == SharedStateActionIsolateReplica {
		return fmt.Errorf("case %q: shared_state.action isolate_replica cuts a replica off the network, and a share is a local mount, so the replica would keep its store", tc.Name)
	}
	seen := map[int]bool{}
	for _, g := range s.StartOrder {
		for _, n := range g {
			if n < 1 || n > s.Replicas {
				return fmt.Errorf("case %q: shared_state.start_order names replica %d, outside 1..%d", tc.Name, n, s.Replicas)
			}
			if seen[n] {
				return fmt.Errorf("case %q: shared_state.start_order names replica %d twice", tc.Name, n)
			}
			seen[n] = true
		}
	}
	switch s.ExpectHealthOrDefault() {
	case "ok", "not_configured", "error":
	default:
		return fmt.Errorf("case %q: shared_state.expect_health must be ok, not_configured or error, got %q", tc.Name, s.ExpectHealth)
	}
	if (s.Action == SharedStateActionKillOwner || s.Action == SharedStateActionMoveThenKill || s.Action == SharedStateActionStopOwner) && len(s.PlacedDevices) == 0 {
		return fmt.Errorf("case %q: shared_state.action %s needs shared_state.placed_devices", tc.Name, s.Action)
	}
	if s.MaxFailoverSeconds < 0 {
		return fmt.Errorf("case %q: shared_state.max_failover_seconds must not be negative", tc.Name)
	}
	gens := map[string]GeneratorConfig{}
	for _, g := range tc.Generators {
		gens[g.ID] = g
	}
	recvs := map[string]bool{}
	for _, r := range tc.Receivers {
		recvs[r.ID] = true
	}
	names := map[string]bool{}
	for i, st := range s.Streams {
		g, ok := gens[st.Generator]
		if !ok {
			return fmt.Errorf("case %q: shared_state.streams[%d] names generator %q, which `generators:` does not define", tc.Name, i, st.Generator)
		}
		// The driver counts loss and duplicates from numbered lines. A sample
		// file is replayed without numbers, so its repeated lines would count
		// as duplicates.
		if g.SampleFile != "" {
			return fmt.Errorf("case %q: shared_state stream %q uses generator %q, which replays sample_file %q; a shared-state stream needs the numbered lines the generator makes itself", tc.Name, st.StreamName(), g.ID, g.SampleFile)
		}
		if !recvs[st.Receiver] {
			return fmt.Errorf("case %q: shared_state.streams[%d] names receiver %q, which `receivers:` does not define", tc.Name, i, st.Receiver)
		}
		if names[st.StreamName()] {
			return fmt.Errorf("case %q: shared_state.streams has two streams named %q", tc.Name, st.StreamName())
		}
		names[st.StreamName()] = true
		if st.MaxLoss < 0 || st.MaxCutLines < 0 || st.MaxDuplicatePct < 0 || st.MinBaseline < 0 || st.MinAfterAction < 0 || st.MinAfterRejoin < 0 || st.MinEachAfterOutage < 0 ||
			(st.MaxDuplicates != nil && *st.MaxDuplicates < 0) || (st.MaxConfirmedDuringOutage != nil && *st.MaxConfirmedDuringOutage < 0) {
			return fmt.Errorf("case %q: shared_state.streams[%d]: max_loss, max_cut_lines, max_duplicates, max_duplicate_pct, min_baseline, min_after_action, min_after_rejoin, min_each_after_outage and max_confirmed_during_outage must not be negative", tc.Name, i)
		}
		if st.MaxCutLines > 0 && s.Action != SharedStateActionPauseReceivers && s.Action != SharedStateActionScaleBacklog && s.BacklogSeconds == 0 {
			return fmt.Errorf("case %q: shared_state.streams[%d]: max_cut_lines is only for a case that pauses its receivers: the pause_receivers or scale_backlog action, or backlog_seconds", tc.Name, i)
		}
		if st.MinEachAfterOutage > 0 || st.MaxConfirmedDuringOutage != nil {
			field := "min_each_after_outage"
			if st.MinEachAfterOutage <= 0 {
				field = "max_confirmed_during_outage"
			}
			if g.Mode != "http_ack" {
				return fmt.Errorf("case %q: shared_state stream %q sets %s, but its generator %q runs in mode %q: only a generator in http_ack mode reports what it got confirmed", tc.Name, st.StreamName(), field, g.ID, g.Mode)
			}
			if s.Action != SharedStateActionPauseStore {
				return fmt.Errorf("case %q: shared_state stream %q sets %s, which only the pause_store action judges", tc.Name, st.StreamName(), field)
			}
		}
		if st.MinEachAfterOutage > 0 && !slices.ContainsFunc(TargetReplicas(g.Target), func(n int) bool { return n >= 1 && n <= s.Replicas }) {
			return fmt.Errorf("case %q: shared_state stream %q sets min_each_after_outage, but its generator %q posts to no replica: give it a target such as http://subject-2:9000/", tc.Name, st.StreamName(), g.ID)
		}
		if st.MaxConfirmedDuringOutage != nil && s.OutageOrDefault() < MinOutageForStreamsSeconds {
			return fmt.Errorf("case %q: shared_state stream %q sets max_confirmed_during_outage, which needs outage_seconds of %d or more: the confirmations are counted from 15 seconds into the outage", tc.Name, st.StreamName(), MinOutageForStreamsSeconds)
		}
		if st.MinAfterRejoin > 0 {
			if g.Mode != "http_ack" {
				return fmt.Errorf("case %q: shared_state stream %q sets min_after_rejoin, but its generator %q runs in mode %q: only a generator in http_ack mode reports what each replica confirmed", tc.Name, st.StreamName(), g.ID, g.Mode)
			}
			if !slices.Contains(replacingActions, s.Action) {
				return fmt.Errorf("case %q: shared_state stream %q sets min_after_rejoin, which counts from the time a replaced replica rejoined, but shared_state.action %q replaces no replica", tc.Name, st.StreamName(), s.Action)
			}
			if !slices.ContainsFunc(TargetReplicas(g.Target), func(n int) bool { return n >= 1 && n <= s.Replicas }) {
				return fmt.Errorf("case %q: shared_state stream %q sets min_after_rejoin, but its generator %q posts to no replica: give it a target such as http://subject-2:9000/", tc.Name, st.StreamName(), g.ID)
			}
		}
		if st.MinAfterAction > 0 {
			if g.Mode != "http_ack" {
				return fmt.Errorf("case %q: shared_state stream %q sets min_after_action, but its generator %q runs in mode %q: only a generator in http_ack mode reports what it got confirmed", tc.Name, st.StreamName(), g.ID, g.Mode)
			}
			if s.Action == SharedStateActionNone {
				return fmt.Errorf("case %q: shared_state stream %q sets min_after_action, which counts from the action, but shared_state.action is not set", tc.Name, st.StreamName())
			}
		}
		if st.MaxDuplicates != nil && st.MaxDuplicatePct > 0 {
			return fmt.Errorf("case %q: shared_state.streams[%d] sets both max_duplicates and max_duplicate_pct; set one", tc.Name, i)
		}
	}
	for i, v := range s.SecretValues {
		if len(v) < 8 {
			return fmt.Errorf("case %q: shared_state.secret_values[%d] is shorter than 8 characters, which would match by chance", tc.Name, i)
		}
	}
	for i, v := range s.ExpectLogOnce {
		if len(v) < 8 {
			return fmt.Errorf("case %q: shared_state.expect_log_once[%d] is shorter than 8 characters, which would match by chance", tc.Name, i)
		}
	}
	for _, name := range s.OutageStreams {
		if !names[name] {
			return fmt.Errorf("case %q: shared_state.outage_streams names %q, which shared_state.streams does not define", tc.Name, name)
		}
	}
	if len(s.OutageStreams) > 0 {
		switch s.Action {
		case SharedStateActionPauseStore, SharedStateActionIsolateReplica, SharedStateActionSlowStore, SharedStateActionSplitLeader,
			SharedStateActionCutFollower, SharedStateActionStarveLeader, SharedStateActionSilenceLeader:
			// The driver counts the outage streams first 15 seconds into the
			// outage, and judges their growth from there to its end.
			if s.OutageOrDefault() < MinOutageForStreamsSeconds {
				return fmt.Errorf("case %q: shared_state.outage_streams needs outage_seconds of %d or more: the streams are counted from 15 seconds into the outage, so a shorter outage leaves too little to judge", tc.Name, MinOutageForStreamsSeconds)
			}
		default:
			return fmt.Errorf("case %q: shared_state.outage_streams is only judged by the pause_store and isolate_replica actions", tc.Name)
		}
	}
	switch s.Action {
	case SharedStateActionWrongCredentials:
		if s.BadReplica < 1 || s.BadReplica > s.Replicas {
			return fmt.Errorf("case %q: shared_state.action wrong_credentials needs shared_state.bad_replica in 1..%d", tc.Name, s.Replicas)
		}
	case SharedStateActionScaleOutIn:
		if s.Standby < 1 {
			return fmt.Errorf("case %q: shared_state.action scale_out_in needs a standby replica (shared_state.standby)", tc.Name)
		}
	case SharedStateActionReplaceAndGrow:
		if s.Standby < 1 {
			return fmt.Errorf("case %q: shared_state.action replace_and_grow starts the standby replicas after the replacement: it needs at least one (shared_state.standby)", tc.Name)
		}
	case SharedStateActionCutFollower:
		if s.Replicas < 3 {
			return fmt.Errorf("case %q: shared_state.action cut_follower needs three replicas: the leader, the replica that is cut off from it, and one that still reaches both", tc.Name)
		}
	case SharedStateActionStarveLeader:
		if cpu, err := strconv.ParseFloat(s.StarveCPUs, 64); err != nil || cpu < 0.01 {
			return fmt.Errorf("case %q: shared_state.action starve_leader needs shared_state.starve_cpus, a number of CPUs of at least 0.01, such as \"0.05\", got %q", tc.Name, s.StarveCPUs)
		}
	case SharedStateActionSilenceLeader:
		if s.Silence != SharedStateSilenceOthers && s.Silence != SharedStateSilenceAll {
			return fmt.Errorf("case %q: shared_state.action silence_leader needs shared_state.silence, others or all, got %q", tc.Name, s.Silence)
		}
	case SharedStateActionRevisionUpdate:
		if s.Standby < 1 {
			return fmt.Errorf("case %q: shared_state.action revision_update starts the standby replicas as the new revision: it needs at least one (shared_state.standby)", tc.Name)
		}
	case SharedStateActionScaleBacklog:
		if !names[s.ScaleStream] {
			return fmt.Errorf("case %q: shared_state.action scale_backlog needs shared_state.scale_stream to name a stream", tc.Name)
		}
	case SharedStateActionKillReceiver:
		var sentTo []int
		for _, g := range tc.AllGenerators() {
			sentTo = append(sentTo, TargetReplicas(g.Target)...)
		}
		if !slices.ContainsFunc(sentTo, func(n int) bool { return n >= 1 && n <= s.Replicas }) {
			return fmt.Errorf("case %q: shared_state.action kill_receiver kills a replica that a generator sends to, and no generator sends to a replica: give one a target such as subject-2:9000 or http://subject-2:9000/", tc.Name)
		}
	}
	if s.Action == SharedStateActionMoveAcrossCutLink {
		if s.Replicas < 3 {
			return fmt.Errorf("case %q: shared_state.action move_across_cut_link needs three replicas: the leader, the device's owner and the replica the device moves to", tc.Name)
		}
		if s.MoveDevice != 0 && len(s.MoveDevices) > 0 {
			return fmt.Errorf("case %q: shared_state.move_device and move_devices name the device to move twice; set one of them", tc.Name)
		}
		candidates := s.MoveCandidates()
		if len(candidates) == 0 {
			return fmt.Errorf("case %q: shared_state.action move_across_cut_link needs shared_state.move_device, one of placed_devices", tc.Name)
		}
		for i, d := range candidates {
			if d == 0 || !slices.Contains(s.PlacedDevices, d) {
				return fmt.Errorf("case %q: shared_state.action move_across_cut_link moves device %d, which is not one of placed_devices", tc.Name, d)
			}
			if slices.Contains(candidates[:i], d) {
				return fmt.Errorf("case %q: shared_state.move_devices names device %d twice", tc.Name, d)
			}
		}
		if !s.SharesBus() {
			return fmt.Errorf("case %q: shared_state.action move_across_cut_link moves a placed device, and with the shared state in memory no device is placed", tc.Name)
		}
	}
	if (s.MoveDevice != 0 || len(s.MoveDevices) > 0) && s.Action != SharedStateActionMoveAcrossCutLink {
		return fmt.Errorf("case %q: shared_state.move_device and move_devices are only used by the move_across_cut_link action", tc.Name)
	}
	if s.MinCopies < 0 || s.ScaledOutCopies < 0 {
		return fmt.Errorf("case %q: shared_state.min_copies and scaled_out_copies must not be negative", tc.Name)
	}
	rolling := s.Action == SharedStateActionRollingKill || s.Action == SharedStateActionRollingRestart
	if s.MinCopies != 0 && s.Action != SharedStateActionScaleOutIn && !rolling {
		return fmt.Errorf("case %q: shared_state.min_copies is only used by the scale_out_in, rolling_kill and rolling_restart actions", tc.Name)
	}
	if s.ScaledOutCopies != 0 && s.Action != SharedStateActionScaleOutIn {
		return fmt.Errorf("case %q: shared_state.scaled_out_copies is only used by the scale_out_in action", tc.Name)
	}
	if (s.MinCopies != 0 || s.ScaledOutCopies != 0) && s.Action == SharedStateActionScaleOutIn && s.ModeOrDefault() != SharedStateModeStoreCluster {
		return fmt.Errorf("case %q: shared_state.min_copies and scaled_out_copies read the copies a store cluster keeps on its replicas, so they need mode store_cluster", tc.Name)
	}
	if s.StoreDelayMs < 0 {
		return fmt.Errorf("case %q: shared_state.store_delay_ms must not be negative", tc.Name)
	}
	if s.StoreDelayMs != 0 && s.Action != SharedStateActionSlowStore {
		return fmt.Errorf("case %q: shared_state.store_delay_ms is only used by the slow_store action", tc.Name)
	}
	if s.Action == SharedStateActionSlowStore && s.StoreOrDefault() != SharedStateStoreAzureBlob {
		return fmt.Errorf("case %q: shared_state.action slow_store slows Azurite down, and the store is %q", tc.Name, s.StoreOrDefault())
	}
	if s.GraceSeconds < 0 {
		return fmt.Errorf("case %q: shared_state.grace_seconds must not be negative", tc.Name)
	}
	if s.GraceSeconds != 0 && s.Action != SharedStateActionRevisionUpdate {
		return fmt.Errorf("case %q: shared_state.grace_seconds is only used by the revision_update action", tc.Name)
	}
	if s.BacklogSeconds != 0 && s.Action != SharedStateActionRevisionUpdate {
		return fmt.Errorf("case %q: shared_state.backlog_seconds is only used by the revision_update action", tc.Name)
	}
	if s.StoreClusterWithinSeconds != 0 {
		if s.Action != SharedStateActionRevisionUpdate {
			return fmt.Errorf("case %q: shared_state.store_cluster_within_seconds is only used by the revision_update action", tc.Name)
		}
		if s.ModeOrDefault() != SharedStateModeEmbedded {
			return fmt.Errorf("case %q: shared_state.store_cluster_within_seconds needs mode embedded, which is what the old replicas run", tc.Name)
		}
	}
	if s.CutHoldSeconds < 0 {
		return fmt.Errorf("case %q: shared_state.cut_hold_seconds must not be negative", tc.Name)
	}
	if s.BadReplica != 0 && s.Action != SharedStateActionWrongCredentials {
		return fmt.Errorf("case %q: shared_state.bad_replica is only used by the wrong_credentials action", tc.Name)
	}
	if s.OutageHoldOthersSeconds != 0 {
		if s.Action != SharedStateActionPauseStore {
			return fmt.Errorf("case %q: shared_state.outage_hold_others_seconds is only used by the pause_store action", tc.Name)
		}
		if s.OutageHoldOthersSeconds < 0 || s.OutageHoldOthersSeconds > 12 {
			return fmt.Errorf("case %q: shared_state.outage_hold_others_seconds must be 1 to 12: a replica that renews nothing for 15 seconds counts as gone", tc.Name)
		}
	}
	switch s.BadHealthOrDefault() {
	case "ok", "not_configured", "error", "starting":
	default:
		return fmt.Errorf("case %q: shared_state.bad_health must be ok, not_configured, error or starting, got %q", tc.Name, s.BadHealth)
	}
	if s.StoreCPULimit != "" {
		if cpu, err := strconv.ParseFloat(s.StoreCPULimit, 64); err != nil || cpu <= 0 {
			return fmt.Errorf("case %q: shared_state.store_cpu_limit must be a number of CPUs above 0, such as \"2\", got %q", tc.Name, s.StoreCPULimit)
		}
	}
	if s.StarveCPUs != "" && s.Action != SharedStateActionStarveLeader {
		return fmt.Errorf("case %q: shared_state.starve_cpus is only used by the starve_leader action", tc.Name)
	}
	if s.Silence != "" && s.Action != SharedStateActionSilenceLeader {
		return fmt.Errorf("case %q: shared_state.silence is only used by the silence_leader action", tc.Name)
	}
	if s.MaxLeadMoveSeconds < 0 || s.StepPauseSeconds < 0 || s.WatchSeconds < 0 || (s.MaxQueueRestarts != nil && *s.MaxQueueRestarts < 0) {
		return fmt.Errorf("case %q: shared_state.max_lead_move_seconds, step_pause_seconds, watch_seconds and max_queue_restarts must not be negative", tc.Name)
	}
	if s.WatchSeconds > 0 && slices.ContainsFunc(tc.AllGenerators(), func(g GeneratorConfig) bool { return g.TotalLines > 0 }) {
		return fmt.Errorf("case %q: shared_state.watch_seconds needs load until the case's duration is over, and a generator with total_lines stops after that many lines: remove total_lines", tc.Name)
	}
	if s.MaxLeadMoveSeconds != 0 && s.Action != SharedStateActionSilenceLeader && s.Action != SharedStateActionStarveLeader {
		return fmt.Errorf("case %q: shared_state.max_lead_move_seconds is only used by the silence_leader and starve_leader actions", tc.Name)
	}
	if s.StepPauseSeconds != 0 && s.Action != SharedStateActionReplaceAndGrow {
		return fmt.Errorf("case %q: shared_state.step_pause_seconds is only used by the replace_and_grow action", tc.Name)
	}
	if s.NextOnReadyPort != 0 {
		if s.NextOnReadyPort < 1 || s.NextOnReadyPort > 65535 {
			return fmt.Errorf("case %q: shared_state.next_on_ready_port must be a port from 1 to 65535, got %d", tc.Name, s.NextOnReadyPort)
		}
		if s.Action != SharedStateActionRollingKill && s.Action != SharedStateActionRollingRestart {
			return fmt.Errorf("case %q: shared_state.next_on_ready_port is only for rolling_kill and rolling_restart, and the action is %q", tc.Name, s.Action)
		}
	}
	if s.StoreMemLimit != "" && !memLimitPattern.MatchString(s.StoreMemLimit) {
		return fmt.Errorf("case %q: shared_state.store_mem_limit must be a size such as \"2g\" or \"512m\", got %q", tc.Name, s.StoreMemLimit)
	}
	if s.HelperMemLimit != "" && !memLimitPattern.MatchString(s.HelperMemLimit) {
		return fmt.Errorf("case %q: shared_state.helper_mem_limit must be a size such as \"2g\" or \"512m\", got %q", tc.Name, s.HelperMemLimit)
	}
	if s.StateWriteIntervalSeconds != 0 && s.Action != SharedStateActionStoreCalls {
		return fmt.Errorf("case %q: shared_state.state_write_interval_seconds is only judged by the store_calls action", tc.Name)
	}
	if s.OutageSeconds < 0 || s.IdleSeconds < 0 || s.LoadSeconds < 0 || s.MaxStoreWritesPerSec < 0 || s.MaxStoreReadsPerSec < 0 || s.ScaleMinShare < 0 ||
		s.StateWriteIntervalSeconds < 0 || s.StateWriteToleranceSeconds < 0 || s.MoveKillWithinMs < 0 || s.ActionDelaySeconds < 0 {
		return fmt.Errorf("case %q: shared_state's seconds, call rates and shares must not be negative", tc.Name)
	}
	return nil
}

// memLimitPattern is the form of a memory limit that Docker Compose takes: a
// whole number, with b, k, m or g after it.
var memLimitPattern = regexp.MustCompile(`^[1-9][0-9]*[bkmg]?$`)

// azureAccountName is what Azurite and Azure accept as a storage account name.
var azureAccountName = regexp.MustCompile(`^[a-z0-9]{3,24}$`)

// AzureAccount is a storage account Azurite serves beside its development
// account, with a key of its own: a test constant, not a secret, that the
// subject must still treat as one.
type AzureAccount struct {
	Name string `yaml:"name"`
	// Key is the account key, in base64 as Azure writes it.
	Key string `yaml:"key"`
}

// AzuriteAccountsEnv returns the AZURITE_ACCOUNTS value that makes Azurite
// serve the extra accounts, or "" when the case declares none. Azurite drops
// its development account once the variable is set, so the value names that
// account too.
func (a *AzureConfig) AzuriteAccountsEnv() string {
	if a == nil || len(a.Accounts) == 0 {
		return ""
	}
	value := AzuriteAccount + ":" + AzuriteKey
	for _, acc := range a.Accounts {
		value += ";" + acc.Name + ":" + acc.Key
	}
	return value
}

func (tc *TestCase) validateAzureAccounts() error {
	seen := map[string]bool{AzuriteAccount: true}
	for i, acc := range tc.Azure.Accounts {
		if !azureAccountName.MatchString(acc.Name) {
			return fmt.Errorf("case %q: azure.accounts[%d].name %q must be 3 to 24 lowercase letters and digits", tc.Name, i, acc.Name)
		}
		if seen[acc.Name] {
			return fmt.Errorf("case %q: azure.accounts names %q twice (or the development account)", tc.Name, acc.Name)
		}
		seen[acc.Name] = true
		if _, err := base64.StdEncoding.DecodeString(acc.Key); err != nil || acc.Key == "" {
			return fmt.Errorf("case %q: azure.accounts[%d].key must be base64, as Azure writes account keys", tc.Name, i)
		}
	}
	return nil
}
