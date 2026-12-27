package config

import (
	"strings"
	"testing"
)

// upgradeScenarioCase is one director that starts on an earlier release,
// stops, and starts again on the image under test, on the same data.
func upgradeScenarioCase() *TestCase {
	return &TestCase{
		Name:      "upgrade",
		Type:      ClusterScenarioType,
		Generator: GeneratorConfig{Mode: "http_ack", Target: "http://subject-1:9000/", Connections: 4, Rate: 250},
		Receiver:  ReceiverConfig{Mode: "http", Listen: ":9001"},
		Cluster: &ClusterConfig{Nodes: 1, Scenario: &ScenarioConfig{
			StartImage: "vmetric/director:2.6.0",
			NodeVolume: "/opt/vmetric/storage",
			Steps: []ScenarioStep{
				{Do: "wait_ready"},
				{Do: "start_load"},
				{Do: "sleep", For: "30s"},
				{Do: "stop", Node: "1"},
				{Do: "start", Node: "1", Image: "subject"},
				{Do: "wait_healthy"},
				{Do: "stop", Node: "1"},
				{Do: "start", Node: "1", Image: "vmetric/director:2.6.0"},
			},
		}},
	}
}

func TestValidateScenarioImagesAcceptsAnUpgrade(t *testing.T) {
	if err := upgradeScenarioCase().Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	// A rolling restart can move every node to another image.
	rolling := upgradeScenarioCase()
	rolling.Cluster.Nodes = 3
	rolling.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "rolling_restart", Image: "subject"}}
	if err := rolling.Validate(); err != nil {
		t.Fatalf("Validate a rolling move: %v", err)
	}
	// A container platform moves a replica to a new image on an empty disk. A
	// case without a volume says so on the step.
	emptied := upgradeScenarioCase()
	emptied.Cluster.Nodes = 3
	emptied.Cluster.Scenario.NodeVolume = ""
	emptied.Cluster.Scenario.Steps = []ScenarioStep{
		{Do: "wait_ready"},
		{Do: "stop", Node: "1"},
		{Do: "start", Node: "1", Image: "subject", EmptyDisk: true},
		{Do: "rolling_restart", Image: "subject", EmptyDisk: true},
	}
	if err := emptied.Validate(); err != nil {
		t.Fatalf("Validate a move to an empty disk: %v", err)
	}
	// Nodes that update themselves move to the build under test without a step
	// that names it, and a wait_version step waits for that.
	selfUpdate := upgradeScenarioCase()
	selfUpdate.Cluster.Scenario.NodeVolume = ""
	selfUpdate.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "wait_version", Version: "2.7.0"}}
	if err := selfUpdate.Validate(); err != nil {
		t.Fatalf("Validate nodes that update themselves: %v", err)
	}
	// Without start_image the nodes start on the image under test, and a
	// step may still move them to another one.
	down := upgradeScenarioCase()
	down.Cluster.Scenario.StartImage = ""
	down.Cluster.Scenario.Steps[4].Image = "vmetric/director:2.6.0"
	if err := down.Validate(); err != nil {
		t.Fatalf("Validate a move away from the image under test: %v", err)
	}
	for _, ref := range []string{
		"vmetric/director:2.6.0",
		"vmetric/director-enterprise:vm8615-270-7c5cbcde12",
		"localhost:5000/team/director:1.2",
		"director@sha256:" + strings.Repeat("a", 64),
	} {
		if err := checkImageRef(ref); err != nil {
			t.Errorf("checkImageRef(%q) = %v, want nil", ref, err)
		}
	}
}

func TestValidateScenarioImagesRejects(t *testing.T) {
	cases := map[string]struct {
		edit func(tc *TestCase)
		want string
	}{
		"a start image without a tag": {func(tc *TestCase) { tc.Cluster.Scenario.StartImage = "vmetric/director" }, "names no tag"},
		"a start image with a space": {func(tc *TestCase) {
			tc.Cluster.Scenario.StartImage = "vmetric/director:2.6.0 --privileged"
		}, "is not an image reference"},
		"a start image with a variable": {func(tc *TestCase) {
			tc.Cluster.Scenario.StartImage = "vmetric/director:${TAG}"
		}, "is not an image reference"},
		"a start image no step leaves for the image under test": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[4].Image = "vmetric/director:2.6.1"
		}, "no step moves a node to the image under test"},
		"a step image without a tag": {func(tc *TestCase) { tc.Cluster.Scenario.Steps[7].Image = "vmetric/director" }, "names no tag"},
		"an image without a volume":  {func(tc *TestCase) { tc.Cluster.Scenario.NodeVolume = "" }, "set cluster.scenario.node_volume"},
		"an image on a stop":         {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].Image = "subject" }, "image only applies to rolling_restart, start"},
		"an image with empty_disk": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[4].EmptyDisk = true
		}, "a case uses one of them"},
		"a rolling move onto an empty disk beside a volume": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "rolling_restart", Image: "subject", EmptyDisk: true})
		}, "a case uses one of them"},
		"a rolling restart with empty_disk and no image": {func(tc *TestCase) {
			tc.Cluster.Scenario.NodeVolume = ""
			tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "rolling_restart", EmptyDisk: true}}
		}, "empty_disk needs image"},
		"empty_disk beside a volume": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "stop", Node: "1"}, ScenarioStep{Do: "start", Node: "1", EmptyDisk: true})
		}, "a case uses one of them"},
		"a relative volume path":     {func(tc *TestCase) { tc.Cluster.Scenario.NodeVolume = "storage" }, "absolute path"},
		"a volume path climbing out": {func(tc *TestCase) { tc.Cluster.Scenario.NodeVolume = "/opt/../etc" }, "'..'"},
		"a volume where the small disk is": {func(tc *TestCase) {
			tc.Cluster.Scenario.NodeDisk = &ScenarioNodeDisk{Path: "/opt/vmetric/storage/", Size: "1g"}
		}, "not both"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			tc := upgradeScenarioCase()
			c.edit(tc)
			err := tc.Validate()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

// TestValidateSlowDisk checks the slow_disk and restore_disk steps: they
// limit the disk that holds a node's volume, so they need node_volume, and a
// slow_disk step says how fast the disk may be.
func TestValidateSlowDisk(t *testing.T) {
	withSteps := func(steps ...ScenarioStep) *TestCase {
		tc := upgradeScenarioCase()
		tc.Cluster.Scenario.StartImage = ""
		tc.Cluster.Scenario.Steps = append([]ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}}, steps...)
		return tc
	}
	good := withSteps(
		ScenarioStep{Do: "slow_disk", Node: "1", DiskBPS: "1m", DiskIOPS: 50, As: "slow"},
		ScenarioStep{Do: "sleep", For: "30s"},
		ScenarioStep{Do: "restore_disk", Node: "@slow"},
	)
	if err := good.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if err := withSteps(ScenarioStep{Do: "slow_disk", Node: "1", DiskIOPS: 20}).Validate(); err != nil {
		t.Fatalf("Validate with disk_iops alone: %v", err)
	}
	bad := map[string]struct {
		tc   *TestCase
		want string
	}{
		"no limit":         {withSteps(ScenarioStep{Do: "slow_disk", Node: "1"}), "needs disk_bps, disk_iops or both"},
		"a bad size":       {withSteps(ScenarioStep{Do: "slow_disk", Node: "1", DiskBPS: "fast"}), "disk_bps"},
		"a negative count": {withSteps(ScenarioStep{Do: "slow_disk", Node: "1", DiskIOPS: -5}), "disk_iops must be above 0"},
		"no node":          {withSteps(ScenarioStep{Do: "slow_disk", DiskBPS: "1m"}), "needs node"},
		"a limit on restore": {withSteps(ScenarioStep{Do: "restore_disk", Node: "1", DiskBPS: "1m"}),
			"disk_bps only applies to slow_disk"},
		"no volume": {func() *TestCase {
			tc := withSteps(ScenarioStep{Do: "slow_disk", Node: "1", DiskBPS: "1m"})
			tc.Cluster.Scenario.NodeVolume = ""
			return tc
		}(), "needs cluster.scenario.node_volume"},
	}
	for name, c := range bad {
		err := c.tc.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Validate = %v, want an error with %q", name, err, c.want)
		}
	}
}

// TestValidatePauseLoadAtStop checks rolling_restart's pause_load_at_stop.
func TestValidatePauseLoadAtStop(t *testing.T) {
	rolling := upgradeScenarioCase()
	rolling.Cluster.Nodes = 3
	rolling.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "rolling_restart", Image: "subject", PauseLoadAtStop: true}}
	if err := rolling.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	bad := map[string]struct {
		edit func(tc *TestCase)
		want string
	}{
		"on another step": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[2] = ScenarioStep{Do: "start", Node: "1", Image: "subject", PauseLoadAtStop: true}
		}, "pause_load_at_stop only applies to rolling_restart"},
		"without a load": {func(tc *TestCase) { tc.Generator = GeneratorConfig{} }, "has no generator"},
		"while paused": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "pause_load"},
				{Do: "rolling_restart", Image: "subject", PauseLoadAtStop: true}, {Do: "resume_load"}}
		}, "paused already"},
	}
	for name, c := range bad {
		tc := upgradeScenarioCase()
		tc.Cluster.Nodes = 3
		tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "rolling_restart", Image: "subject", PauseLoadAtStop: true}}
		c.edit(tc)
		err := tc.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Validate = %v, want an error with %q", name, err, c.want)
		}
	}
}

// A negative max_stream_leaderless_ms is refused: no stretch is shorter.
func TestValidateStreamLeaderlessLimit(t *testing.T) {
	tc := upgradeScenarioCase()
	tc.Cluster.Nodes = 3
	limit := int64(-1)
	tc.Cluster.Scenario.Expect.MaxStreamLeaderlessMs = &limit
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Fatalf("Validate = %v, want the negative limit refused", err)
	}
	limit = 15000
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate with a limit of 15000: %v", err)
	}
	tc.Cluster.Nodes = 1
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "one director leads its streams itself") {
		t.Fatalf("Validate on one director = %v, want the limit refused", err)
	}
}

// A negative max_stream_split_ms is refused: no stretch is shorter.
func TestValidateStreamSplitLimit(t *testing.T) {
	tc := upgradeScenarioCase()
	tc.Cluster.Nodes = 3
	limit := int64(-1)
	tc.Cluster.Scenario.Expect.MaxStreamSplitMs = &limit
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "max_stream_split_ms must not be negative") {
		t.Fatalf("Validate = %v, want the negative limit refused", err)
	}
	limit = 15000
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate with a limit of 15000: %v", err)
	}
}

// TestValidateScenarioClusterIP checks that a scenario case may set cluster.ip
// inside the bench's subnet, and that the step that checks it needs one.
func TestValidateScenarioClusterIP(t *testing.T) {
	tc := linkScenarioCase()
	tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "expect_cluster_ip"})
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "needs cluster.ip") {
		t.Errorf("Validate with no cluster.ip = %v, want an error that the step needs one", err)
	}

	tc.Cluster.IP = "172.30.0.250"
	if err := tc.Validate(); err != nil {
		t.Errorf("Validate with a cluster.ip: %v", err)
	}

	tc.Cluster.IP = "10.0.0.1"
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "pinned bench subnet") {
		t.Errorf("Validate outside the subnet = %v, want it refused", err)
	}

	tc.Cluster.IP = "not an address"
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "IPv4") {
		t.Errorf("Validate with a bad address = %v, want it refused", err)
	}

	tc.Cluster.IP = "172.30.0.250"
	tc.Cluster.Action = "cluster_ip_failover"
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "cluster.action belongs") {
		t.Errorf("Validate with an action = %v, want it refused", err)
	}
}

// TestValidateWaitCopies checks rolling_restart's wait_copies: a rolling
// restart takes it, and no other step does.
func TestValidateWaitCopies(t *testing.T) {
	tc := upgradeScenarioCase()
	tc.Cluster.Nodes = 3
	tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "rolling_restart", Image: "subject", WaitCopies: true}}
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	tc.Cluster.Scenario.Steps[2] = ScenarioStep{Do: "start", Node: "1", Image: "subject", WaitCopies: true}
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "wait_copies only applies to rolling_restart") {
		t.Errorf("Validate = %v, want an error that wait_copies only applies to rolling_restart", err)
	}
	// A step of its own waits for the copies once
	tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "rolling_restart", Image: "subject"}, {Do: "wait_copies", Within: "60s", Record: "copies"}}
	if err := tc.Validate(); err != nil {
		t.Errorf("Validate with a wait_copies step: %v", err)
	}
}

// TestValidateStepCopies checks copies: "members" or "wanted", on a wait_copies step or on a
// rolling_restart with wait_copies, and nowhere else (VM-9219).
func TestValidateStepCopies(t *testing.T) {
	tc := upgradeScenarioCase()
	tc.Cluster.Nodes = 3
	for _, copies := range []string{StepCopiesMembers, StepCopiesWanted} {
		tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "wait_copies", Copies: copies}, {Do: "rolling_restart", Image: "subject", WaitCopies: true, Copies: copies}}
		if err := tc.Validate(); err != nil {
			t.Errorf("Validate with copies %q: %v", copies, err)
		}
	}
	tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "wait_copies", Copies: StepCopiesWanted, MinCopies: 2, NoSingleCopies: true},
		{Do: "rolling_restart", Image: "subject", WaitCopies: true, Copies: StepCopiesWanted, MinCopies: 2}}
	if err := tc.Validate(); err != nil {
		t.Errorf("Validate with min_copies: %v", err)
	}
	for _, c := range []struct {
		step ScenarioStep
		want string
	}{
		{ScenarioStep{Do: "wait_copies", Copies: "all"}, `copies must be "members" or "wanted"`},
		{ScenarioStep{Do: "rolling_restart", Image: "subject", Copies: StepCopiesWanted}, "copies applies to a rolling_restart only with wait_copies"},
		{ScenarioStep{Do: "wait_stable", Copies: StepCopiesWanted}, "copies only applies to rolling_restart, wait_copies"},
		{ScenarioStep{Do: "wait_copies", MinCopies: 2}, "min_copies applies only with copies: wanted"},
		{ScenarioStep{Do: "wait_copies", Copies: StepCopiesMembers, MinCopies: 2}, "min_copies applies only with copies: wanted"},
		{ScenarioStep{Do: "wait_copies", Copies: StepCopiesWanted, MinCopies: -1}, "min_copies must not be negative"},
		{ScenarioStep{Do: "wait_copies", NoSingleCopies: true}, "no_single_copies applies only with copies: wanted"},
		{ScenarioStep{Do: "kill", Node: "1", NoSingleCopies: true}, "no_single_copies"},
		{ScenarioStep{Do: "wait_stable", Copies: StepCopiesWanted, MinCopies: 2}, "copies only applies to rolling_restart, wait_copies"},
	} {
		tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, {Do: "rolling_restart", Image: "subject"}, c.step}
		if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Validate with %+v = %v, want an error that %s", c.step, err, c.want)
		}
	}
}
