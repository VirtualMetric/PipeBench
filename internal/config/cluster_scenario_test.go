package config

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func validScenarioCase() *TestCase {
	return &TestCase{
		Name:      "scenario",
		Type:      ClusterScenarioType,
		Generator: GeneratorConfig{Mode: "http_ack", Target: "http://subject-1:9000/", Connections: 1, Rate: 1000},
		Receiver:  ReceiverConfig{Mode: "tcp", Listen: ":9001"},
		Cluster: &ClusterConfig{Nodes: 3, Scenario: &ScenarioConfig{
			NodeArgs:   true,
			SpareNodes: 1,
			Steps: []ScenarioStep{
				{Do: "wait_ready", Within: "150s"},
				{Do: "start_load"},
				{Do: "kill", Node: "leader", As: "victim"},
				{Do: "wait_leader", Within: "60s", Record: "election"},
				{Do: "start", Node: "@victim", Recover: "reset"},
				{Do: "scale_to", Nodes: 4},
				{Do: "sleep", For: "5s"},
				{Do: "mark", Label: "end"},
				{Do: "expect_delivery_stops", Within: "60s", For: "20s", Record: "stopped"},
				{Do: "expect_no_log", Node: "1", Log: "collecting", For: "10s", Since: "end"},
				{Do: "count_pending", SentBefore: "end", Record: "held"},
			},
		}},
	}
}

func TestValidateClusterScenarioAcceptsAValidCase(t *testing.T) {
	if err := validScenarioCase().Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// A kill takes wait_copy_out, and expect.min_kills_with_copy_out counts the
// kills that found a copy out of the in-sync set (VM-9219).
func TestValidateClusterScenarioAcceptsAKillThatWaitsForACopyOut(t *testing.T) {
	tc := validScenarioCase()
	tc.Cluster.Scenario.Steps[2].WaitCopyOut = "60s"
	tc.Cluster.Scenario.Expect.MinKillsWithCopyOut = 1
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// A count_pending step takes a min: the fewest lines that must have been on
// their way at the step (VM-9219).
func TestValidateClusterScenarioAcceptsAMinOnCountPending(t *testing.T) {
	tc := validScenarioCase()
	least := int64(1)
	tc.Cluster.Scenario.Steps[10].Min = &least
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateClusterScenarioAcceptsARedisWitness(t *testing.T) {
	tc := validScenarioCase()
	tc.Cluster.Scenario.Witness = "redis"
	tc.Endpoints = []Endpoint{{Name: "redis", Image: "redis:7-alpine", Healthcheck: &EndpointHealthcheck{Test: "redis-cli ping"}}}
	tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "witness_restart"})
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// A throughput case may send more than MaxScenarioRate. Any other case may not.
func TestValidateClusterScenarioThroughputLiftsTheRateLimit(t *testing.T) {
	tc := validScenarioCase()
	tc.Generator.Connections, tc.Generator.Rate = 32, 2000
	err := tc.Validate()
	if err == nil || !strings.Contains(err.Error(), "cluster.scenario.throughput") {
		t.Fatalf("64,000 lines a second without throughput: got %v, want an error that names cluster.scenario.throughput", err)
	}
	tc.Cluster.Scenario.Throughput = true
	if err := tc.Validate(); err != nil {
		t.Fatalf("64,000 lines a second with throughput: %v", err)
	}
	// It lifts only the limit: the rate must still be stated.
	tc.Generator.Rate = 0
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "explicitly") {
		t.Fatalf("an unstated rate with throughput: got %v, want the explicit-rate error", err)
	}
}

func TestValidateClusterScenarioThroughputFromYAML(t *testing.T) {
	var sc ScenarioConfig
	if err := yaml.Unmarshal([]byte("throughput: true\nsteps: [{do: start_load}]\n"), &sc); err != nil {
		t.Fatal(err)
	}
	if !sc.Throughput {
		t.Fatal("throughput: true did not set Throughput")
	}
}

func TestValidateClusterScenarioRejects(t *testing.T) {
	cases := map[string]struct {
		edit func(tc *TestCase)
		want string
	}{
		"unknown action":                     {func(tc *TestCase) { tc.Cluster.Scenario.Steps[0].Do = "explode" }, "unknown action"},
		"forgotten node name":                {func(tc *TestCase) { tc.Cluster.Scenario.Steps[4].Node = "@ghost" }, "was not remembered"},
		"node out of range":                  {func(tc *TestCase) { tc.Cluster.Scenario.Steps[2].Node = "9" }, "node must be"},
		"recover without wrapper":            {func(tc *TestCase) { tc.Cluster.Scenario.NodeArgs = false }, "node_args"},
		"bad recover":                        {func(tc *TestCase) { tc.Cluster.Scenario.Steps[4].Recover = "maybe" }, "recover must be"},
		"bad duration":                       {func(tc *TestCase) { tc.Cluster.Scenario.Steps[0].Within = "soon" }, "within"},
		"scale past spares":                  {func(tc *TestCase) { tc.Cluster.Scenario.Steps[5].Nodes = 5 }, "nodes must be between"},
		"sleep without for":                  {func(tc *TestCase) { tc.Cluster.Scenario.Steps[6].For = "" }, "needs for"},
		"wrong generator":                    {func(tc *TestCase) { tc.Generator.Mode = "tcp" }, "http_ack"},
		"too much load":                      {func(tc *TestCase) { tc.Generator.Connections = 3 }, "lines a second"},
		"implicit workers":                   {func(tc *TestCase) { tc.Generator.Connections = 0 }, "explicitly"},
		"no steps":                           {func(tc *TestCase) { tc.Cluster.Scenario.Steps = nil }, "requires cluster.scenario.steps"},
		"witness without store":              {func(tc *TestCase) { tc.Cluster.Scenario.Witness = "azure" }, "azure:"},
		"redis witness without its endpoint": {func(tc *TestCase) { tc.Cluster.Scenario.Witness = "redis" }, "endpoint named redis"},
		"redis witness with no healthcheck": {func(tc *TestCase) {
			tc.Cluster.Scenario.Witness = "redis"
			tc.Endpoints = []Endpoint{{Name: "redis", Image: "redis:7-alpine"}}
		}, "endpoint named redis"},
		"witness restart with no witness": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "witness_restart"})
		}, "no witness"},
		"witness restart of a directory": {func(tc *TestCase) {
			tc.Cluster.Scenario.Witness = "dir"
			tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "witness_restart"})
		}, "no store to restart"},
		"undeclared proxy": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "proxy_latency", Proxy: "witness", Latency: "200ms"})
		}, "not declared"},
		"action from the other driver": {func(tc *TestCase) { tc.Cluster.Action = "restart_leader" }, "belongs to director_cluster_correctness"},
		"relative witness dir":         {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "witness" }, "absolute path"},
		"witness dir with a space":     {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "/wit ness" }, "absolute path"},
		"witness dir with a colon":     {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "/witness:rw" }, "absolute path"},
		"witness dir with a shell command": {func(tc *TestCase) {
			tc.Cluster.Scenario.WitnessDir = "/witness;rm -rf /"
		}, "absolute path"},
		"witness dir with a substitution": {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "/w$(id)" }, "absolute path"},
		"witness dir climbing out":        {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "/witness/../etc" }, "'..'"},
		"witness dir at the root":         {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "/" }, "absolute path"},
		"witness dir of dots":             {func(tc *TestCase) { tc.Cluster.Scenario.WitnessDir = "/./." }, "below /"},
		"probe interval too short":        {func(tc *TestCase) { tc.Cluster.Scenario.ProbeInterval = "100ms" }, "at least 200ms"},
		"as on a wait":                    {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].As = "elected" }, "acts on none"},
		"wait naming a forgotten node":    {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].Node = "@ghost" }, "was not remembered"},
		"wait naming a node out of range": {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].Node = "9" }, "node must be"},
		"since on another action":         {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].Since = "end" }, "only applies to expect_no_log"},
		"since naming no mark":            {func(tc *TestCase) { tc.Cluster.Scenario.Steps[9].Since = "ghost" }, "which no earlier step sets"},
		"since naming a later mark": {func(tc *TestCase) {
			steps := tc.Cluster.Scenario.Steps
			tc.Cluster.Scenario.Steps = append([]ScenarioStep{steps[9]}, steps...)
		}, "which no earlier step sets"},
		"sent_before on another action":        {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].SentBefore = "end" }, "only applies to count_pending"},
		"count_pending without sent_before":    {func(tc *TestCase) { tc.Cluster.Scenario.Steps[10].SentBefore = "" }, "needs sent_before"},
		"count_pending naming no mark":         {func(tc *TestCase) { tc.Cluster.Scenario.Steps[10].SentBefore = "ghost" }, "which no earlier step sets"},
		"count_pending without a record name":  {func(tc *TestCase) { tc.Cluster.Scenario.Steps[10].Record = "" }, "needs record"},
		"count_pending without a load":         {func(tc *TestCase) { tc.Generator = GeneratorConfig{} }, "has no generator"},
		"wait_copy_out on another step":        {func(tc *TestCase) { tc.Cluster.Scenario.Steps[4].WaitCopyOut = "60s" }, "wait_copy_out only applies to kill"},
		"wait_copy_out that is not a duration": {func(tc *TestCase) { tc.Cluster.Scenario.Steps[2].WaitCopyOut = "a minute" }, "wait_copy_out must be a duration above 0"},
		"wait_copy_out of nothing":             {func(tc *TestCase) { tc.Cluster.Scenario.Steps[2].WaitCopyOut = "0s" }, "wait_copy_out must be a duration above 0"},
		"a floor on kills that never wait":     {func(tc *TestCase) { tc.Cluster.Scenario.Expect.MinKillsWithCopyOut = 1 }, "from 0 to the 0 kill steps with wait_copy_out"},
		"a floor above the kills that wait": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[2].WaitCopyOut = "60s"
			tc.Cluster.Scenario.Expect.MinKillsWithCopyOut = 2
		}, "from 0 to the 1 kill steps with wait_copy_out"},
		"a negative floor": {func(tc *TestCase) { tc.Cluster.Scenario.Expect.MinKillsWithCopyOut = -1 }, "min_kills_with_copy_out is -1"},
		"wait_copy_out with SIGCONT": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[2].WaitCopyOut = "60s"
			tc.Cluster.Scenario.Steps[2].Signal = "SIGCONT"
		}, "SIGCONT wakes one"},
		"count_pending with a negative min": {func(tc *TestCase) {
			least := int64(-1)
			tc.Cluster.Scenario.Steps[10].Min = &least
		}, "min must not be negative"},
		"log and logs together": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[9].Logs = []string{"stopping collector"}
		}, "name one of them"},
		"an empty line in logs": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[9].Log = ""
			tc.Cluster.Scenario.Steps[9].Logs = []string{"stopping collector", ""}
		}, "empty line"},
		"logs on another action": {func(tc *TestCase) { tc.Cluster.Scenario.Steps[3].Logs = []string{"x"} }, "only applies to wait_log and expect_no_log"},
		"an empty logs list on another action": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[3].Logs = []string{}
		}, "only applies to wait_log and expect_no_log"},
		"an empty logs list beside log": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[9].Logs = []string{}
		}, "name one of them"},
		"an empty logs list alone": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[9].Log = ""
			tc.Cluster.Scenario.Steps[9].Logs = []string{}
		}, "logs is empty"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			tc := validScenarioCase()
			c.edit(tc)
			err := tc.Validate()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

func TestScenarioBlockOnlyForScenarioType(t *testing.T) {
	tc := validScenarioCase()
	tc.Type = "director_cluster_correctness"
	tc.Generator.Mode = "tcp"
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "only valid for type "+ClusterScenarioType) {
		t.Fatalf("Validate() = %v", err)
	}
}

func TestScenarioDefaults(t *testing.T) {
	var sc *ScenarioConfig
	if sc.ProbeIntervalOrDefault().Seconds() != 1 || sc.WitnessDirOrDefault() != "/witness" || sc.ToxiproxyHostPortOrDefault() != 18474 {
		t.Fatalf("nil scenario defaults are wrong")
	}
	cpu, mem := sc.HelperLimits()
	if cpu != "1" || mem != "512m" {
		t.Fatalf("helper limits %s %s", cpu, mem)
	}
	if !strings.Contains(sc.ToxiproxyImageOrDefault(), ":2.") {
		t.Fatalf("the Toxiproxy image must be pinned to a release")
	}
}

func TestValidateClusterScenarioAcceptsLogs(t *testing.T) {
	tc := validScenarioCase()
	st := &tc.Cluster.Scenario.Steps[9]
	st.Log = ""
	st.Logs = []string{"lost on node", "placement has been changed to"}
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := st.LogLines(); len(got) != 2 || got[1] != "placement has been changed to" {
		t.Fatalf("LogLines() = %q", got)
	}
	if got := (ScenarioStep{Log: "one"}).LogLines(); len(got) != 1 || got[0] != "one" {
		t.Fatalf("LogLines() of a step with log = %q", got)
	}
	if got := (ScenarioStep{}).LogLines(); got != nil {
		t.Fatalf("LogLines() of a step with neither = %q", got)
	}
}

// An empty logs list in a case file must reach the validator as present, so
// that it is refused instead of read as no logs key at all.
func TestEmptyLogsListDecodesAsPresent(t *testing.T) {
	var st ScenarioStep
	if err := yaml.Unmarshal([]byte("do: wait_log\nlog: ready\nlogs: []\n"), &st); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if st.Logs == nil {
		t.Fatalf("logs: [] decoded as absent; the validator could not refuse it")
	}
	var absent ScenarioStep
	if err := yaml.Unmarshal([]byte("do: wait_log\nlog: ready\n"), &absent); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if absent.Logs != nil {
		t.Fatalf("a step without logs decoded with a logs list")
	}
}

// twoReceiverScenarioCase is a valid scenario case with two receivers, the
// second of which a step pauses and unpauses.
func twoReceiverScenarioCase() *TestCase {
	tc := validScenarioCase()
	tc.Receiver = ReceiverConfig{}
	tc.Receivers = []ReceiverConfig{
		{ID: "a", Mode: "tcp", Listen: ":9001"},
		{ID: "b", Mode: "tcp", Listen: ":9001"},
	}
	tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps,
		ScenarioStep{Do: "receiver_pause", Receiver: "b"},
		ScenarioStep{Do: "sleep", For: "20s"},
		ScenarioStep{Do: "receiver_unpause", Receiver: "b"},
	)
	return tc
}

func TestValidateClusterScenarioAcceptsTwoReceivers(t *testing.T) {
	if err := twoReceiverScenarioCase().Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateClusterScenarioReceiverSteps(t *testing.T) {
	last := func(tc *TestCase) *ScenarioStep {
		return &tc.Cluster.Scenario.Steps[len(tc.Cluster.Scenario.Steps)-1]
	}
	cases := map[string]struct {
		build func() *TestCase
		edit  func(tc *TestCase)
		want  string
	}{
		"a pause without a receiver": {twoReceiverScenarioCase, func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[len(tc.Cluster.Scenario.Steps)-3].Receiver = ""
		}, "needs receiver"},
		"an unpause naming no receiver of the case": {twoReceiverScenarioCase, func(tc *TestCase) { last(tc).Receiver = "c" }, `receiver "c" is not one of the case's receivers`},
		"a receiver named with one receiver": {validScenarioCase, func(tc *TestCase) {
			tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, ScenarioStep{Do: "receiver_pause", Receiver: "a"})
		}, "the case has one receiver"},
		"a receiver on another action": {twoReceiverScenarioCase, func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[6].Receiver = "a"
		}, "receiver only applies to expect_arrived, receiver_pause, receiver_refuse, receiver_unpause"},
		"several receivers without the load": {twoReceiverScenarioCase, func(tc *TestCase) { tc.Generator = GeneratorConfig{} }, "needs the http_ack generator"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			tc := c.build()
			c.edit(tc)
			err := tc.Validate()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

// A case with one receiver pauses it without naming it, as before.
func TestValidateClusterScenarioPausesItsOneReceiver(t *testing.T) {
	tc := validScenarioCase()
	tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps,
		ScenarioStep{Do: "receiver_pause"}, ScenarioStep{Do: "receiver_unpause"})
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateClusterScenarioExpectNoLogOnEveryNode(t *testing.T) {
	tc := validScenarioCase()
	tc.Cluster.Scenario.Steps[9].Node = "all"
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate with node all: %v", err)
	}
	// Only expect_no_log reads every node this way: a kill still needs one.
	tc = validScenarioCase()
	tc.Cluster.Scenario.Steps[2].Node = "all"
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "node must be") {
		t.Fatalf("Validate() of a kill on all = %v, want a node error", err)
	}
	// And expect_no_log still needs a node.
	tc = validScenarioCase()
	tc.Cluster.Scenario.Steps[9].Node = ""
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "needs node") {
		t.Fatalf("Validate() of expect_no_log without a node = %v, want needs node", err)
	}
}

// int64p returns a pointer to v.
func int64p(v int64) *int64 { return &v }

// float64p returns a pointer to v.
func float64p(v float64) *float64 { return &v }

// A receiver that expect.receivers names is judged by its own limits, and the
// others by the case's.
func TestScenarioExpectReceiverLimits(t *testing.T) {
	ex := ScenarioExpect{
		MaxLoss:       int64p(0),
		MaxDuplicates: int64p(10),
		Receivers:     map[string]ScenarioReceiverExpect{"b": {MaxLoss: int64p(5000), MinLoss: int64p(1)}},
	}
	maxLoss, maxDuplicates, minLoss := ex.ReceiverLimits("a")
	if *maxLoss != 0 || *maxDuplicates != 10 || minLoss != nil {
		t.Fatalf("receiver a: max_loss %v, max_duplicates %v, min_loss %v; want the case's, and no min_loss", maxLoss, maxDuplicates, minLoss)
	}
	maxLoss, maxDuplicates, minLoss = ex.ReceiverLimits("b")
	if *maxLoss != 5000 || *maxDuplicates != 10 || *minLoss != 1 {
		t.Fatalf("receiver b: max_loss %d, max_duplicates %d, min_loss %d; want its own, and the case's max_duplicates", *maxLoss, *maxDuplicates, *minLoss)
	}
}

// expectArrivedCase is a valid case with two receivers whose last steps mark
// a window and count the lines sent in it at receiver b.
func expectArrivedCase() *TestCase {
	tc := twoReceiverScenarioCase()
	tc.Cluster.Scenario.Expect.MaxLoss = int64p(0)
	tc.Cluster.Scenario.Expect.Receivers = map[string]ScenarioReceiverExpect{"b": {MaxLoss: int64p(50000), MinLoss: int64p(1)}}
	tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps,
		ScenarioStep{Do: "mark", Label: "early"},
		ScenarioStep{Do: "sleep", For: "20s"},
		ScenarioStep{Do: "mark", Label: "early_end"},
		ScenarioStep{Do: "expect_arrived", Receiver: "b", SentAfter: "early", SentBefore: "early_end", Max: int64p(2000), Record: "early_kept"},
	)
	return tc
}

func TestValidateClusterScenarioAcceptsExpectArrived(t *testing.T) {
	if err := expectArrivedCase().Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	// A share is of what another receiver got of the same window.
	shared := expectArrivedCase()
	shared.Cluster.Scenario.Steps = append(shared.Cluster.Scenario.Steps,
		ScenarioStep{Do: "expect_arrived", Receiver: "b", SentAfter: "early", SentBefore: "early_end", CompareTo: "a", MaxShare: float64p(0.02), Record: "early_share"},
	)
	if err := shared.Validate(); err != nil {
		t.Fatalf("Validate with a share: %v", err)
	}
	// A count judged on each side apart.
	counted := expectArrivedCase()
	counted.Cluster.Scenario.Expect.Receivers["a"] = ScenarioReceiverExpect{
		MaxLoss:     int64p(2000),
		CountedLoss: &CountedLoss{Pattern: `\((\d+) records`, MaxUnderPct: float64p(1), MaxOver: int64p(2500)},
	}
	if err := counted.Validate(); err != nil {
		t.Fatalf("Validate with a count judged on each side: %v", err)
	}
	// A case with one receiver counts at it without naming it.
	tc := validScenarioCase()
	tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps,
		ScenarioStep{Do: "mark", Label: "late"},
		ScenarioStep{Do: "expect_arrived", SentAfter: "end", SentBefore: "late", Min: int64p(1), Record: "kept"},
	)
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate with one receiver: %v", err)
	}
}

func TestValidateClusterScenarioRejectsBadReceiverExpectations(t *testing.T) {
	last := func(tc *TestCase) *ScenarioStep {
		return &tc.Cluster.Scenario.Steps[len(tc.Cluster.Scenario.Steps)-1]
	}
	cases := map[string]struct {
		edit func(tc *TestCase)
		want string
	}{
		"expect.receivers with one receiver": {func(tc *TestCase) {
			tc.Receivers = nil
			tc.Receiver = ReceiverConfig{Mode: "tcp", Listen: ":9001"}
			last(tc).Receiver = ""
			for i := range tc.Cluster.Scenario.Steps {
				if tc.Cluster.Scenario.Steps[i].Do == "receiver_pause" || tc.Cluster.Scenario.Steps[i].Do == "receiver_unpause" {
					tc.Cluster.Scenario.Steps[i].Receiver = ""
				}
			}
		}, "the case has one; use expect's own limits"},
		"expect.receivers naming no receiver of the case": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["c"] = ScenarioReceiverExpect{MaxLoss: int64p(1)}
		}, `receiver "c" is not one of the case's receivers`},
		"a negative limit": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{MaxLoss: int64p(-1)}
		}, "expect.receivers.b.max_loss must be 0 or more"},
		"min_loss above max_loss": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{MaxLoss: int64p(10), MinLoss: int64p(11)}
		}, "min_loss 11 is more than max_loss 10"},
		"min_loss above the case's max_loss": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{MinLoss: int64p(1)}
		}, "min_loss 1 is more than max_loss 0"},
		"an entry without a limit": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["a"] = ScenarioReceiverExpect{}
		}, "expect.receivers.a sets no limit"},
		"max_under_pct without max_over": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{CountedLoss: &CountedLoss{Pattern: `(\d+)`, MaxUnderPct: float64p(1)}}
		}, "max_under_pct and max_over go together"},
		"max_gap_pct beside the two sides": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{CountedLoss: &CountedLoss{Pattern: `(\d+)`, MaxGapPct: 10, MaxUnderPct: float64p(1), MaxOver: int64p(5)}}
		}, "set max_gap_pct, or max_under_pct and max_over, not both"},
		"max_under_pct above 100": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{CountedLoss: &CountedLoss{Pattern: `(\d+)`, MaxUnderPct: float64p(101), MaxOver: int64p(0)}}
		}, "max_under_pct must be between 0 and 100"},
		"a negative max_over": {func(tc *TestCase) {
			tc.Cluster.Scenario.Expect.Receivers["b"] = ScenarioReceiverExpect{CountedLoss: &CountedLoss{Pattern: `(\d+)`, MaxUnderPct: float64p(1), MaxOver: int64p(-1)}}
		}, "max_over must be 0 or more"},
		"expect_arrived without a window":       {func(tc *TestCase) { last(tc).SentAfter = "" }, "needs sent_after and sent_before"},
		"expect_arrived naming an unknown mark": {func(tc *TestCase) { last(tc).SentBefore = "later" }, `names mark "later", which no earlier step sets`},
		"expect_arrived with one mark twice":    {func(tc *TestCase) { last(tc).SentAfter = "early_end" }, "the window is empty"},
		"expect_arrived without a bound":        {func(tc *TestCase) { last(tc).Max = nil }, "needs min, max, min_share or max_share"},
		"a share without compare_to":            {func(tc *TestCase) { last(tc).MinShare = float64p(0.5) }, "go together with compare_to"},
		"compare_to without a share":            {func(tc *TestCase) { last(tc).CompareTo = "a" }, "go together with compare_to"},
		"a share above 1": {func(tc *TestCase) {
			last(tc).CompareTo, last(tc).MaxShare = "a", float64p(1.5)
		}, "max_share must be a share from 0 to 1"},
		"min_share above max_share": {func(tc *TestCase) {
			last(tc).CompareTo, last(tc).MinShare, last(tc).MaxShare = "a", float64p(0.5), float64p(0.1)
		}, "min_share 0.5 is more than max_share 0.1"},
		"compare_to its own receiver": {func(tc *TestCase) {
			last(tc).CompareTo, last(tc).MinShare = "b", float64p(0.5)
		}, "compare_to names the receiver the step counts at"},
		"compare_to an unknown receiver": {func(tc *TestCase) {
			last(tc).CompareTo, last(tc).MinShare = "c", float64p(0.5)
		}, `compare_to: receiver "c" is not one of the case's receivers`},
		"expect_arrived with min above max":   {func(tc *TestCase) { last(tc).Min = int64p(3000) }, "min 3000 is more than max 2000"},
		"expect_arrived without record":       {func(tc *TestCase) { last(tc).Record = "" }, "needs record"},
		"expect_arrived without its receiver": {func(tc *TestCase) { last(tc).Receiver = "" }, "needs receiver"},
		"sent_after on another step": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[6].SentAfter = "end"
		}, "sent_after only applies to expect_arrived"},
		"min on another step": {func(tc *TestCase) {
			tc.Cluster.Scenario.Steps[6].Min = int64p(1)
		}, "min only applies to count_pending, expect_arrived, receiver_refuse"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			tc := expectArrivedCase()
			c.edit(tc)
			err := tc.Validate()
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

// The new keys read from case.yaml as the cases write them.
func TestScenarioReceiverExpectationsParse(t *testing.T) {
	var sc ScenarioConfig
	err := yaml.Unmarshal([]byte(`
steps:
  - do: expect_arrived
    receiver: b
    sent_after: b_down
    sent_before: b_early
    max: 2000
    record: early_kept
expect:
  max_loss: 0
  receivers:
    b:
      max_loss: 200000
      min_loss: 1
      counted_loss:
        pattern: '\((\d+) records'
        max_under_pct: 1
        max_over: 2500
`), &sc)
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	st := sc.Steps[0]
	if st.SentAfter != "b_down" || st.SentBefore != "b_early" || st.Max == nil || *st.Max != 2000 || st.Min != nil {
		t.Fatalf("step = %+v", st)
	}
	b := sc.Expect.Receivers["b"]
	if b.MaxLoss == nil || *b.MaxLoss != 200000 || b.MinLoss == nil || *b.MinLoss != 1 || b.MaxDuplicates != nil {
		t.Fatalf("expect.receivers.b = %+v", b)
	}
	if c := b.CountedLoss; c == nil || !c.OneSided() || *c.MaxUnderPct != 1 || *c.MaxOver != 2500 || c.MaxGapPct != 0 {
		t.Fatalf("expect.receivers.b.counted_loss = %+v", c)
	}
}

// TestValidateLoadPause checks the pause_load and resume_load steps: the load
// must run to be paused and be paused to be resumed, no step may count its
// lines while it is paused, and a case may not end with it paused.
func TestValidateLoadPause(t *testing.T) {
	withSteps := func(steps ...ScenarioStep) *TestCase {
		tc := validScenarioCase()
		tc.Cluster.Scenario.Steps = append([]ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}}, steps...)
		return tc
	}
	good := withSteps(
		ScenarioStep{Do: "pause_load"},
		ScenarioStep{Do: "sleep", For: "5s"},
		ScenarioStep{Do: "stop", Node: "1"},
		ScenarioStep{Do: "start", Node: "1"},
		ScenarioStep{Do: "resume_load"},
		ScenarioStep{Do: "expect_writes_continue", For: "30s", Gap: "10s"},
	)
	if err := good.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	bad := map[string]struct {
		tc   *TestCase
		want string
	}{
		"resume without a pause": {withSteps(ScenarioStep{Do: "resume_load"}), "no earlier pause_load"},
		"two pauses":             {withSteps(ScenarioStep{Do: "pause_load"}, ScenarioStep{Do: "pause_load"}, ScenarioStep{Do: "resume_load"}), "paused already"},
		"paused at the end":      {withSteps(ScenarioStep{Do: "pause_load"}), "never ends"},
		"a count while paused": {withSteps(ScenarioStep{Do: "pause_load"}, ScenarioStep{Do: "wait_delivery"}, ScenarioStep{Do: "resume_load"}),
			"while a pause_load step has paused the load"},
		"a writes check while paused": {withSteps(ScenarioStep{Do: "pause_load"}, ScenarioStep{Do: "expect_writes_stop"}, ScenarioStep{Do: "resume_load"}),
			"while a pause_load step has paused the load"},
	}
	for name, c := range bad {
		err := c.tc.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Validate = %v, want an error with %q", name, err, c.want)
		}
	}
	// A case without the load has nothing to pause.
	noLoad := rowsScenarioCase()
	noLoad.Cluster.Scenario.Steps = append(noLoad.Cluster.Scenario.Steps, ScenarioStep{Do: "pause_load"}, ScenarioStep{Do: "resume_load"})
	if err := noLoad.validateClusterScenario(); err == nil || !strings.Contains(err.Error(), "has no generator") {
		t.Errorf("Validate without a generator = %v, want the generator error", err)
	}
}

// TestValidateWaitVersion checks the wait_version step: it needs a version, and
// only it takes one.
func TestValidateWaitVersion(t *testing.T) {
	withStep := func(st ScenarioStep) *TestCase {
		tc := validScenarioCase()
		tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, st}
		return tc
	}
	if err := withStep(ScenarioStep{Do: "wait_version", Version: "2.7.0", Within: "600s"}).Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	for name, c := range map[string]struct {
		st   ScenarioStep
		want string
	}{
		"no version":           {ScenarioStep{Do: "wait_version"}, "needs version"},
		"a version on a sleep": {ScenarioStep{Do: "sleep", For: "1s", Version: "2.7.0"}, "version only applies to wait_version"},
	} {
		err := withStep(c.st).Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Validate = %v, want an error with %q", name, err, c.want)
		}
	}
}

// TestValidateSetStage checks the set_stage step: it needs a stage of 1 or
// more, and only it takes one.
func TestValidateSetStage(t *testing.T) {
	withStep := func(st ScenarioStep) *TestCase {
		tc := validScenarioCase()
		tc.Cluster.Scenario.Steps = []ScenarioStep{{Do: "wait_ready"}, {Do: "start_load"}, st}
		return tc
	}
	if err := withStep(ScenarioStep{Do: "set_stage", Stage: 2}).Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	for name, c := range map[string]struct {
		st   ScenarioStep
		want string
	}{
		"no stage":           {ScenarioStep{Do: "set_stage"}, "needs stage"},
		"a stage on a sleep": {ScenarioStep{Do: "sleep", For: "1s", Stage: 2}, "stage only applies to set_stage"},
		"a stage below one":  {ScenarioStep{Do: "set_stage", Stage: -1}, "needs stage"},
	} {
		err := withStep(c.st).Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Validate = %v, want an error with %q", name, err, c.want)
		}
	}
}

// A receiver_refuse step needs an http receiver and a time to refuse for, and takes a min of 1 or
// more. A sleep's up_to must be longer than its for, and only a sleep takes one.
func TestValidateClusterScenarioRefuseAndRandomSleep(t *testing.T) {
	withSteps := func(mode string, steps ...ScenarioStep) *TestCase {
		tc := validScenarioCase()
		tc.Receiver.Mode = mode
		tc.Cluster.Scenario.Steps = append(tc.Cluster.Scenario.Steps, steps...)
		return tc
	}
	if err := withSteps("http", ScenarioStep{Do: "receiver_refuse", For: "40s", Min: int64p(3)}, ScenarioStep{Do: "sleep", For: "5s", UpTo: "30s"}).Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	cases := map[string]struct {
		tc   *TestCase
		want string
	}{
		"a refusal of a tcp receiver": {withSteps("tcp", ScenarioStep{Do: "receiver_refuse", For: "40s"}), "needs an http receiver"},
		"a refusal without a time":    {withSteps("http", ScenarioStep{Do: "receiver_refuse"}), "needs for"},
		"a refusal with a min of 0":   {withSteps("http", ScenarioStep{Do: "receiver_refuse", For: "40s", Min: int64p(0)}), "min must be 1 or more"},
		"an up_to shorter than for":   {withSteps("http", ScenarioStep{Do: "sleep", For: "30s", UpTo: "5s"}), "up_to must be a duration longer than for"},
		"an up_to on a kill":          {withSteps("http", ScenarioStep{Do: "kill", Node: "1", UpTo: "5s"}), "up_to only applies to sleep"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if err := c.tc.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

func TestValidateRefusesANegativeMaxUnparsed(t *testing.T) {
	tc := validScenarioCase()
	tc.Cluster.Scenario.Expect.MaxUnparsed = int64p(-1)
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "max_unparsed") {
		t.Fatalf("Validate took a negative max_unparsed: %v", err)
	}
	tc.Cluster.Scenario.Expect.MaxUnparsed = int64p(0)
	if err := tc.Validate(); err != nil {
		t.Fatalf("Validate refused max_unparsed 0: %v", err)
	}
}

func TestValidateMaxRepeatsNeedsMarkedTries(t *testing.T) {
	marked := func(maxRepeats *int64, mark string) *TestCase {
		tc := validScenarioCase()
		tc.Cluster.Scenario.Expect.MaxRepeats = maxRepeats
		if mark != "" {
			if tc.Generator.Env == nil {
				tc.Generator.Env = map[string]string{}
			}
			tc.Generator.Env["GENERATOR_MARK_TRIES"] = mark
		}
		return tc
	}
	if err := marked(int64p(0), "true").Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if err := marked(nil, "").Validate(); err != nil {
		t.Fatalf("a case without max_repeats needs no marks: %v", err)
	}
	// A case whose subject reads a Kafka topic judges repeats by the same marks
	kafka := marked(int64p(0), "true")
	kafka.Generator.Mode = "kafka_ack"
	if err := kafka.Validate(); err != nil {
		t.Fatalf("Validate with the kafka_ack generator: %v", err)
	}
	// So does one whose subject reads a Kinesis stream, which needs the emulator
	kinesis := marked(int64p(0), "true")
	kinesis.Generator.Mode = "kinesis_ack"
	kinesis.AWS = &AWSConfig{Streams: []AWSStream{{Name: "bench", Shards: 2}}}
	if err := kinesis.Validate(); err != nil {
		t.Fatalf("Validate with the kinesis_ack generator: %v", err)
	}
	kinesis.AWS = nil
	if err := kinesis.Validate(); err == nil || !strings.Contains(err.Error(), "requires an `aws:` block") {
		t.Fatalf("Validate took the kinesis_ack generator without an `aws:` block: %v", err)
	}
	// And one whose subject reads the objects of a bucket, on LocalStack or MinIO
	bucket := marked(int64p(0), "true")
	bucket.Generator.Mode = "s3_ack"
	bucket.AWS = &AWSConfig{Buckets: []string{"in"}}
	if err := bucket.Validate(); err != nil {
		t.Fatalf("Validate with the s3_ack generator on LocalStack: %v", err)
	}
	bucket.AWS, bucket.Minio = nil, &MinioConfig{Buckets: []string{"in"}}
	if err := bucket.Validate(); err != nil {
		t.Fatalf("Validate with the s3_ack generator on MinIO: %v", err)
	}
	bucket.Minio = nil
	if err := bucket.Validate(); err == nil || !strings.Contains(err.Error(), "requires an `aws:` or `minio:` block") {
		t.Fatalf("Validate took the s3_ack generator without a bucket's emulator: %v", err)
	}
	// And one whose subject reads the files that the generator appends to
	files := marked(int64p(0), "true")
	files.Generator.Mode = "file_ack"
	if err := files.Validate(); err != nil {
		t.Fatalf("Validate with the file_ack generator: %v", err)
	}
	// The file_ack generator rotates its files through its env, and ignored the
	// file mode's file_rotation, so a case that set it ran with no rotation
	files.Generator.FileRotation.Mode = "create"
	if err := files.Validate(); err == nil || !strings.Contains(err.Error(), "GENERATOR_FILE_ROTATE_EVERY") {
		t.Fatalf("Validate took file_rotation with the file_ack generator: %v", err)
	}
	files.Generator.FileRotation.Mode = ""
	// A misspelt rotation key would leave file_ack rotating by create, or not at all
	files.Generator.Env["GENERATOR_FILE_ROTATE_EVERY"] = "20s"
	files.Generator.Env["GENERATOR_FILE_ROTATION_MODE"] = "copytruncate"
	if err := files.Validate(); err == nil || !strings.Contains(err.Error(), "GENERATOR_FILE_ROTATION_MODE") {
		t.Fatalf("Validate took a rotation key that the file_ack generator does not know: %v", err)
	}
	delete(files.Generator.Env, "GENERATOR_FILE_ROTATION_MODE")
	files.Generator.Env["GENERATOR_FILE_ROTATE_MODE"] = "copytruncate"
	if err := files.Validate(); err != nil {
		t.Fatalf("Validate refused the file_ack generator's own rotation keys: %v", err)
	}
	delete(files.Generator.Env, "GENERATOR_FILE_ROTATE_EVERY")
	delete(files.Generator.Env, "GENERATOR_FILE_ROTATE_MODE")
	other := marked(int64p(0), "true")
	other.Generator.Mode = "kafka"
	if err := other.Validate(); err == nil {
		t.Fatal("Validate took a scenario case whose generator counts no acknowledged lines")
	}
	cases := map[string]struct {
		tc   *TestCase
		want string
	}{
		"max_repeats without marks":  {marked(int64p(0), ""), "needs the http_ack, kafka_ack, kinesis_ack, s3_ack or file_ack generator with GENERATOR_MARK_TRIES"},
		"max_repeats with marks off": {marked(int64p(0), "false"), "needs the http_ack, kafka_ack, kinesis_ack, s3_ack or file_ack generator with GENERATOR_MARK_TRIES"},
		"a max_repeats less than 0":  {marked(int64p(-1), "true"), "max_repeats must be 0 or more"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if err := c.tc.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}
}

// min_repeats needs marked tries as max_repeats does, may not be less than 0, and
// may not be above max_repeats, as no run could then pass. A receiver's own
// min_repeats is checked against the max_repeats it is judged by.
func TestValidateMinRepeats(t *testing.T) {
	withRepeats := func(minRepeats, maxRepeats *int64, mark string) *TestCase {
		tc := validScenarioCase()
		tc.Cluster.Scenario.Expect.MinRepeats = minRepeats
		tc.Cluster.Scenario.Expect.MaxRepeats = maxRepeats
		if mark != "" {
			if tc.Generator.Env == nil {
				tc.Generator.Env = map[string]string{}
			}
			tc.Generator.Env["GENERATOR_MARK_TRIES"] = mark
		}
		return tc
	}
	if err := withRepeats(int64p(5000), nil, "true").Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if err := withRepeats(int64p(5), int64p(5), "true").Validate(); err != nil {
		t.Fatalf("a min_repeats equal to max_repeats: %v", err)
	}
	cases := map[string]struct {
		tc   *TestCase
		want string
	}{
		"min_repeats without marks":       {withRepeats(int64p(1), nil, ""), "needs the http_ack, kafka_ack, kinesis_ack, s3_ack or file_ack generator with GENERATOR_MARK_TRIES"},
		"a min_repeats less than 0":       {withRepeats(int64p(-1), nil, "true"), "min_repeats must be 0 or more"},
		"a min_repeats above max_repeats": {withRepeats(int64p(10), int64p(0), "true"), "min_repeats 10 is more than max_repeats 0"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if err := c.tc.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}

	// A receiver's own min_repeats
	receiver := func(own ScenarioReceiverExpect, caseMax *int64, mark string) *TestCase {
		tc := twoReceiverScenarioCase()
		tc.Cluster.Scenario.Expect.MaxRepeats = caseMax
		tc.Cluster.Scenario.Expect.Receivers = map[string]ScenarioReceiverExpect{"a": own}
		if mark != "" {
			if tc.Generator.Env == nil {
				tc.Generator.Env = map[string]string{}
			}
			tc.Generator.Env["GENERATOR_MARK_TRIES"] = mark
		}
		return tc
	}
	if err := receiver(ScenarioReceiverExpect{MinRepeats: int64p(5)}, nil, "true").Validate(); err != nil {
		t.Fatalf("a receiver that sets only min_repeats: %v", err)
	}
	receivers := map[string]struct {
		tc   *TestCase
		want string
	}{
		"a receiver's min_repeats without marks":       {receiver(ScenarioReceiverExpect{MinRepeats: int64p(1)}, nil, ""), "needs the http_ack, kafka_ack, kinesis_ack, s3_ack or file_ack generator with GENERATOR_MARK_TRIES"},
		"a receiver's min_repeats less than 0":         {receiver(ScenarioReceiverExpect{MinRepeats: int64p(-1)}, nil, "true"), "expect.receivers.a.min_repeats must be 0 or more"},
		"a receiver's min_repeats above max_repeats":   {receiver(ScenarioReceiverExpect{MinRepeats: int64p(10)}, int64p(0), "true"), "expect.receivers.a: min_repeats 10 is more than max_repeats 0"},
		"a receiver's min_repeats above its own limit": {receiver(ScenarioReceiverExpect{MinRepeats: int64p(10), MaxRepeats: int64p(2)}, nil, "true"), "expect.receivers.a: min_repeats 10 is more than max_repeats 2"},
	}
	for name, c := range receivers {
		t.Run(name, func(t *testing.T) {
			if err := c.tc.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, c.want)
			}
		})
	}

	// With kafka_ack, a step that kills the brokers the generator produces to
	// makes copies under one try, which could meet the floor
	kafka := withRepeats(int64p(1), nil, "true")
	kafka.Generator.Mode = "kafka_ack"
	if err := kafka.Validate(); err == nil || !strings.Contains(err.Error(), "franz-go") || !strings.Contains(err.Error(), `step "kill"`) {
		t.Fatalf("kafka_ack to the subject's nodes with a kill step: %v", err)
	}
	broker := withRepeats(int64p(1), nil, "true")
	broker.Generator.Mode, broker.Generator.Target = "kafka_ack", "redpanda:9092"
	if err := broker.Validate(); err != nil {
		t.Fatalf("kafka_ack to a broker that no step kills: %v", err)
	}
	ceiling := withRepeats(nil, int64p(0), "true")
	ceiling.Generator.Mode = "kafka_ack"
	if err := ceiling.Validate(); err != nil {
		t.Fatalf("max_repeats alone with kafka_ack is judged as before: %v", err)
	}

	ex := ScenarioExpect{MinRepeats: int64p(10), Receivers: map[string]ScenarioReceiverExpect{"a": {MinRepeats: int64p(3)}}}
	if got := ex.ReceiverRepeatFloor("a"); got == nil || *got != 3 {
		t.Errorf("receiver a's floor is %v, want its own 3", got)
	}
	if got := ex.ReceiverRepeatFloor("b"); got == nil || *got != 10 {
		t.Errorf("receiver b's floor is %v, want the case's 10", got)
	}
}
