package runner

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
	"github.com/VirtualMetric/PipeBench/internal/orchestrator"
	"github.com/VirtualMetric/PipeBench/internal/results"
	"gopkg.in/yaml.v3"
)

// Options configure a test run.
type Options struct {
	CasesDir       string
	ResultsDir     string
	GeneratorImage string
	ReceiverImage  string
	CollectorImage string
	VerifierImage  string
	// NettoolImage is the link-fault helper: a scenario step runs it in a
	// container's network namespace to cut, delay or drop its traffic.
	NettoolImage string
	// Override subject version (empty = use registry default)
	SubjectVersion string
	// Override subject image repository (empty = use registry default)
	SubjectImage string
	// Override configuration name (empty = "default")
	ConfigName string
	// Skip teardown — leave containers running (useful for debugging)
	NoCleanup bool
	// Port on the host that the receiver metrics endpoint is exposed on
	ReceiverHostPort int
	// Maximum time to wait for the test to complete
	Timeout time.Duration
	// Resource limits for the subject container
	CPULimit string // e.g. "1", "4", "0.5" — number of cores
	MemLimit string // e.g. "1g", "16g", "512m"

	// Drain, when > 0, switches performance tests into diagnostic drain mode:
	// after the generator exits we wait up to this long for the receiver to
	// go idle (instead of the short fixed grace), recompute EPS over the
	// receiver window (last_received − first_received), and skip persisting
	// the result. Used to tell apart real data loss from "the test ended
	// before the subject finished forwarding its queue."
	Drain time.Duration
	// SubjectData, when set, is a host folder under which each run gets a folder of its own, which
	// the subject mounts as its data folder: a latency case puts the subject's data on a chosen
	// disk this way, and measures that disk first (latency.go).
	SubjectData string

	// Mounts fills the ${NAME}s in a case's mounts: block, from
	// `--mount NAME=<host path>`. The paths are absolute.
	Mounts map[string]string
}

func (o *Options) applyDefaults() {
	if o.GeneratorImage == "" {
		o.GeneratorImage = "vmetric/bench-generator:latest"
	}
	if o.ReceiverImage == "" {
		o.ReceiverImage = "vmetric/bench-receiver:latest"
	}
	if o.CollectorImage == "" {
		o.CollectorImage = "vmetric/bench-collector:latest"
	}
	if o.VerifierImage == "" {
		o.VerifierImage = "vmetric/bench-verifier:latest"
	}
	if o.NettoolImage == "" {
		o.NettoolImage = "vmetric/bench-nettool:latest"
	}
	if o.ConfigName == "" {
		o.ConfigName = "default"
	}
	if o.ReceiverHostPort == 0 {
		o.ReceiverHostPort = 19001
	}
	if o.Timeout == 0 {
		o.Timeout = 10 * time.Minute
	}
}

// ReceiverMetrics is the JSON response from the receiver's /metrics endpoint.
type ReceiverMetrics struct {
	LinesReceived    int64    `json:"lines_received"`
	CutLines         int64    `json:"cut_lines,omitempty"`
	BytesReceived    int64    `json:"bytes_received"`
	Done             bool     `json:"done"`
	FirstReceivedNs  int64    `json:"first_received_ns"`
	LastReceivedNs   int64    `json:"last_received_ns"`
	Passed           *bool    `json:"passed,omitempty"`
	Errors           []string `json:"errors,omitempty"`
	UniqueLines      int64    `json:"unique_lines,omitempty"`
	Duplicates       int64    `json:"duplicates,omitempty"`
	MalformedLines   int64    `json:"malformed_lines,omitempty"`
	InvalidJSONLines int64    `json:"invalid_json_lines,omitempty"`
	LatencyP50Ms     float64  `json:"latency_p50_ms,omitempty"`
	LatencyP95Ms     float64  `json:"latency_p95_ms,omitempty"`
	LatencyP99Ms     float64  `json:"latency_p99_ms,omitempty"`
}

// GeneratorResult is the JSON output from the generator container.
type GeneratorResult struct {
	LinesSent   int64 `json:"lines_sent"`
	BytesSent   int64 `json:"bytes_sent"`
	DurationMs  int64 `json:"duration_ms"`
	FirstSentNs int64 `json:"first_sent_ns"`
	LastSentNs  int64 `json:"last_sent_ns"`
}

// Runner executes a single test case against a single subject.
type Runner struct {
	// ctx is cancelled only by SIGINT/SIGTERM — it never carries a
	// deadline — so context.Canceled always means "user interrupt".
	ctx   context.Context
	opts  Options
	store *results.Store

	// runCPULimit and runMemLimit are the subject's cgroup ceilings for the
	// CURRENT run: the case's own pin when it sets one, otherwise the CLI flag.
	// Resolved once at the top of Run and read everywhere — compose config,
	// console output, and the persisted result — so those three cannot
	// disagree. They did: the compose file honoured a case pin while the saved
	// result recorded the empty CLI flag, so a run under a 2-core/512MB ceiling
	// was filed as unrestricted, which is worse than unrecorded because it
	// looks recorded.
	//
	// A Runner is reused across (case, subject) pairs, so Run assigns BOTH
	// unconditionally on entry — never conditionally, or one case's pin leaks
	// into the next. Safe without a lock: Run is the only exported method and
	// cmd/harness calls it sequentially.
	runCPULimit string
	runMemLimit string
	// subjectDataHost is the current run's folder under --subject-data, or empty; the hardware
	// block of the saved row describes the disk under it. Run clears it on entry.
	subjectDataHost string
}

// hardwareID returns the BENCH_HARDWARE env var or "custom" when unset.
// Used to tag each RunResult and pick the results/<hardware>/ subtree so
// PipeBench can group results by machine class.
func hardwareID() string {
	if h := os.Getenv("BENCH_HARDWARE"); h != "" {
		return h
	}
	return "custom"
}

// New creates a Runner. ctx should be cancelled on SIGINT/SIGTERM so
// in-flight waits unwind through their error paths and deferred teardown
// still runs; nil means "never interrupted".
func New(ctx context.Context, opts Options) *Runner {
	if ctx == nil {
		ctx = context.Background()
	}
	opts.applyDefaults()
	return &Runner{
		ctx:   ctx,
		opts:  opts,
		store: results.NewStore(opts.ResultsDir),
	}
}

// applySubjectOverrides returns the subject with the CLI image/version
// overrides applied. Each override is independent: an empty value leaves the
// registry default in place, so callers can override the image, the version,
// both, or neither.
func (r *Runner) applySubjectOverrides(subject config.Subject) config.Subject {
	if r.opts.SubjectImage != "" {
		subject = subject.WithImage(r.opts.SubjectImage)
	}
	if r.opts.SubjectVersion != "" {
		subject = subject.WithVersion(r.opts.SubjectVersion)
	}
	return subject
}

// resolveValues runs each tc.Resolve entry and expands `${NAME}` in every
// endpoint command and env value. It mutates tc, so it must run before any
// driver reads the endpoints — i.e. before Run dispatches on tc.Type.
//
// A failure here aborts the run. The alternative — leaving the placeholder
// literal or expanding it to "" — would let the case proceed and report a
// verdict on a command that is not the one it meant to run.
func (r *Runner) resolveValues(tc *config.TestCase, subject config.Subject) error {
	if len(tc.Resolve) == 0 {
		return nil
	}

	subject = r.applySubjectOverrides(subject)

	// A resolve step is a `docker run` on an image that may not be on the host
	// yet, so the wall has to cover a cold pull, not just the command — a fixed
	// minute fails the whole case on a first-run pull that was going to
	// succeed. Reuse the run timeout: it is the budget the operator already
	// sized for this run, and r.ctx still cancels immediately on SIGINT.
	resolveTimeout := r.opts.Timeout
	if resolveTimeout <= 0 {
		resolveTimeout = 10 * time.Minute
	}

	for _, rv := range tc.Resolve {
		image := rv.Image
		if image == "subject" {
			image = subject.Image
			if subject.Version != "" {
				image += ":" + subject.Version
			}
		}

		ctx, cancel := context.WithTimeout(r.ctx, resolveTimeout)
		args := append([]string{"run", "--rm", "--entrypoint", rv.Command[0], image}, rv.Command[1:]...)
		out, err := exec.CommandContext(ctx, "docker", args...).Output()
		cancel()
		if err != nil {
			stderr := ""
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				stderr = strings.TrimSpace(string(exitErr.Stderr))
			}
			return fmt.Errorf("resolve %q via %s: %w (stderr: %s)", rv.Name, image, err, stderr)
		}

		value := strings.TrimRight(string(out), "\r\n")
		if value == "" {
			return fmt.Errorf("resolve %q via %s produced no output; a case must not run on an empty value", rv.Name, image)
		}

		fmt.Printf("  resolved ${%s} from %s\n", rv.Name, image)

		placeholder := "${" + rv.Name + "}"
		for i := range tc.Endpoints {
			for j, part := range tc.Endpoints[i].Command {
				tc.Endpoints[i].Command[j] = strings.ReplaceAll(part, placeholder, value)
			}
			for k, val := range tc.Endpoints[i].Env {
				tc.Endpoints[i].Env[k] = strings.ReplaceAll(val, placeholder, value)
			}
		}
	}

	return nil
}

// resolveMounts fills tc.RunMounts from the case's mounts: block and the run's
// --mount values, before any container starts. Every run path writes its
// compose file from tc.RunMounts, so resolving here covers all of them. It
// assigns a new map rather than changing one in place, so a case shared by
// several runs never sees another run's paths.
func (r *Runner) resolveMounts(tc *config.TestCase) error {
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return fmt.Errorf("resolving case directory: %w", err)
	}
	mounts, err := tc.ResolveMounts(caseDir, r.opts.Mounts)
	if err != nil {
		return err
	}
	tc.RunMounts = mounts
	return nil
}

// Run executes the test and returns the persisted result.
func (r *Runner) Run(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	// Resolve the subject's ceilings once for this run. Unconditional: a
	// Runner is reused across cases and a stale pin must not survive.
	r.runCPULimit = subjectCPULimit(tc, r.opts.CPULimit)
	r.runMemLimit = subjectMemLimit(tc, r.opts.MemLimit)
	r.subjectDataHost = ""

	// Mounts first: a resolve step starts a container, and a case whose
	// mounts cannot be resolved must fail before any container starts. Mount
	// names come from --mount only, never from a resolve step, so nothing
	// here depends on resolveValues.
	if err := r.resolveMounts(tc); err != nil {
		return results.RunResult{}, err
	}
	if err := r.resolveValues(tc, subject); err != nil {
		return results.RunResult{}, err
	}
	if tc.Type == "persistence_correctness" {
		return r.runPersistenceCorrectness(tc, subject)
	}
	if tc.Type == "persistence_restart_correctness" {
		return r.runPersistenceShutdownCorrectness(tc, subject, false)
	}
	if tc.Type == "persistence_crash_correctness" {
		return r.runPersistenceShutdownCorrectness(tc, subject, true)
	}
	if tc.Type == "persistence_file_restart_correctness" {
		return r.runPersistenceFileRestartCorrectness(tc, subject)
	}
	// Disk pressure: the subject gets a small size-limited storage volume
	// (subject_disk tmpfs) and the receiver stays down while the generator
	// pushes far more data than the volume holds. The subject must apply
	// backpressure (slow ingestion) instead of filling the disk and crashing;
	// once the receiver comes up, everything accepted must be delivered.
	if tc.Type == "disk_pressure_correctness" {
		return r.runDiskPressureCorrectness(tc, subject)
	}
	// Kafka crash/restart correctness reuses the shutdown flow: produce to
	// the broker while the receiver is down (the subject consumes from Kafka
	// and buffers to its crash-resistant queue), kill/stop the subject, bring
	// the receiver up, restart the subject, and verify every record is
	// delivered. Restart = SIGTERM (graceful), crash = SIGKILL.
	if tc.Type == "kafka_restart_correctness" {
		return r.runPersistenceShutdownCorrectness(tc, subject, false)
	}
	if tc.Type == "kafka_crash_correctness" {
		return r.runPersistenceShutdownCorrectness(tc, subject, true)
	}
	// Kafka in-flight crash: receiver stays UP and records flow to it; the
	// subject is SIGKILLed mid-delivery to exercise the at-least-once
	// over-delivery window (delivered-but-uncommitted records re-delivered on
	// restart). Verifies no loss; reports duplicates.
	if tc.Type == "kafka_inflight_crash_correctness" {
		return r.runKafkaInflightCrash(tc, subject)
	}
	// Object-storage in-flight crash: same receiver-up mid-delivery flow as the
	// kafka in-flight crash, for a poll-mode source (S3/Azure bucket). The
	// bucket is the durable store, decoupled from the subject, so the generator
	// keeps uploading across the SIGKILL+restart. Verifies no loss; duplicates
	// (crash-resistance replay + cursor re-list) are reported, not failed.
	if tc.Type == "persistence_inflight_crash_correctness" {
		return r.runInflightCrashCorrectness(tc, subject)
	}
	// Kafka offset-commit restart: receiver stays UP, ALL records are
	// delivered cleanly, then the subject is restarted gracefully. A
	// consumer whose offset commits actually persist resumes from the
	// committed offsets and re-delivers (close to) nothing. Verifies no
	// loss AND bounded over-delivery — the inverse of the in-flight crash
	// case, which tolerates unlimited duplicates and is therefore blind to
	// a subject whose acknowledgments never reach the broker at all.
	if tc.Type == "kafka_offset_commit_restart" {
		return r.runKafkaOffsetCommitRestart(tc, subject)
	}
	// Kafka cert rotation: an mTLS broker whose server leaf is re-signed (same
	// CA) and reloaded mid-delivery; the subject's consumer must reconnect over
	// TLS and continue with no loss (over-delivery from the reconnect allowed).
	if tc.Type == "kafka_cert_rotation_correctness" {
		return r.runKafkaCertRotation(tc, subject)
	}
	// Syslog TLS Vault cert rotation: a syslog device whose TLS server cert is
	// sourced from HashiCorp Vault. Mid-run the cert is rotated to an untrusted
	// leaf (generator TLS must fail) then restored (director must recover).
	if tc.Type == "syslog_tls_vault_cert_rotation_correctness" {
		return r.runSyslogVaultCertRotation(tc, subject)
	}
	// Director↔agent TLS cert rotation: the director deploys an agent that
	// streams back over its proxy_tls listener; mid-run the director's serving
	// cert/CA is rotated on disk and the director is bounced so the enrolled
	// agent must re-handshake and reconnect. Subject-driven (no generator).
	if tc.IsDirectorAgentRotationType() {
		return r.runDirectorAgentCertRotation(tc, subject)
	}
	// Director↔agent ACL (allowed_ips) hot-reload rotation: an agent container
	// streams into the director; mid-run the harness rewrites the director's
	// mounted config (swapping acl.allowed_ips) and the director's own refreshACL
	// picks it up within acl.update_interval — NO restart. Verifies delivery
	// starts (recover) or stops (revoke) as the live allowlist changes.
	if tc.IsDirectorAgentACLRotationType() {
		return r.runDirectorAgentACLRotation(tc, subject)
	}
	if tc.IsDirectorClusterType() {
		return r.runDirectorClusterCorrectness(tc, subject)
	}
	if tc.IsClusterScenarioType() {
		return r.runClusterScenario(tc, subject)
	}
	// Replicas of one serverless director that share their state through a
	// store (Azurite): crashes, stops and outages, and the recovery after them.
	if tc.IsDirectorSharedStateType() {
		return r.runDirectorSharedStateCorrectness(tc, subject)
	}
	if tc.IsFleetAutomationType() {
		return r.runFleetAutomationCorrectness(tc, subject)
	}
	if tc.IsCCFType() {
		return r.runCCFCorrectness(tc, subject)
	}
	if tc.IsHTTPSourceType() {
		return r.runHTTPSourceCorrectness(tc, subject)
	}
	if tc.IsClickHouseTargetType() {
		return r.runClickHouseTargetCorrectness(tc, subject)
	}
	if tc.IsMQTTTargetType() {
		return r.runMQTTTargetCorrectness(tc, subject)
	}
	if tc.IsRedisSourceType() {
		return r.runRedisSourceCorrectness(tc, subject)
	}
	if tc.IsHTTPVaultRotationType() {
		return r.runHTTPVaultCertRotation(tc, subject)
	}
	if tc.IsEndpointSourceType() {
		return r.runEndpointSourceCorrectness(tc, subject)
	}

	configName := r.opts.ConfigName

	// Resolve subject image/version overrides (empty = registry default)
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	// Locate subject config file — must be absolute for Docker bind mounts.
	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	// Create temp dir for compose file + raw metrics
	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	// MkdirTemp creates mode 0700, but containers with hardened images
	// (e.g. bench-collector runs as a non-root uid) bind-mount this dir
	// and need to write into it. Widen permissions so any uid can write.
	if err := os.Chmod(tmpDir, 0o777); err != nil {
		return results.RunResult{}, fmt.Errorf("chmod tmpdir: %w", err)
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	// Resolve extra env from named configuration
	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	// Capability guard: a case's `requires:` lists the capabilities every
	// subject must declare. Failing fast beats starting a run that silently
	// produces zero ingest.
	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	// TLS prep: when any generator opts into TLS, generate a self-signed
	// CA + leaf cert set into <tmpDir>/certs and pass the path down to
	// the orchestrator so it's bind-mounted into both the subject and the
	// generator container(s). Subjects that don't declare tls_tcp in
	// their Capabilities cause the case to fail fast (cleaner than
	// starting and silently producing zero ingest).
	tlsCertsHost := ""
	kafkaTLS := tc.Kafka != nil && tc.Kafka.UsesTLS()
	if tlsRequested(tc) || kafkaTLS {
		// The tls_tcp capability gates the TCP-listener TLS path only; Kafka
		// broker TLS is handled by the broker + client libraries and needs no
		// subject capability.
		if tlsRequested(tc) && !subject.HasCapability("tls_tcp") {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare TLS support (capability \"tls_tcp\")", subject.Name)
		}
		serverHosts := []string{"subject", "localhost"}
		if kafkaTLS {
			// The broker cert must be valid for the hostname clients dial.
			serverHosts = append(serverHosts, "redpanda")
		}
		certsDir := filepath.Join(tmpDir, "certs")
		path, err := orchestrator.GenerateTLSCerts(certsDir, serverHosts)
		if err != nil {
			return results.RunResult{}, fmt.Errorf("generating TLS certs: %w", err)
		}
		tlsCertsHost = path
	}

	// CaseDir must be absolute: the orchestrator turns it into a host bind
	// mount for sample_file replay, and Docker resolves relative bind paths
	// against the compose file's directory (the temp dir), not our cwd.
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}

	// A latency case's subject keeps its data in a folder of the run under --subject-data, on the
	// disk being measured, and the harness measures that disk first
	subjectDataHost, subjectDataDst, err := prepareSubjectData(r.opts.SubjectData, tc.Name, subject.Name, time.Now())
	if err != nil {
		return results.RunResult{}, err
	}
	r.subjectDataHost = subjectDataHost
	if subjectDataHost != "" && !r.opts.NoCleanup {
		defer removeSubjectData(r.opts.GeneratorImage, subjectDataHost)
	}
	var diskBaseline map[string]any
	if tc.Latency != nil && tc.Latency.DiskBaseline {
		if subjectDataHost == "" {
			fmt.Println("  latency: no --subject-data, so the run measures no disk baseline")
		} else {
			fmt.Printf("  measuring the disk under %s…\n", subjectDataHost)
			if diskBaseline, err = runDiskBaseline(r.ctx, r.opts.GeneratorImage, subjectDataHost); err != nil {
				fmt.Fprintf(os.Stderr, "  warning: disk baseline: %v\n", err)
			}
		}
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		SubjectDataHost:  subjectDataHost,
		SubjectDataDst:   subjectDataDst,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		VerifierImage:    r.opts.VerifierImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
		TLSCertsHost:     tlsCertsHost,
	}

	cr, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}
	var orch orchestrator.Orchestrator = cr

	// Force cleanup any leftover containers from previous runs to prevent
	// name collisions when running multiple subjects sequentially.
	cleanupContainers := []string{
		"bench-generator", "bench-receiver", "bench-collector",
		"bench-subject-" + subject.Name,
		"bench-localstack", "bench-azurite", "bench-azure-init",
	}
	// Supporting-service containers have fixed names too; a crashed prior run
	// belongs to a different compose project, so Down() won't remove them and
	// the new run would collide on the name.
	if tc.UsesKafka() {
		cleanupContainers = append(cleanupContainers, "bench-redpanda", "bench-redpanda-init")
	}
	if tc.UsesVault() {
		cleanupContainers = append(cleanupContainers, "bench-vault", "bench-vault-init")
	}
	// Plural-mode containers (bench-generator-<id>, bench-receiver-<id>)
	// need cleanup too, otherwise a re-run of the same case can collide.
	cleanupContainers = append(cleanupContainers, cr.GeneratorContainers()...)
	for _, name := range cr.ReceiverMetricsPorts() {
		_ = name // ports, not names; container cleanup happens via Down() + explicit list below
	}
	if tc.MultiReceiver() {
		for _, rc := range tc.Receivers {
			cleanupContainers = append(cleanupContainers, "bench-receiver-"+rc.ID)
		}
	}
	for _, c := range cleanupContainers {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	// Hard wall on total runtime. applyDefaults() guarantees Timeout > 0.
	// In generator mode WaitForGeneratorExit is already capped by Timeout;
	// the generator-less path and the drain loops below have no send phase
	// to bound them, so clamp their waits/deadlines to this so a run never
	// overruns Options.Timeout.
	runDeadline := startTime.Add(r.opts.Timeout)

	fmt.Println("  starting containers…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting infrastructure: %w", err)
	}

	// Teardown on exit (unless --no-cleanup)
	cleanup := func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}
	defer cleanup()

	// A latency case with stages reads the director's stage times while the load runs
	var sampler *stageSampler
	var stageReadings []stageReading
	if tc.Latency != nil && tc.Latency.Stages {
		if subject.Name == "vmetric" {
			sampler = startStageSampler(r.ctx, orch.SubjectContainer(), tc.Latency.StageIntervalOrDefault())
			defer sampler.finish(r.ctx)
		} else {
			fmt.Printf("  latency: %s has no stage times to read\n", subject.Name)
		}
	}

	// Wait for the generator to finish (duration + warmup + buffer)
	duration := tc.DurationOrDefault(2 * time.Minute)
	warmup := tc.WarmupOrDefault(10 * time.Second)
	if tc.HasGenerator() {
		genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)

		fmt.Printf("  waiting for generator (up to %s)…\n", genTimeout)
		if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
			if errors.Is(err, context.Canceled) {
				// A user interrupt must never be misread as an expected
				// negative-test outcome — abort the run instead.
				return results.RunResult{}, err
			}
			if tc.Correctness.ExpectFailure {
				// A negative test EXPECTS the data path to fail — e.g. the
				// generator gets 401s because auth correctly rejects a wrong
				// credential — so a non-zero generator exit is not fatal here.
				// Proceed to the expect_failure verdict, which asserts that
				// (almost) nothing was delivered to the receiver.
				fmt.Printf("  (generator exited non-zero — expected for expect_failure: %v)\n", err)
			} else {
				return results.RunResult{}, fmt.Errorf("waiting for generator: %w", err)
			}
		}
	} else {
		// No generator: the subject drives data on its own (e.g. an agentless
		// deploy that collects from an endpoint and forwards to the receiver).
		// There's no send phase to wait on — give the subject a brief head start,
		// then fall through to the receiver-drain loop, which waits for data to
		// arrive and stabilize (bounded by correctness.drain_seconds).
		headStart := warmup
		if rem := time.Until(runDeadline); rem < headStart {
			headStart = rem
		}
		fmt.Printf("  no generator — letting the subject run (head start %s)…\n", headStart)
		if err := sleepCtx(r.ctx, headStart); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if sampler != nil {
		stageReadings = sampler.finish(r.ctx)
	}
	var latencyResult map[string]any

	// The verifier path replaces the receiver entirely: the subject's sink is
	// S3, nothing listens on TCP, and the s3 receiver's destructive drain would
	// corrupt the verifier's read. Verifier cases skip the receiver drain loop
	// and read the DuckDB verdict instead.
	var recvMetrics ReceiverMetrics
	var perReceiver []PerReceiverMetrics
	if tc.UsesVerifier() {
		recvMetrics, err = r.runVerifier(orch, tc, tmpDir, runDeadline)
		if err != nil {
			return results.RunResult{}, err
		}
	} else {
		metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
		if err != nil {
			return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
		}
		defer stopPortFwd()

		if tc.IsPerformanceType() && r.opts.Drain > 0 {
			// Diagnostic drain mode: poll the receiver until it goes idle (or the
			// configured ceiling fires). Same pattern as the correctness path
			// below, but bounded by --drain.
			fmt.Printf("  drain mode: waiting up to %s for receiver to go idle…\n", r.opts.Drain)
			const drainPoll = 5 * time.Second
			const quietPolls = 6 // 30s stable window
			ports := orch.ReceiverMetricsPorts()
			drainDeadline := time.Now().Add(r.opts.Drain)
			if drainDeadline.After(runDeadline) {
				drainDeadline = runDeadline
			}
			var drainStable int
			var drainLast int64
			drainStart := time.Now()
			for time.Now().Before(drainDeadline) {
				if err := sleepCtx(r.ctx, drainPoll); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}
				var totalLines int64
				if tc.MultiReceiver() {
					agg, _, qerr := r.aggregateReceivers(ports, 10*time.Second)
					if qerr != nil {
						continue
					}
					totalLines = agg.LinesReceived
				} else {
					rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
					if qerr != nil {
						continue
					}
					totalLines = rm.LinesReceived
				}
				fmt.Printf("    received: %s lines\n", formatCount(totalLines))
				if totalLines == drainLast && totalLines > 0 {
					drainStable++
					if drainStable >= quietPolls {
						fmt.Printf("    receiver stable — drain complete after %s\n", time.Since(drainStart).Round(time.Second))
						break
					}
				} else {
					drainStable = 0
				}
				drainLast = totalLines
			}
		} else if tc.IsPerformanceType() {
			drainGrace := tc.DrainGraceOrDefault(5 * time.Second)
			if rem := time.Until(runDeadline); rem < drainGrace {
				drainGrace = rem
			}
			if drainGrace > 0 {
				fmt.Printf("  waiting post-send receive grace (%s)…\n", drainGrace)
				if err := sleepCtx(r.ctx, drainGrace); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}
			}
		} else {
			// Correctness tests need completeness rather than a fixed SLA window:
			// wait until the receiver stops moving or the bounded drain timeout hits.
			// In drain-aware mode (correctness.drain_seconds set) the timeout
			// follows the case; otherwise the default 2-minute ceiling applies.
			fmt.Println("  waiting for receiver to drain…")
			const drainPoll = 5 * time.Second
			drainTimeout := 2 * time.Minute
			if tc.Correctness.DrainSeconds > 0 {
				drainTimeout = time.Duration(tc.Correctness.DrainSeconds) * time.Second
			}
			quietWindow := parseDurationOr(tc.Correctness.DrainQuietWindow, 0)
			// Convert quietWindow into a poll count (default behaviour:
			// 12 stable polls of 5s = 60s, same as before).
			quietPolls := 12
			if quietWindow > 0 {
				quietPolls = max(int(quietWindow/drainPoll), 1)
			}
			ports := orch.ReceiverMetricsPorts()
			drainDeadline := time.Now().Add(drainTimeout)
			if drainDeadline.After(runDeadline) {
				drainDeadline = runDeadline
			}
			var drainStable int
			var drainLast int64
			for time.Now().Before(drainDeadline) {
				if err := sleepCtx(r.ctx, drainPoll); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}
				var totalLines int64
				if tc.MultiReceiver() {
					agg, _, qerr := r.aggregateReceivers(ports, 10*time.Second)
					if qerr != nil {
						continue
					}
					totalLines = agg.LinesReceived
				} else {
					rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
					if qerr != nil {
						continue
					}
					totalLines = rm.LinesReceived
				}
				fmt.Printf("    received: %s lines\n", formatCount(totalLines))
				if totalLines == drainLast && totalLines > 0 {
					drainStable++
					if drainStable >= quietPolls {
						fmt.Println("    receiver stable — drain complete")
						break
					}
				} else {
					drainStable = 0
				}
				drainLast = totalLines
			}
		}

		// Fetch final metrics from receiver(s).
		if tc.MultiReceiver() {
			ports := orch.ReceiverMetricsPorts()
			recvMetrics, perReceiver, err = r.aggregateReceivers(ports, 30*time.Second)
			if err != nil {
				return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
			}
		} else {
			recvMetrics, err = r.queryReceiverMetrics(metricsPort, 30*time.Second)
			if err != nil {
				return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
			}
			// Each latency step's end-to-end latency, while the receiver still runs
			if tc.Latency != nil {
				latencyResult = collectLatency(r.ctx, orch.GeneratorStdout(), metricsPort, stageReadings, diskBaseline, sampler)
			}
		}
	}

	elapsed := time.Since(startTime).Seconds()

	// The result cutoff has been captured. Stop the subject now as cleanup;
	// lines flushed during this SIGTERM grace are intentionally outside the
	// scored performance window. A failure here (e.g. stop timeout) must not
	// discard the metrics already collected — the deferred Down() will force
	// teardown regardless. Warn and continue, like the collector stop below.
	fmt.Println("  stopping subject (SIGTERM, 5s grace)…")
	if err := orch.StopServices(5*time.Second, "subject"); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: stopping subject: %v\n", err)
	}

	// Copy the metrics CSV first (collector writes rows incrementally),
	// then stop the collector.
	metricsCSVSrc := filepath.Join(tmpDir, "metrics.csv")
	fmt.Println("  collecting metrics…")
	if err := orch.CopyMetricsCSV(metricsCSVSrc); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: metrics CSV not available: %v\n", err)
		metricsCSVSrc = ""
	}

	fmt.Println("  stopping collector…")
	if err := orch.StopCollector(); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: stopping collector: %v\n", err)
	}

	// Parse generator output for lines_in / bytes_in. In multi-generator
	// mode this sums every generator's stdout JSON blob.
	genStats := r.aggregateGenerators(orch)

	// Get system info (CPU cores, memory)
	sysCPUs, sysMemMB := getSystemInfo()

	// Compute the active benchmark window. Startup/warmup is excluded, while
	// send back-pressure and in-grace receiver drain are included.
	sendDuration := elapsed
	if genStats.DurationMs > 0 {
		sendDuration = float64(genStats.DurationMs) / 1000.0
	}
	activeStartNs, activeEndNs, rateDuration := benchmarkWindow(genStats, recvMetrics, sendDuration)

	// In drain mode, EPS reflects the receiver's actual active window so the
	// number is "lines delivered / time the subject was actively delivering"
	// rather than "lines delivered / send window" — that lets us tell apart
	// real loss (subject dropped data) from queue tail (subject still
	// forwarding when the fixed grace expired).
	if r.opts.Drain > 0 && recvMetrics.LastReceivedNs > recvMetrics.FirstReceivedNs {
		rateDuration = float64(recvMetrics.LastReceivedNs-recvMetrics.FirstReceivedNs) / 1e9
	}

	// Aggregate resource metrics over the active work window so averages are
	// not diluted by cold start or post-cutoff idle samples.
	var metrics results.AggregatedMetrics
	if metricsCSVSrc != "" {
		if activeStartNs > 0 && activeEndNs > activeStartNs {
			metrics, _ = results.AggregateAllMetricsFromCSVWindow(metricsCSVSrc, activeStartNs, activeEndNs)
			if metrics.Samples == 0 {
				metrics, _ = results.AggregateAllMetricsFromCSV(metricsCSVSrc)
			}
		} else {
			metrics, _ = results.AggregateAllMetricsFromCSV(metricsCSVSrc)
		}
	}
	// For blackhole / discard-target tests, the receiver never gets any
	// data (by design) — reporting throughput as lines_out/duration would
	// always be 0. Fall back to the generator's send rate (lines_in/duration)
	// so the reported number reflects how fast the subject can accept
	// input, which is what the test actually measures. Loss percentage
	// stays based on lines_out vs lines_in, which is still correct
	// (100% for blackhole — nothing comes out, by design).
	//
	// Gated on the case name containing "blackhole" so a real failure on a
	// regular performance test (subject crashed, wire-format mismatch,
	// receiver got 0 lines) doesn't silently report the generator's send
	// rate as throughput — it should report 0 EPS so the summary row
	// matches reality.
	isBlackholeCase := strings.Contains(tc.Name, "blackhole")
	linesForRate := recvMetrics.LinesReceived
	if isBlackholeCase && linesForRate == 0 && genStats.LinesSent > 0 {
		linesForRate = genStats.LinesSent
	}
	linesPerSec := 0.0
	if rateDuration > 0 {
		linesPerSec = float64(linesForRate) / rateDuration
	}
	// expected_multiplier scales the generator total for fan-out cases:
	// with M receivers each seeing every record, the expected receiver
	// total is lines_in * M. Defaults to 1 (no fan-out) so existing
	// math is unchanged.
	expectedMul := max(tc.Correctness.ExpectedMultiplier, 1)
	expectedOut := genStats.LinesSent * int64(expectedMul)
	lossPct := 0.0
	if expectedOut > 0 {
		lossPct = 100.0 * (1.0 - float64(recvMetrics.LinesReceived)/float64(expectedOut))
		if lossPct < 0 {
			lossPct = 0
		}
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     rateDuration,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         genStats.LinesSent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     linesPerSec,
		LossPercent:     lossPct,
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
		LatencyP50Ms:    recvMetrics.LatencyP50Ms,
		LatencyP95Ms:    recvMetrics.LatencyP95Ms,
		LatencyP99Ms:    recvMetrics.LatencyP99Ms,
		Passed:          recvMetrics.Passed,
		Latency:         latencyResult,
	}
	if recvMetrics.Passed != nil && !*recvMetrics.Passed {
		result.FailReason = strings.Join(recvMetrics.Errors, "; ")
	}

	// A performance test that delivered zero records while the generator
	// successfully sent some is a catastrophic failure (subject crashed,
	// wire-format mismatch, target endpoint wrong, …) — not a healthy
	// 0-EPS run. Mark it FAIL so the summary status row doesn't claim
	// OK on a 100%-loss outcome. Blackhole cases are excluded — 100%
	// loss is the designed behavior there.
	if tc.IsPerformanceType() && !isBlackholeCase &&
		recvMetrics.LinesReceived == 0 && genStats.LinesSent > 0 {
		f := false
		result.Passed = &f
		if result.FailReason == "" {
			result.FailReason = "100% loss: subject delivered zero lines (likely crashed or rejected all input — check container logs)"
		}
	}

	// Per-receiver counts are persisted onto the result for multi-receiver
	// runs (Feature C / E) so the UI and load-balance validator can see
	// each sink. Empty for singular-receiver cases.
	if len(perReceiver) > 0 {
		pr := make(map[string]int64, len(perReceiver))
		for _, m := range perReceiver {
			pr[m.ID] = m.LinesReceived
		}
		result.PerReceiver = pr
	}

	// For type: correctness, the loss budget (expected_loss_pct) and the
	// over-delivery check are authoritative. AND them with the receiver's
	// verdict — receiver Passed=nil means "no opinion" and doesn't veto.
	// Previously this block was gated on result.Passed == nil, which meant
	// validate_dedup runs with zero received lines reported PASSED: the
	// dedup check trivially passes over an empty set, so the receiver set
	// Passed=true and the loss check below was skipped entirely.
	if tc.IsCorrectnessType() && tc.Correctness.ExpectFailure {
		// NEGATIVE test: the data path is supposed to be blocked (e.g. a client
		// with the wrong basic-auth password must be 401'd by a Vault-sourced
		// HTTP device). Pass iff the receiver saw at most the allowed number of
		// lines; if records got through, the control under test was bypassed.
		cap := tc.Correctness.ExpectFailureMaxReceived
		blocked := recvMetrics.LinesReceived <= cap
		result.Passed = &blocked
		if blocked {
			result.FailReason = ""
			fmt.Printf("  expect_failure: data path blocked as required — receiver saw %s line(s) (<= %s) ✓\n",
				formatCount(recvMetrics.LinesReceived), formatCount(cap))
		} else {
			result.FailReason = fmt.Sprintf(
				"expect_failure: data path was NOT blocked — receiver observed %s line(s) (> %s); "+
					"the control under test (e.g. auth) appears bypassed",
				formatCount(recvMetrics.LinesReceived), formatCount(cap),
			)
		}
	} else if tc.IsCorrectnessType() && !tc.HasGenerator() {
		// No generator: there's no expected line count to derive loss or
		// over-delivery from, so those guards don't apply. Success = the subject
		// delivered at least MinReceived records to the receiver (default 1) and
		// the receiver didn't flag a content failure (JSON/dedup/etc.).
		minRecv := tc.Correctness.MinReceived
		if minRecv <= 0 {
			minRecv = 1
		}
		recvOK := result.Passed == nil || *result.Passed
		gotEnough := recvMetrics.LinesReceived >= minRecv
		var failReasons []string
		if result.FailReason != "" {
			failReasons = append(failReasons, result.FailReason)
		}
		if !gotEnough {
			failReasons = append(failReasons, fmt.Sprintf(
				"expected >= %s received records, got %s",
				formatCount(minRecv), formatCount(recvMetrics.LinesReceived),
			))
		}
		passed := gotEnough && recvOK
		result.Passed = &passed
		if passed {
			result.FailReason = ""
		} else {
			result.FailReason = strings.Join(failReasons, "; ")
		}
	} else if tc.IsCorrectnessType() && !tc.UsesVerifier() {
		// Verifier cases are excluded: the DuckDB verifier is the correctness
		// oracle and already encoded the verdict (loss, duplicates, NULLs, and
		// its own over-delivery policy) into recvMetrics.Passed/.Errors above.
		// Re-deriving pass/fail from line-count loss + a strict over-delivery
		// cap here would wrongly flip a valid allow_overdelivery verifier pass.
		lossOK := lossPct <= tc.Correctness.ExpectedLossPct
		// Over-delivery policy, in precedence order:
		//   - allow_overdelivery: the source is at-least-once by design (e.g. the
		//     list-poll since-cursor re-lists the tip object every idle cycle), so
		//     any over-delivery is accepted; only loss fails. This mirrors the
		//     carve-out the in-flight-crash / restart handlers already apply.
		//   - kafka: consumption is at-least-once — the consumer may re-deliver a
		//     fetch batch on its initial group join / rebalance, so allow bounded
		//     over-delivery (Correctness.MaxOverDeliveryPct, default 0 = exact).
		//   - otherwise: strict exact count.
		overCap := expectedOut
		if tc.IsKafkaType() {
			overCap += int64(float64(expectedOut) * tc.Correctness.MaxOverDeliveryPct / 100.0)
		}
		overOK := tc.Correctness.AllowOverDelivery || recvMetrics.LinesReceived <= overCap
		recvOK := result.Passed == nil || *result.Passed

		var failReasons []string
		if result.FailReason != "" {
			failReasons = append(failReasons, result.FailReason)
		}
		if !lossOK {
			failReasons = append(failReasons, fmt.Sprintf(
				"expected loss <= %.2f%%, got %.2f%%",
				tc.Correctness.ExpectedLossPct, lossPct,
			))
		}
		if !overOK {
			extra := recvMetrics.LinesReceived - expectedOut
			failReasons = append(failReasons, fmt.Sprintf(
				"over-delivery: received %s lines but only %s were expected (%s extra/duplicate lines)",
				formatCount(recvMetrics.LinesReceived), formatCount(expectedOut), formatCount(extra),
			))
		}

		passed := lossOK && overOK && recvOK
		result.Passed = &passed
		if passed {
			result.FailReason = ""
		} else {
			result.FailReason = strings.Join(failReasons, "; ")
		}
	}

	applyMaxReceived(tc, recvMetrics.LinesReceived, &result)

	// Optional load-balance fairness check (Feature E). Disabled cases
	// return Passed=true and the result has no LoadBalance key.
	if tc.Correctness.LoadBalance.Enabled() && len(perReceiver) > 0 {
		lb := applyLoadBalance(tc.Correctness.LoadBalance, perReceiver)
		result.LoadBalance = map[string]any{
			"min_share_ratio_observed": lb.MinShareRatioObserved,
			"min_share_ratio_required": lb.MinShareRatioRequired,
			"pass":                     lb.Passed,
			"per_receiver_counts":      lb.PerReceiverCounts,
		}
		if !lb.Passed {
			merged := false
			if result.Passed != nil && !*result.Passed {
				result.FailReason = result.FailReason + "; " + lb.FailureReason
				merged = true
			}
			if !merged {
				f := false
				result.Passed = &f
				result.FailReason = lb.FailureReason
			}
		}
	}

	// Optional rate-ceiling check (Feature D). Pulls per-record arrival
	// timestamps from each receiver and slides a window across them. The
	// timestamps endpoint is only populated when the case enables
	// rate_ceiling, so the overhead is opt-in.
	if tc.Correctness.RateCeiling.Enabled() {
		ports := orch.ReceiverMetricsPorts()
		// Merge timestamps from every receiver — multi-receiver fan-out
		// or LB cases see the rate ceiling on the combined stream.
		var all []int64
		for _, port := range ports {
			ts, terr := r.receiverTimestamps(port, 30*time.Second)
			if terr != nil {
				fmt.Fprintf(os.Stderr, "  warning: arrival_times unavailable on port %d: %v\n", port, terr)
				continue
			}
			all = append(all, ts...)
		}
		rw := applyRateCeiling(tc.Correctness.RateCeiling, all)
		result.RateWindow = map[string]any{
			"max_observed_eps":   rw.MaxObservedEPS,
			"overshoot_count":    rw.OvershootCount,
			"first_overshoot_ns": rw.FirstOvershootStartNs,
			"pass":               rw.Passed,
		}
		if !rw.Passed {
			merged := false
			if result.Passed != nil && !*result.Passed {
				result.FailReason = result.FailReason + "; " + rw.FailureReason
				merged = true
			}
			if !merged {
				f := false
				result.Passed = &f
				result.FailReason = rw.FailureReason
			}
		}
	}

	if r.opts.Drain > 0 {
		// Drain mode is for local diagnosis only — do not overwrite the
		// canonical results file the web UI consumes.
		fmt.Println("  done. (drain mode — result not persisted)")
	} else {
		dir, err := r.saveResult(result, metricsCSVSrc)
		if err != nil {
			return result, fmt.Errorf("saving results: %w", err)
		}
		fmt.Printf("  done. results → %s\n", dir)
	}
	fmt.Printf("  throughput: %s lines/s\n", formatCount(int64(linesPerSec)))
	fmt.Printf("  lines in: %s  lines out: %s  loss: %.2f%%\n",
		formatCount(genStats.LinesSent), formatCount(recvMetrics.LinesReceived), lossPct)
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	if metrics.DiskRead > 0 || metrics.DiskWrite > 0 {
		fmt.Printf("  disk: read %.0f MB  write %.0f MB\n",
			float64(metrics.DiskRead)/(1024*1024), float64(metrics.DiskWrite)/(1024*1024))
	}
	if metrics.IOThroughputAvg > 0 {
		fmt.Printf("  io throughput: avg %.1f MB/s\n", metrics.IOThroughputAvg/(1024*1024))
	}
	if metrics.LoadAvg1 > 0 {
		fmt.Printf("  load avg: 1m=%.2f 5m=%.2f 15m=%.2f\n",
			metrics.LoadAvg1, metrics.LoadAvg5, metrics.LoadAvg15)
	}
	if recvMetrics.LatencyP50Ms > 0 {
		fmt.Printf("  latency: p50=%.1fms p95=%.1fms p99=%.1fms\n",
			recvMetrics.LatencyP50Ms, recvMetrics.LatencyP95Ms, recvMetrics.LatencyP99Ms)
	}
	if tc.Correctness.ValidateContent {
		fmt.Printf("  malformed lines: %s\n", formatCount(recvMetrics.MalformedLines))
	}
	if cpuLim, memLim := r.runCPULimit, r.runMemLimit; cpuLim != "" || memLim != "" {
		fmt.Printf("  subject limits: cpu=%s mem=%s\n",
			defaultVal(cpuLim, "unlimited"), defaultVal(memLim, "unlimited"))
	}
	recvWindow := 0.0
	if recvMetrics.FirstReceivedNs > 0 && recvMetrics.LastReceivedNs > recvMetrics.FirstReceivedNs {
		recvWindow = float64(recvMetrics.LastReceivedNs-recvMetrics.FirstReceivedNs) / 1e9
	}
	fmt.Printf("  system: %d CPUs, %d MB RAM  send: %.1fs  recv: %.1fs  active: %.1fs  total: %.1fs\n",
		sysCPUs, sysMemMB, sendDuration, recvWindow, rateDuration, elapsed)

	// Print the final, merged verdict — not the receiver-only verdict.
	// The block above ANDs the loss budget and over-delivery checks in;
	// printing recvMetrics.Passed here would silently disagree with what
	// got persisted to result.Passed.
	if result.Passed != nil {
		if *result.Passed {
			fmt.Println("  correctness: PASSED")
		} else {
			fmt.Println("  correctness: FAILED")
			if result.FailReason != "" {
				for e := range strings.SplitSeq(result.FailReason, "; ") {
					fmt.Printf("    - %s\n", e)
				}
			} else {
				for _, e := range recvMetrics.Errors {
					fmt.Printf("    - %s\n", e)
				}
			}
		}
	}

	// If no data was received, dump container logs to help diagnose
	if recvMetrics.LinesReceived == 0 {
		fmt.Fprintln(os.Stderr, "\n  WARNING: 0 lines received. Container logs:")
		fmt.Fprintf(os.Stderr, "\n  --- generator ---\n%s", orch.Logs("generator", 30))
		fmt.Fprintf(os.Stderr, "\n  --- subject ---\n%s", orch.Logs("subject", 30))
		fmt.Fprintf(os.Stderr, "\n  --- receiver ---\n%s", orch.Logs("receiver", 30))
	}

	return result, nil
}

// runPersistenceCorrectness tests store-and-forward: sends logs while the
// receiver is down, then starts the receiver and verifies all logs arrive.
//
// Flow:
//  1. Start subject + collector (no receiver, no generator)
//  2. Start generator — sends sequenced logs for the configured duration
//  3. Generator finishes, wait a moment for subject to persist
//  4. Start receiver
//  5. Wait for subject to forward buffered logs to receiver
//  6. Verify: all logs should arrive with 0% loss
//
// applyMaxReceived enforces the optional correctness.max_received ceiling on a
// result, independent of the verdict chain that produced it: it proves an upper
// bound (e.g. an end_date cutoff or a retry cap) was honoured. 0 = disabled. It
// is shared by the generic correctness path and the specialized runners that
// have receiver metrics, so a case cannot pass after exceeding its ceiling
// just because its type dispatches elsewhere.
func applyMaxReceived(tc *config.TestCase, linesReceived int64, result *results.RunResult) {
	if tc.Correctness.MaxReceived <= 0 || linesReceived <= tc.Correctness.MaxReceived {
		return
	}
	msg := fmt.Sprintf("max_received exceeded: expected <= %s lines, got %s",
		formatCount(tc.Correctness.MaxReceived), formatCount(linesReceived))
	if result.Passed != nil && !*result.Passed {
		result.FailReason = result.FailReason + "; " + msg
		return
	}
	f := false
	result.Passed = &f
	result.FailReason = msg
}

func (r *Runner) runPersistenceCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	// MkdirTemp creates mode 0700, but containers with hardened images
	// (e.g. bench-collector runs as a non-root uid) bind-mount this dir
	// and need to write into it. Widen permissions so any uid can write.
	if err := os.Chmod(tmpDir, 0o777); err != nil {
		return results.RunResult{}, fmt.Errorf("chmod tmpdir: %w", err)
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	// CaseDir must be absolute: the orchestrator turns it into a host bind
	// mount for sample_file replay, and Docker resolves relative bind paths
	// against the compose file's directory (the temp dir), not our cwd.
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	cr, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}
	orch := cr

	// Cleanup leftovers
	for _, c := range []string{"bench-generator", "bench-receiver", "bench-collector", "bench-subject-" + subject.Name} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()

	cleanup := func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}
	defer cleanup()

	// PHASE 1: Start subject + collector only (receiver is deliberately down)
	fmt.Println("  phase 1: starting subject (receiver is DOWN)…")
	if err := orch.UpServices("subject", "collector"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting subject: %w", err)
	}

	// PHASE 2: Start generator — sends logs to subject while receiver is down
	fmt.Println("  phase 2: sending logs (receiver still DOWN)…")
	if err := orch.UpServices("generator"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting generator: %w", err)
	}

	duration := tc.DurationOrDefault(10 * time.Second)
	warmup := tc.WarmupOrDefault(10 * time.Second)
	genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)

	fmt.Printf("  waiting for generator (up to %s)…\n", genTimeout)
	if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
		return results.RunResult{}, fmt.Errorf("waiting for generator: %w", err)
	}

	genStats := r.parseGeneratorStats(orch.GeneratorStdout())
	fmt.Printf("  generator sent %s lines\n", formatCount(genStats.LinesSent))

	// PHASE 3: Wait for subject to persist all buffered data
	fmt.Println("  phase 3: waiting for subject to persist data…")
	if err := sleepCtx(r.ctx, 10*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}

	// PHASE 4: Start receiver — subject should now forward persisted logs
	fmt.Println("  phase 4: starting receiver (subject should forward buffered logs)…")
	if err := orch.UpServices("receiver"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting receiver: %w", err)
	}

	// PHASE 5: Wait for logs to arrive
	drainTimeout := 2 * time.Minute
	fmt.Printf("  phase 5: waiting for logs to drain (up to %s)…\n", drainTimeout)

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	// Poll receiver until lines stabilize or timeout
	var lastCount int64
	stableRounds := 0
	drainDeadline := time.Now().Add(drainTimeout)
	for time.Now().Before(drainDeadline) {
		if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		rm, err := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if err != nil {
			continue
		}
		fmt.Printf("    received: %s / %s lines\n", formatCount(rm.LinesReceived), formatCount(genStats.LinesSent))
		if rm.LinesReceived == lastCount && rm.LinesReceived > 0 {
			stableRounds++
			if stableRounds >= 12 {
				fmt.Println("    receiver stable — all logs drained")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = rm.LinesReceived
	}

	// Final metrics
	recvMetrics, err := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
	}

	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	elapsed := time.Since(startTime).Seconds()

	// Compute results
	lossPct := 0.0
	if genStats.LinesSent > 0 {
		lossPct = 100.0 * (1.0 - float64(recvMetrics.LinesReceived)/float64(genStats.LinesSent))
		if lossPct < 0 {
			lossPct = 0
		}
	}

	passed := lossPct <= tc.Correctness.ExpectedLossPct
	var errors []string
	if !passed {
		errors = append(errors, fmt.Sprintf("expected loss <= %.2f%%, got %.2f%% (%s of %s lines lost)",
			tc.Correctness.ExpectedLossPct, lossPct,
			formatCount(genStats.LinesSent-recvMetrics.LinesReceived), formatCount(genStats.LinesSent)))
	}
	if recvMetrics.LinesReceived > genStats.LinesSent {
		extra := recvMetrics.LinesReceived - genStats.LinesSent
		if tc.IsKafkaType() || tc.Correctness.AllowOverDelivery {
			// At-least-once transports (Kafka, S3-via-SQS notifications, SQS,
			// Kinesis): crash/restart recovery may re-deliver records already
			// buffered. That is correct behavior — duplicates, never loss —
			// so over-delivery is informational here, not a failure.
			fmt.Printf("  note: over-delivery of %s lines (at-least-once duplicates from recovery — not a failure)\n", formatCount(extra))
		} else {
			passed = false
			errors = append(errors, fmt.Sprintf("over-delivery: received %s lines but only %s were sent (%s extra/duplicate lines)",
				formatCount(recvMetrics.LinesReceived), formatCount(genStats.LinesSent), formatCount(extra)))
		}
	}
	if tc.Correctness.ValidateDedup && recvMetrics.Duplicates > 0 {
		passed = false
		errors = append(errors, fmt.Sprintf("expected 0 duplicates, got %s",
			formatCount(recvMetrics.Duplicates)))
	}
	if tc.Correctness.ValidateContent && recvMetrics.MalformedLines > 0 {
		passed = false
		errors = append(errors, fmt.Sprintf("expected 0 malformed lines, got %s (memory corruption)",
			formatCount(recvMetrics.MalformedLines)))
	}
	if tc.Correctness.ValidateJSON && recvMetrics.InvalidJSONLines > 0 {
		passed = false
		errors = append(errors, fmt.Sprintf("expected 0 invalid-JSON lines, got %s",
			formatCount(recvMetrics.InvalidJSONLines)))
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         genStats.LinesSent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     receiveWindowRate(recvMetrics),
		LossPercent:     lossPct,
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
	}
	if !passed {
		result.FailReason = strings.Join(errors, "; ")
	}

	applyMaxReceived(tc, recvMetrics.LinesReceived, &result)

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}

	fmt.Printf("  done. results → %s\n", dir)
	fmt.Printf("  lines sent: %s  lines received: %s  loss: %.2f%%\n",
		formatCount(genStats.LinesSent), formatCount(recvMetrics.LinesReceived), lossPct)
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	if metrics.IOThroughputAvg > 0 {
		fmt.Printf("  io throughput: avg %.1f MB/s\n", metrics.IOThroughputAvg/(1024*1024))
	}
	if tc.Correctness.ValidateDedup {
		fmt.Printf("  unique lines: %s  duplicates: %s\n",
			formatCount(recvMetrics.UniqueLines), formatCount(recvMetrics.Duplicates))
	}
	if tc.Correctness.ValidateContent {
		fmt.Printf("  malformed: %s\n", formatCount(recvMetrics.MalformedLines))
	}
	fmt.Printf("  total time: %.1fs\n", elapsed)

	// Print from the persisted result: applyMaxReceived may have failed it
	// after the local verdict was computed.
	if result.Passed != nil && *result.Passed {
		fmt.Println("  persistence correctness: PASSED ✓")
	} else {
		fmt.Println("  persistence correctness: FAILED ✗")
		for _, e := range strings.Split(result.FailReason, "; ") {
			fmt.Printf("    - %s\n", e)
		}
	}

	if recvMetrics.LinesReceived == 0 {
		fmt.Fprintln(os.Stderr, "\n  WARNING: 0 lines received. Container logs:")
		fmt.Fprintf(os.Stderr, "\n  --- generator ---\n%s", orch.Logs("generator", 30))
		fmt.Fprintf(os.Stderr, "\n  --- subject ---\n%s", orch.Logs("subject", 30))
		fmt.Fprintf(os.Stderr, "\n  --- receiver ---\n%s", orch.Logs("receiver", 30))
	}

	return result, nil
}

// runPersistenceShutdownCorrectness tests durable persistence across a subject
// shutdown. `crash=false` does a graceful SIGTERM (matches the original
// restart-correctness flow); `crash=true` SIGKILLs the subject mid-flight to
// verify recovery without any chance to flush state.
//
//  1. Start subject + collector (receiver DOWN)
//  2. Start generator — sends sequenced logs
//  3. Wait for generator to finish writing
//  4. Stop subject (SIGTERM 30s if !crash, SIGKILL if crash)
//  5. Start receiver
//  6. Restart subject — it should read from persistent store and forward
//  7. Drain and verify all logs arrive with 0% loss, 0 duplicates
func (r *Runner) runPersistenceShutdownCorrectness(tc *config.TestCase, subject config.Subject, crash bool) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	// MkdirTemp creates mode 0700, but containers with hardened images
	// (e.g. bench-collector runs as a non-root uid) bind-mount this dir
	// and need to write into it. Widen permissions so any uid can write.
	if err := os.Chmod(tmpDir, 0o777); err != nil {
		return results.RunResult{}, fmt.Errorf("chmod tmpdir: %w", err)
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	// CaseDir must be absolute: the orchestrator turns it into a host bind
	// mount for sample_file replay, and Docker resolves relative bind paths
	// against the compose file's directory (the temp dir), not our cwd.
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	cr, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}
	orch := cr

	// Cleanup leftovers
	for _, c := range []string{"bench-generator", "bench-receiver", "bench-collector", "bench-subject-" + subject.Name} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()

	cleanup := func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}
	defer cleanup()

	// PHASE 1: Start subject + collector only (receiver is deliberately down)
	fmt.Println("  phase 1: starting subject (receiver is DOWN)…")
	if err := orch.UpServices("subject", "collector"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting subject: %w", err)
	}

	// PHASE 2: Start generator
	fmt.Println("  phase 2: sending logs (receiver still DOWN)…")
	if err := orch.UpServices("generator"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting generator: %w", err)
	}

	duration := tc.DurationOrDefault(10 * time.Second)
	warmup := tc.WarmupOrDefault(10 * time.Second)
	genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)

	fmt.Printf("  waiting for generator (up to %s)…\n", genTimeout)
	if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
		return results.RunResult{}, fmt.Errorf("waiting for generator: %w", err)
	}

	genStats := r.parseGeneratorStats(orch.GeneratorStdout())
	fmt.Printf("  generator sent %s lines\n", formatCount(genStats.LinesSent))

	if delay := tc.StopDelayOrZero(); delay > 0 {
		fmt.Printf("  giving the subject %s to read what is in its socket…\n", delay)
		if err := sleepCtx(r.ctx, delay); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}

	// PHASE 3: stop subject. SIGTERM (restart variant) lets the subject flush
	// state to disk gracefully; SIGKILL (crash variant) gives no chance for
	// cleanup — only writes already persisted before the kill are recoverable.
	if crash {
		fmt.Println("  phase 3: killing subject (SIGKILL — no graceful shutdown)…")
		if err := orch.KillServices("subject"); err != nil {
			return results.RunResult{}, fmt.Errorf("killing subject: %w", err)
		}
	} else {
		fmt.Println("  phase 3: stopping subject immediately (SIGTERM)…")
		if err := orch.StopServices(30*time.Second, "subject"); err != nil {
			return results.RunResult{}, fmt.Errorf("stopping subject: %w", err)
		}
	}

	// The log goes with the container that the next step removes
	var stoppedLog string
	if tc.EmptyDiskOnRestart || len(tc.Correctness.RequireStopLog) > 0 {
		stoppedLog, err = r.keepStoppedSubjectLog(tc, orch.SubjectContainer())
		if err != nil {
			return results.RunResult{}, fmt.Errorf("keeping the stopped subject's log: %w", err)
		}
	}

	// A platform that replaces a container gives the new one an empty disk, so
	// only what the stop handed on comes back.
	if tc.EmptyDiskOnRestart {
		fmt.Println("  removing the subject and its disk (the container that comes back is a new one)…")
		if err := orch.RemoveServices("subject"); err != nil {
			return results.RunResult{}, fmt.Errorf("removing subject: %w", err)
		}
	}

	// PHASE 4: Start receiver while subject is stopped
	fmt.Println("  phase 4: starting receiver (subject still stopped)…")
	if err := orch.UpServices("receiver"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting receiver: %w", err)
	}

	// Small pause so receiver is fully ready before subject comes back online
	if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}

	// PHASE 5: Restart subject — it should read persisted logs and forward them
	fmt.Println("  phase 5: restarting subject (should replay persisted logs)…")
	if err := orch.UpServices("subject"); err != nil {
		return results.RunResult{}, fmt.Errorf("restarting subject: %w", err)
	}

	// PHASE 6: Wait for logs to drain
	drainTimeout := 3 * time.Minute
	fmt.Printf("  phase 6: waiting for logs to drain (up to %s)…\n", drainTimeout)

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	var lastCount int64
	stableRounds := 0
	drainDeadline := time.Now().Add(drainTimeout)
	for time.Now().Before(drainDeadline) {
		if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		rm, err := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if err != nil {
			continue
		}
		fmt.Printf("    received: %s / %s lines\n", formatCount(rm.LinesReceived), formatCount(genStats.LinesSent))
		if rm.LinesReceived == lastCount && rm.LinesReceived > 0 {
			stableRounds++
			if stableRounds >= 12 {
				fmt.Println("    receiver stable — all logs drained")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = rm.LinesReceived
	}

	recvMetrics, err := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
	}

	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	elapsed := time.Since(startTime).Seconds()

	verdict := judgeRestart(tc, genStats.LinesSent, recvMetrics, stoppedLog)
	lossPct := verdict.LossPct
	passed := len(verdict.Errors) == 0
	errors := verdict.Errors
	for _, note := range verdict.Notes {
		fmt.Printf("  note: %s\n", note)
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         genStats.LinesSent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     receiveWindowRate(recvMetrics),
		LossPercent:     lossPct,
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
	}
	if !passed {
		result.FailReason = strings.Join(errors, "; ")
	}

	applyMaxReceived(tc, recvMetrics.LinesReceived, &result)

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}

	fmt.Printf("  done. results → %s\n", dir)
	fmt.Printf("  lines sent: %s  lines received: %s  loss: %.2f%%\n",
		formatCount(genStats.LinesSent), formatCount(recvMetrics.LinesReceived), lossPct)
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	if metrics.IOThroughputAvg > 0 {
		fmt.Printf("  io throughput: avg %.1f MB/s\n", metrics.IOThroughputAvg/(1024*1024))
	}
	if tc.Correctness.ValidateDedup {
		fmt.Printf("  unique lines: %s  duplicates: %s\n",
			formatCount(recvMetrics.UniqueLines), formatCount(recvMetrics.Duplicates))
	}
	if tc.Correctness.ValidateContent {
		fmt.Printf("  malformed: %s\n", formatCount(recvMetrics.MalformedLines))
	}
	fmt.Printf("  total time: %.1fs\n", elapsed)

	// Print from the persisted result: applyMaxReceived may have failed it
	// after the local verdict was computed.
	if result.Passed != nil && *result.Passed {
		fmt.Println("  persistence restart correctness: PASSED ✓")
	} else {
		fmt.Println("  persistence restart correctness: FAILED ✗")
		for _, e := range strings.Split(result.FailReason, "; ") {
			fmt.Printf("    - %s\n", e)
		}
	}

	if recvMetrics.LinesReceived == 0 {
		fmt.Fprintln(os.Stderr, "\n  WARNING: 0 lines received. Container logs:")
		fmt.Fprintf(os.Stderr, "\n  --- generator ---\n%s", orch.Logs("generator", 30))
		fmt.Fprintf(os.Stderr, "\n  --- subject ---\n%s", orch.Logs("subject", 30))
		fmt.Fprintf(os.Stderr, "\n  --- receiver ---\n%s", orch.Logs("receiver", 30))
	}

	return result, nil
}

// harvestResourceMetrics copies the collector's CSV, stops the collector, and
// aggregates resource usage over the whole run. Used by the crash/restart
// drivers, whose subject stops and restarts mid-run: the collector samples by
// container name each tick, so it rides across the restart; samples taken
// while the subject is down are all-zero rows the aggregator drops. The
// copy-then-stop order is deliberate and matches the standard driver: the
// collector fsyncs every row as it writes it (see CopyMetricsCSV) and has no
// shutdown flush, so copying first loses nothing and excludes post-cutoff
// idle samples from the stop grace. Returns the aggregated metrics and the
// local CSV path ("" if unavailable) for saveResult.
func (r *Runner) harvestResourceMetrics(orch orchestrator.Orchestrator, tmpDir string) (results.AggregatedMetrics, string) {
	csvPath := filepath.Join(tmpDir, "metrics.csv")
	fmt.Println("  collecting metrics…")
	if err := orch.CopyMetricsCSV(csvPath); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: metrics CSV not available: %v\n", err)
		csvPath = ""
	}
	fmt.Println("  stopping collector…")
	if err := orch.StopCollector(); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: stopping collector: %v\n", err)
	}
	var metrics results.AggregatedMetrics
	if csvPath != "" {
		metrics, _ = results.AggregateAllMetricsFromCSV(csvPath)
	}
	return metrics, csvPath
}

// receiveWindowRate returns lines/sec over the receiver's active window
// (first→last received). Crash/restart delivery is a burst after the
// disruption, so lines/total-run-time would understate to near zero.
func receiveWindowRate(rm ReceiverMetrics) float64 {
	if rm.LastReceivedNs > rm.FirstReceivedNs {
		return float64(rm.LinesReceived) / (float64(rm.LastReceivedNs-rm.FirstReceivedNs) / 1e9)
	}
	return 0
}

// runDiskPressureCorrectness drives the disk-backpressure scenario. The
// subject gets a small dedicated storage volume (case subject_disk block —
// a size-limited tmpfs over its buffer/StoreDir root) and the receiver is
// deliberately DOWN while a duration-bounded generator pushes far more
// data than that volume can hold. A subject without disk admission control
// fills the volume until its durable layer (e.g. embedded NATS JetStream)
// hits ENOSPC — crashing outright or silently dropping records. A subject
// with disk backpressure must instead slow ingestion (TCP flow control —
// the generator simply sends fewer lines within its window; its per-write
// deadline guarantees it still exits at the duration bound) and stay alive.
// When the receiver comes up, every line the generator counted as sent
// must drain: expected loss per the case (typically 0), and the subject
// container must have been running continuously through the pressure
// window.
func (r *Runner) runDiskPressureCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	if err := os.Chmod(tmpDir, 0o777); err != nil {
		return results.RunResult{}, fmt.Errorf("chmod tmpdir: %w", err)
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.opts.CPULimit,
		MemLimit:         r.opts.MemLimit,
	}

	cr, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}
	orch := cr

	subjectContainer := "bench-subject-" + subject.Name
	for _, c := range []string{"bench-generator", "bench-receiver", "bench-collector", subjectContainer} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)

	cleanup := func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}
	defer cleanup()

	// PHASE 1: subject + collector only — the receiver stays down so the
	// subject cannot drain and its storage volume fills instead.
	fmt.Println("  phase 1: starting subject on a size-limited storage volume (receiver is DOWN)…")
	if err := orch.UpServices("subject", "collector"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting subject: %w", err)
	}

	// PHASE 2: duration-bounded flood — the generator is configured to
	// attempt far more volume than subject_disk.size holds.
	fmt.Println("  phase 2: flooding subject (receiver still DOWN)…")
	if err := orch.UpServices("generator"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting generator: %w", err)
	}

	duration := tc.DurationOrDefault(60 * time.Second)
	warmup := tc.WarmupOrDefault(5 * time.Second)
	genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)

	fmt.Printf("  waiting for generator (up to %s)…\n", genTimeout)
	if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
		return results.RunResult{}, fmt.Errorf("waiting for generator: %w", err)
	}

	genStats := r.parseGeneratorStats(orch.GeneratorStdout())
	fmt.Printf("  generator sent %s lines (%s bytes) under disk pressure\n",
		formatCount(genStats.LinesSent), formatCount(genStats.BytesSent))

	// PHASE 3: pressure verdict — the subject must have survived the flood.
	// Capture storage usage while the container is (hopefully) still up so
	// the report shows how full the volume actually got.
	subjectAlive := containerRunning(subjectContainer)
	if usage := subjectDiskUsage(r.ctx, subjectContainer, tc); usage != "" {
		fmt.Printf("  phase 3: subject storage usage after flood: %s (volume cap %s)\n", usage, tc.SubjectDisk.Size)
	}
	if subjectAlive {
		fmt.Println("  phase 3: subject survived the disk-pressure window ✓")
	} else {
		fmt.Println("  phase 3: subject is NOT running after the disk-pressure window ✗")
		fmt.Fprintf(os.Stderr, "\n  --- subject (last 40 lines) ---\n%s", orch.Logs("subject", 40))
	}

	// PHASE 4: receiver up — whatever the subject accepted must now drain.
	fmt.Println("  phase 4: starting receiver (drain)…")
	if err := orch.UpServices("receiver"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting receiver: %w", err)
	}
	if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}

	drainTimeout := 3 * time.Minute
	fmt.Printf("  phase 5: waiting for logs to drain (up to %s)…\n", drainTimeout)

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	var lastCount int64
	stableRounds := 0
	// Clamp the drain window to the run's overall ceiling so this case
	// can't overrun Options.Timeout in a batch run, matching the other
	// drain loops.
	drainDeadline := time.Now().Add(drainTimeout)
	if drainDeadline.After(runDeadline) {
		drainDeadline = runDeadline
	}
	for time.Now().Before(drainDeadline) {
		if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		rm, err := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if err != nil {
			continue
		}
		fmt.Printf("    received: %s / %s lines\n", formatCount(rm.LinesReceived), formatCount(genStats.LinesSent))
		if rm.LinesReceived == lastCount && rm.LinesReceived > 0 {
			stableRounds++
			if stableRounds >= 12 {
				fmt.Println("    receiver stable — all logs drained")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = rm.LinesReceived
	}

	recvMetrics, err := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
	}

	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	elapsed := time.Since(startTime).Seconds()

	lossPct := 0.0
	if genStats.LinesSent > 0 {
		lossPct = 100.0 * (1.0 - float64(recvMetrics.LinesReceived)/float64(genStats.LinesSent))
		if lossPct < 0 {
			lossPct = 0
		}
	}

	passed := lossPct <= tc.Correctness.ExpectedLossPct
	var errors []string
	if !subjectAlive {
		passed = false
		errors = append(errors, "subject crashed/exited during disk pressure (container not running after the flood window)")
	}
	if lossPct > tc.Correctness.ExpectedLossPct {
		errors = append(errors, fmt.Sprintf("expected loss <= %.2f%%, got %.2f%% (%s of %s lines lost)",
			tc.Correctness.ExpectedLossPct, lossPct,
			formatCount(genStats.LinesSent-recvMetrics.LinesReceived), formatCount(genStats.LinesSent)))
	}
	if recvMetrics.LinesReceived > genStats.LinesSent {
		extra := recvMetrics.LinesReceived - genStats.LinesSent
		if tc.Correctness.AllowOverDelivery {
			fmt.Printf("  note: over-delivery of %s lines (at-least-once duplicates — not a failure)\n", formatCount(extra))
		} else {
			passed = false
			errors = append(errors, fmt.Sprintf("over-delivery: received %s lines but only %s were sent (%s extra/duplicate lines)",
				formatCount(recvMetrics.LinesReceived), formatCount(genStats.LinesSent), formatCount(extra)))
		}
	}
	if tc.Correctness.ValidateDedup && recvMetrics.Duplicates > 0 {
		passed = false
		errors = append(errors, fmt.Sprintf("expected 0 duplicates, got %s", formatCount(recvMetrics.Duplicates)))
	}
	if tc.Correctness.ValidateContent && recvMetrics.MalformedLines > 0 {
		passed = false
		errors = append(errors, fmt.Sprintf("expected 0 malformed lines, got %s (memory corruption)",
			formatCount(recvMetrics.MalformedLines)))
	}
	if tc.Correctness.ValidateJSON && recvMetrics.InvalidJSONLines > 0 {
		passed = false
		errors = append(errors, fmt.Sprintf("expected 0 invalid-JSON lines, got %s",
			formatCount(recvMetrics.InvalidJSONLines)))
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         genStats.LinesSent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     receiveWindowRate(recvMetrics),
		LossPercent:     lossPct,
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
		SubjectCPULimit: r.opts.CPULimit,
		SubjectMemLimit: r.opts.MemLimit,
		Passed:          &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errors, "; ")
	}

	applyMaxReceived(tc, recvMetrics.LinesReceived, &result)

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}

	fmt.Printf("  done. results → %s\n", dir)
	fmt.Printf("  lines sent: %s  lines received: %s  loss: %.2f%%\n",
		formatCount(genStats.LinesSent), formatCount(recvMetrics.LinesReceived), lossPct)
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	if metrics.DiskWrite > 0 {
		fmt.Printf("  disk write: %s bytes\n", formatCount(metrics.DiskWrite))
	}
	// Print from the persisted result: applyMaxReceived may have failed it
	// after the local verdict was computed.
	if result.Passed != nil && *result.Passed {
		fmt.Println("  disk pressure correctness: PASSED ✓")
	} else {
		fmt.Println("  disk pressure correctness: FAILED ✗")
		for _, e := range strings.Split(result.FailReason, "; ") {
			fmt.Printf("    - %s\n", e)
		}
	}

	if recvMetrics.LinesReceived == 0 {
		fmt.Fprintln(os.Stderr, "\n  WARNING: 0 lines received. Container logs:")
		fmt.Fprintf(os.Stderr, "\n  --- generator ---\n%s", orch.Logs("generator", 30))
		fmt.Fprintf(os.Stderr, "\n  --- subject ---\n%s", orch.Logs("subject", 30))
		fmt.Fprintf(os.Stderr, "\n  --- receiver ---\n%s", orch.Logs("receiver", 30))
	}

	return result, nil
}

// subjectDiskUsage reports the subject_disk mount's on-disk usage inside the
// subject container ("du -sh" of the mount point), best-effort: empty when
// the case has no subject_disk block or the container is not running.
//
// du is invoked directly rather than through `sh -c`, with the case-supplied
// path as its own argv element, so a path carrying shell metacharacters is
// passed through as a literal filename instead of being interpreted.
//
// The probe is bounded: this is called right after a deliberate disk-full
// flood, exactly the state in which the container is likely to be
// unresponsive, and an unbounded `docker exec` would hang the run. Deriving
// the timeout from the run's context (rather than Background) also lets
// SIGINT cancel it. A timeout returns "" like any other failure, so the
// caller just skips the usage line rather than failing the run.
func subjectDiskUsage(ctx context.Context, container string, tc *config.TestCase) string {
	if tc.SubjectDisk == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// Output() (not CombinedOutput) keeps du's stderr out of the reported
	// size, replacing what the old `2>/dev/null` did.
	out, err := exec.CommandContext(ctx, "docker", "exec", container, "du", "-sh", tc.SubjectDisk.Path).Output()
	if err != nil {
		return ""
	}
	// du prints the size, a tab, then the path; without a shell there is
	// no `cut -f1`, so keep the leading size field here.
	line := strings.TrimSpace(string(out))
	if i := strings.IndexAny(line, " \t"); i >= 0 {
		return line[:i]
	}
	return line
}

// midDeliveryFlow parameterizes the shared mid-delivery correctness driver
// (runMidDeliveryAction): produce to a durable source (Kafka broker, S3/Azure
// bucket) with the receiver live, fire one disruptive action once the receiver
// has seen ~half of total_lines, then drain and assert no loss (over-delivery
// from at-least-once recovery is reported, not failed). The action is the only
// thing that varies between the flows — an in-flight subject crash, a broker
// cert rotation, etc.
type midDeliveryFlow struct {
	// verdictLabel names the flow in the PASS/FAIL line, e.g.
	// "kafka cert rotation correctness".
	verdictLabel string
	// actionLog is printed when the mid-delivery action fires.
	actionLog string
	// overDelivNote explains why duplicates are expected, shown on the
	// over-delivery line.
	overDelivNote string
	// totalLinesErr is returned when generator.total_lines <= 0.
	totalLinesErr string
	// prepare runs after RunConfig is built but before the compose runner is
	// created, so it can add run state (e.g. generate TLS certs and set
	// rc.TLSCertsHost). May be nil.
	prepare func(tmpDir string, rc *orchestrator.RunConfig) error
	// extraCleanup lists fixed container names to force-remove pre-run beyond
	// the standard generator/receiver/collector/subject set.
	extraCleanup []string
	// action is the disruptive hook run once at mid-delivery. It owns any
	// settle sleeps it needs.
	action func(orch orchestrator.Orchestrator) error
	// quietAfter is how long the subject can deliver nothing after the action,
	// and still deliver the rest. The drain does not call the receiver stable
	// before that much time has passed since the action. Zero for a flow whose
	// subject delivers again as soon as it runs.
	quietAfter time.Duration
}

// kafkaSessionTimeout is the session timeout of a Kafka consumer group's
// members, as Kafka's clients set it by default (franz-go's included). No case
// of this repository sets another. A member that is killed stays in the group
// until its session runs out: only then does the group give its partitions to
// the member that started in its place. So a subject that a case kills and
// starts again delivers nothing for up to this long, and then the rest.
const kafkaSessionTimeout = 45 * time.Second

// sessionMargin is how much longer than kafkaSessionTimeout the drain of a
// killed Kafka consumer waits: the rebalance, the first fetch and the delivery
// after the session runs out take a few seconds more.
const sessionMargin = 15 * time.Second

// drainStable reports whether a mid-delivery drain may call the receiver stable:
// its count was unchanged for six rounds in a row, and quietAfter has passed
// since the action (sinceAction).
func drainStable(stableRounds int, sinceAction, quietAfter time.Duration) bool {
	return stableRounds >= 6 && sinceAction >= quietAfter
}

// fire runs the flow's action, and answers when it ended, by now: the drain
// waits quietAfter from then (midDeliveryDrain.actedAt).
func (f midDeliveryFlow) fire(orch orchestrator.Orchestrator, now func() time.Time) (time.Time, error) {
	if err := f.action(orch); err != nil {
		return time.Time{}, err
	}

	return now(), nil
}

// midDeliveryDrain is how a mid-delivery flow drains its receiver after the
// action (drainReceiver).
type midDeliveryDrain struct {
	// poll answers the receiver's count of lines, and sleep waits between
	// rounds and ends with the run
	poll  func() (int64, error)
	sleep func(time.Duration) error
	now   func() time.Time
	// actedAt is when the action ended (midDeliveryFlow.fire), and quietAfter
	// the flow's own (midDeliveryFlow.quietAfter)
	actedAt    time.Time
	quietAfter time.Duration
	// timeout is the longest the drain runs, and expected the lines the
	// generator sent, which the drain shows beside the count
	timeout  time.Duration
	expected int64
}

// drainTimeout is the longest that a mid-delivery drain runs.
const drainTimeout = 3 * time.Minute

// drainOf is the flow's drain of its receiver after the action that ended at
// actedAt.
func (f midDeliveryFlow) drainOf(actedAt time.Time, expected int64, poll func() (int64, error), sleep func(time.Duration) error, now func() time.Time) midDeliveryDrain {
	return midDeliveryDrain{
		poll: poll, sleep: sleep, now: now,
		actedAt: actedAt, quietAfter: f.quietAfter,
		timeout: drainTimeout, expected: expected,
	}
}

// drainReceiver polls the receiver every 5 s until its count stabilizes, or the
// drain's timeout passes, and answers the last count. A subject that delivers
// nothing for a while after the action, as a killed Kafka consumer does until
// its session runs out (quietAfter), is not stable before then: six unchanged
// rounds of 5 s each, 30 s, ended this drain before a restarted consumer got
// its partition back, and counted the records it still had to deliver as lost.
// A drain that waits quietAfter needs the time of the action: without it, the
// wait would be over at once.
func drainReceiver(d midDeliveryDrain) (int64, error) {
	if d.quietAfter > 0 && d.actedAt.IsZero() {
		return 0, errors.New("the drain waits for a while after the action, but has no time of the action")
	}

	fmt.Printf("  draining (up to %s)…\n", d.timeout)
	var lastCount int64
	stableRounds := 0
	deadline := d.now().Add(d.timeout)
	for d.now().Before(deadline) {
		if err := d.sleep(5 * time.Second); err != nil {
			return lastCount, fmt.Errorf("interrupted: %w", err)
		}
		count, err := d.poll()
		if err != nil {
			continue
		}
		fmt.Printf("    received: %s / %s\n", formatCount(count), formatCount(d.expected))
		if count == lastCount && count > 0 {
			stableRounds++
			if drainStable(stableRounds, d.now().Sub(d.actedAt), d.quietAfter) {
				fmt.Println("    receiver stable — drained")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = count
	}

	return lastCount, nil
}

// runMidDeliveryAction is the shared driver behind the receiver-up mid-delivery
// flows (kafka in-flight crash, kafka cert rotation, and object-storage
// in-flight crash): all bring everything up with the receiver live, wait until
// the receiver has seen half the records, fire one disruptive action, then
// drain and apply the same no-loss / at-least-once verdict. Only the action
// (and a little setup/labelling) differs — see midDeliveryFlow. The source is
// decoupled from the subject (broker or bucket), so the generator keeps
// producing across a subject restart.
func (r *Runner) runMidDeliveryAction(tc *config.TestCase, subject config.Subject, f midDeliveryFlow) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	if err := os.Chmod(tmpDir, 0o777); err != nil {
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

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	// Per-flow setup (e.g. generate TLS certs and set rc.TLSCertsHost) before
	// the compose runner reads RunConfig.
	if f.prepare != nil {
		if err := f.prepare(tmpDir, &runCfg); err != nil {
			return results.RunResult{}, err
		}
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	cleanup := []string{"bench-generator", "bench-receiver", "bench-collector", "bench-subject-" + subject.Name}
	cleanup = append(cleanup, f.extraCleanup...)
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	// Expected total. Every generator-driven source states it as
	// generator.total_lines; a DATABASE source has no generator (its rows come
	// from database.seed_sql or a writer sidecar), so fall back to the case's
	// own row count. Without this a database case cannot use any mid-delivery
	// driver at all, which is why the DB collectors had no crash coverage.
	n := tc.Generator.TotalLines
	if n <= 0 && tc.Database != nil {
		n = tc.Database.ExpectedRows
		if n <= 0 {
			n = tc.Correctness.MinReceived
		}
	}
	if n <= 0 {
		return results.RunResult{}, errors.New(f.totalLinesErr)
	}
	// Clamp: at an expected total of 1 the midpoint is 0, so the "half received"
	// condition is already true and the crash lands before any row arrives.
	mid := max(n/2, 1)

	// Everything up, receiver INCLUDED — data will be flowing to the target.
	fmt.Println("  starting all services (receiver UP throughout)…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting services: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	// Wait for the moment the case wants to be disrupted, then fire the action.
	//
	// Two triggers, because receiver progress is the right signal only when the
	// target sends as it goes. If the target HOLDS records (a scheduled sender
	// pool), then "the receiver has seen half" cannot be true until a flush has
	// happened, so this trigger necessarily fires just after one — when the
	// least is in flight. With a bounded row count the first flush can deliver
	// everything at once, and the halfway mark is only crossed after delivery is
	// complete, so the disruption lands on an idle subject and the case proves
	// nothing. Such a case anchors to the subject's own log instead.
	triggerLog, triggerDelay, logAnchored, err := tc.MidDeliveryTrigger()
	if err != nil {
		return results.RunResult{}, err
	}

	fired := false
	// actedAt is when the action ran, which the drain waits quietAfter from
	var actedAt time.Time
	deadline := time.Now().Add(r.opts.Timeout)

	if logAnchored {
		fmt.Printf("  waiting for mid-delivery (subject log %q, then %s)…\n", triggerLog, triggerDelay)
		for time.Now().Before(deadline) {
			if strings.Contains(orch.Logs("subject", 400), triggerLog) {
				if triggerDelay > 0 {
					if err := sleepCtx(r.ctx, triggerDelay); err != nil {
						return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
					}
				}
				if rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second); qerr == nil {
					fmt.Printf("    received so far: %s of %s\n", formatCount(rm.LinesReceived), formatCount(n))
				}
				fmt.Printf("  trigger seen — %s…\n", f.actionLog)
				var err error
				if actedAt, err = f.fire(orch, time.Now); err != nil {
					return results.RunResult{}, err
				}
				fired = true

				break
			}
			if err := sleepCtx(r.ctx, 500*time.Millisecond); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if !fired {
			return results.RunResult{}, fmt.Errorf("subject log never contained %q before timeout", triggerLog)
		}
	} else {
		fmt.Printf("  waiting for mid-delivery (receiver >= %s of %s)…\n", formatCount(mid), formatCount(n))
		for time.Now().Before(deadline) {
			rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
			if qerr == nil {
				fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
				if rm.LinesReceived >= mid {
					fmt.Printf("  mid-delivery reached — %s…\n", f.actionLog)
					var err error
					if actedAt, err = f.fire(orch, time.Now); err != nil {
						return results.RunResult{}, err
					}
					fired = true

					break
				}
			}
			if err := sleepCtx(r.ctx, 500*time.Millisecond); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
	}
	if !fired {
		return results.RunResult{}, fmt.Errorf("never reached mid-delivery (%s) before timeout", formatCount(mid))
	}

	// The generator produces to the durable source (broker or bucket)
	// independently of the subject; collect its final count.
	duration := tc.DurationOrDefault(60 * time.Second)
	warmup := tc.WarmupOrDefault(30 * time.Second)
	genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)
	if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
		if errors.Is(err, context.Canceled) {
			// A user interrupt is not a tolerable generator hiccup — abort.
			return results.RunResult{}, err
		}
		fmt.Printf("  (generator wait: %v)\n", err)
	}
	genStats := r.parseGeneratorStats(orch.GeneratorStdout())
	fmt.Printf("  generator sent %s lines\n", formatCount(genStats.LinesSent))
	// Expected input for the verdict AND for the progress line below. Every
	// generator-driven source reports it as genStats.LinesSent; a DATABASE
	// source has no generator, so that is 0 and every loss check would be
	// vacuously satisfied — a case could receive nothing and still pass with
	// lossPct == 0. Fall back to the same expected row count the mid-delivery
	// trigger used.
	//
	// With a continuous writer sidecar the exact committed count is unknowable,
	// so for a database case expected_rows behaves as a FLOOR EXPRESSED AS LOSS:
	// at or above it passes, below it fails. That is the right shape for a crash
	// case, and it is why such a floor has to be timing-safe rather than the
	// arithmetic maximum the writer could reach.
	expectedSent := genStats.LinesSent
	if expectedSent <= 0 {
		expectedSent = n
	}

	// Drain until the receiver count stabilizes (drainReceiver)
	poll := func() (int64, error) {
		rm, err := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		return rm.LinesReceived, err
	}
	sleep := func(d time.Duration) error { return sleepCtx(r.ctx, d) }
	if _, err := drainReceiver(f.drainOf(actedAt, expectedSent, poll, sleep, time.Now)); err != nil {
		return results.RunResult{}, err
	}

	recvMetrics, err := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
	}

	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	elapsed := time.Since(startTime).Seconds()

	// Loss is measured over the UNIQUE set when the receiver is tracking it.
	//
	// Raw received lines cannot express "no loss" for a crash case: recovery
	// re-delivers, so duplicates inflate the count and mask the rows genuinely
	// lost. Measured on the database crash case — 1,440 duplicates against a
	// 600-row floor kept a 10-row loss invisible, and the case passed against a
	// build with the defect still in it. Counting distinct lines removes the
	// masking; duplicates stay reported but never fail, because an at-least-once
	// source is allowed to produce them.
	// Ask the case whether the receiver was TOLD to track the distinct set,
	// rather than inferring it from a non-zero count. The two agree today, but
	// the count is an observation and the predicate is the contract: a run that
	// tracked uniques and received nothing also reports zero.
	accounted := recvMetrics.LinesReceived
	basis := "received"
	if tc.TracksUniqueLines() && recvMetrics.UniqueLines > 0 {
		accounted = recvMetrics.UniqueLines
		basis = "unique"
	}

	lossPct := 0.0
	if expectedSent > 0 {
		lossPct = 100.0 * (1.0 - float64(accounted)/float64(expectedSent))
		if lossPct < 0 {
			lossPct = 0
		}
	}

	passed := lossPct <= tc.Correctness.ExpectedLossPct
	var errs []string
	if !passed {
		errs = append(errs, fmt.Sprintf("expected loss <= %.2f%%, got %.2f%% (%s of %s lines lost, counted by %s)",
			tc.Correctness.ExpectedLossPct, lossPct,
			formatCount(expectedSent-accounted), formatCount(expectedSent), basis))
	}
	if recvMetrics.Duplicates > 0 {
		fmt.Printf("  over-delivery: %s duplicate lines — at-least-once, %s\n",
			formatCount(recvMetrics.Duplicates), f.overDelivNote)
	} else if recvMetrics.LinesReceived > expectedSent {
		extra := recvMetrics.LinesReceived - expectedSent
		overPct := 100.0 * float64(extra) / float64(expectedSent)
		fmt.Printf("  over-delivery: %s duplicate lines (%.2f%%) — at-least-once, %s\n",
			formatCount(extra), overPct, f.overDelivNote)
	}

	fmt.Printf("  lines sent: %s  lines received: %s  unique: %s  loss: %.2f%% (by %s)\n",
		formatCount(expectedSent), formatCount(recvMetrics.LinesReceived),
		formatCount(recvMetrics.UniqueLines), lossPct, basis)
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	if metrics.IOThroughputAvg > 0 {
		fmt.Printf("  io throughput: avg %.1f MB/s\n", metrics.IOThroughputAvg/(1024*1024))
	}
	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         expectedSent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		UniqueOut:       recvMetrics.UniqueLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     receiveWindowRate(recvMetrics),
		LossPercent:     lossPct,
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
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}

	// Persist the result like every other run path — Run's contract is to
	// return the *persisted* result. The verdict is printed from it so a
	// max_received failure shows up on the CLI as well.
	applyMaxReceived(tc, recvMetrics.LinesReceived, &result)
	if result.Passed != nil && *result.Passed {
		fmt.Printf("  %s: PASSED ✓\n", f.verdictLabel)
	} else {
		fmt.Printf("  %s: FAILED ✗\n", f.verdictLabel)
		for _, e := range strings.Split(result.FailReason, "; ") {
			fmt.Printf("    - %s\n", e)
		}
	}

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)

	return result, nil
}

// rotateAndReload performs a generic in-flight rotation: mutate a mounted
// artifact (rotate) then reload the service by bouncing it, so a live consumer
// must reconnect. The broker server-cert case is the one instance today;
// client-cert / credential / config rotations are new rotate closures +
// service names, with no driver changes.
func rotateAndReload(orch orchestrator.Orchestrator, service string, rotate func() error) error {
	if err := rotate(); err != nil {
		return fmt.Errorf("rotate %s artifact: %w", service, err)
	}
	if err := orch.StopServices(10*time.Second, service); err != nil {
		return fmt.Errorf("stopping %s: %w", service, err)
	}
	if err := orch.UpServices(service); err != nil {
		return fmt.Errorf("restarting %s: %w", service, err)
	}
	return nil
}

// runKafkaInflightCrash crashes the subject WHILE it is actively delivering
// consumed Kafka records to the receiver (receiver stays UP), exercising the
// at-least-once over-delivery window: records delivered but not yet
// offset-committed are re-consumed on restart. Verdict: no loss; duplicates are
// reported, not failed.
func (r *Runner) runKafkaInflightCrash(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	return r.runMidDeliveryAction(tc, subject, r.kafkaInflightCrashFlow())
}

// kafkaInflightCrashFlow is the flow of runKafkaInflightCrash.
func (r *Runner) kafkaInflightCrashFlow() midDeliveryFlow {
	return midDeliveryFlow{
		verdictLabel:  "kafka in-flight crash correctness",
		actionLog:     "SIGKILL subject (no graceful shutdown), then restart",
		overDelivNote: "expected for a mid-delivery crash",
		totalLinesErr: "kafka_inflight_crash requires generator.total_lines > 0",
		// The killed member's session holds the partition until it runs out
		quietAfter: kafkaSessionTimeout + sessionMargin,
		action: func(orch orchestrator.Orchestrator) error {
			if err := orch.KillServices("subject"); err != nil {
				return fmt.Errorf("killing subject: %w", err)
			}
			// Settle before the consumer rejoins and replays uncommitted offsets.
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return fmt.Errorf("interrupted: %w", err)
			}
			// --no-deps: only the subject died, everything it depends on is
			// still up. See Orchestrator.RestartServices.
			if err := orch.RestartServices("subject"); err != nil {
				return fmt.Errorf("restarting subject: %w", err)
			}
			return nil
		},
	}
}

// runInflightCrashCorrectness SIGKILLs the subject WHILE it is actively
// delivering to a live receiver, then restarts it — the receiver-up
// mid-delivery worst case for any source whose store is decoupled from the
// subject (e.g. the S3/Azure bucket a poll-mode device lists). The since-cursor
// advances at cycle end with no per-object delivery commit, so recovery must
// still lose nothing; duplicates from the crash-resistance replay + re-list are
// reported, not failed.
func (r *Runner) runInflightCrashCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	return r.runMidDeliveryAction(tc, subject, midDeliveryFlow{
		verdictLabel:  "in-flight crash correctness",
		actionLog:     "SIGKILL subject (no graceful shutdown), then restart",
		overDelivNote: "expected for a mid-delivery crash",
		totalLinesErr: "persistence_inflight_crash_correctness requires generator.total_lines > 0 " +
			"(or, for a database source, database.expected_rows / correctness.min_received)",
		extraCleanup: []string{"bench-localstack", "bench-azurite", "bench-azure-init", "bench-database", "bench-database-init"},
		action: func(orch orchestrator.Orchestrator) error {
			if err := orch.KillServices("subject"); err != nil {
				return fmt.Errorf("killing subject: %w", err)
			}
			// Settle before the subject restarts and re-lists from its cursor.
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return fmt.Errorf("interrupted: %w", err)
			}
			// --no-deps: only the subject died. A plain `up subject` would also
			// restart an already-completed database-init, whose CREATE DATABASE
			// and seed_sql are not idempotent — the case then fails on
			// `database "bench" already exists` instead of on the thing it
			// tests. Invisible for the s3/azure cases, which have no init.
			if err := orch.RestartServices("subject"); err != nil {
				return fmt.Errorf("restarting subject: %w", err)
			}
			return nil
		},
	})
}

// runKafkaCertRotation verifies the subject's broker-cert handling over mTLS in
// TWO halves, so the run fails if EITHER property breaks:
//
//  1. VALIDATION (negative half): mid-delivery the broker leaf is re-signed
//     under a brand-new UNTRUSTED CA and the broker is bounced. A subject that
//     actually verifies the broker cert MUST reject it — we assert a TLS
//     verify error (x509: certificate signed by unknown authority) appears in
//     the subject's log. A subject that skipped verification would accept the
//     bad leaf and keep delivering (no error), which fails the run loudly.
//  2. RECOVERY (positive half): the broker leaf is then re-signed under the
//     ORIGINAL trusted CA and bounced again; the consumer must reconnect over
//     TLS and the run must finish with no loss (the shared driver's verdict).
//
// This replaces the old single same-CA rotation, which only proved reconnect
// and would have passed even with broker-cert validation disabled.
func (r *Runner) runKafkaCertRotation(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	// certsDir is set by prepare and read by action; both close over it here,
	// and prepare runs before action, so the capture is well-ordered.
	var certsDir string
	hosts := []string{"subject", "localhost", "redpanda"}
	return r.runMidDeliveryAction(tc, subject, midDeliveryFlow{
		verdictLabel:  "kafka cert rotation correctness",
		actionLog:     "rotating broker cert to an UNTRUSTED CA (must be rejected), then back to a trusted cert",
		overDelivNote: "expected across the broker reconnects",
		totalLinesErr: "kafka_cert_rotation_correctness requires generator.total_lines > 0",
		extraCleanup:  []string{"bench-redpanda", "bench-redpanda-init"},
		prepare: func(tmpDir string, rc *orchestrator.RunConfig) error {
			// mTLS broker: generate the CA + server/client leaves the broker and
			// clients mount at /certs. certsDir is kept so the server leaf can be
			// re-signed mid-run (under a wrong CA, then the real CA).
			certsDir = filepath.Join(tmpDir, "certs")
			if _, err := orchestrator.GenerateTLSCerts(certsDir, hosts); err != nil {
				return fmt.Errorf("generating TLS certs: %w", err)
			}
			rc.TLSCertsHost = certsDir
			return nil
		},
		action: func(orch orchestrator.Orchestrator) error {
			subj := orch.SubjectContainer()

			// ---- Phase 1: UNTRUSTED rotation — the subject MUST reject it. ----
			_, before := subjectLogStats(subj)
			if err := rotateAndReload(orch, "redpanda", func() error {
				return orchestrator.RotateServerCertWrongCA(certsDir, hosts)
			}); err != nil {
				return err
			}
			// Give the broker time to come back and the consumer time to
			// bounce-detect and retry against the untrusted leaf (each attempt
			// should fail certificate verification).
			if err := sleepCtx(r.ctx, 25*time.Second); err != nil {
				return fmt.Errorf("interrupted: %w", err)
			}

			lines, after := subjectLogStats(subj)
			if lines == 0 {
				return fmt.Errorf("subject produced no console logs, cannot verify cert rejection — " +
					"the cert-rotation case config must set debug.console.status: true")
			}
			if after <= before {
				return fmt.Errorf("SECURITY: subject did NOT reject the untrusted broker cert "+
					"(no new TLS verify error after wrong-CA rotation; before=%d after=%d) — "+
					"broker-cert validation appears disabled", before, after)
			}
			fmt.Printf("  untrusted broker cert REJECTED by subject (%d new TLS verify error(s)) ✓\n", after-before)

			// ---- Phase 2: TRUSTED rotation — recovery (no-loss verdict follows). ----
			if err := rotateAndReload(orch, "redpanda", func() error {
				return orchestrator.RotateServerCert(certsDir, hosts)
			}); err != nil {
				return err
			}
			if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
				return fmt.Errorf("interrupted: %w", err)
			}
			fmt.Println("  broker cert restored under the trusted CA — expecting delivery to resume")
			return nil
		},
	})
}

// subjectHasAgentPackage reports whether the subject (director) container ships
// the vmetric-agent that the push-deploy pushes to endpoints, at
// /opt/vmetric/package/agent. Director releases carry none, so a case mounts
// one there (mounts: in case.yaml); without it a director↔agent case can never
// deploy an agent.
//
// conclusive is false when the probe could not run (empty container, exec not
// ready, neither marker printed) so callers do NOT fast-fail on noise — they
// fall through to the timed wait. Only (present=false, conclusive=true) — the
// image demonstrably lacks the agent — is a safe fast-fail signal.
func subjectHasAgentPackage(container string) (present, conclusive bool) {
	if container == "" {
		return false, false
	}
	// Bound the probe: a stalled `docker exec` must not hang the whole run. A
	// timeout (or any error) leaves the result inconclusive so the caller falls
	// through to the timed delivery wait rather than failing on a flaky probe.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, _ := exec.CommandContext(ctx, "docker", "exec", container, "sh", "-c",
		"test -d /opt/vmetric/package/agent && echo PRESENT || echo ABSENT").CombinedOutput()
	s := string(out)
	switch {
	case strings.Contains(s, "PRESENT"):
		return true, true
	case strings.Contains(s, "ABSENT"):
		return false, true
	default:
		return false, false
	}
}

// subjectLogStats returns (total non-empty log lines, cert-verification-error
// lines) from the subject container's console log. The cert-error count is the
// signature of a consumer rejecting an untrusted broker leaf; the total-line
// count lets the caller distinguish "no rejection" from "subject isn't logging
// to console at all" (debug.console.status off).
func subjectLogStats(container string) (int, int) {
	if container == "" {
		return 0, 0
	}
	out, _ := exec.Command("docker", "logs", container).CombinedOutput()
	total, certErrs := 0, 0
	for _, line := range strings.Split(string(out), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		total++
		l := strings.ToLower(line)
		if strings.Contains(l, "x509") ||
			strings.Contains(l, "unknown authority") ||
			strings.Contains(l, "failed to verify") ||
			strings.Contains(l, "bad certificate") ||
			strings.Contains(l, "certificate is not trusted") {
			certErrs++
		}
	}
	return total, certErrs
}

// runDirectorAgentCertRotation drives the director↔agent TLS cert-rotation
// correctness flow. Unlike the kafka/syslog rotation cases (a generator feeds
// the subject), this case is SUBJECT-DRIVEN: the director SSH-deploys an agent
// onto an endpoint, the agent streams collected logs back over the director's
// proxy_tls listener, and the receiver counts what arrives. There is no
// generator, so the verdict rests on min_received plus proof that delivery
// RESUMED after the mid-run rotation (a live reconnect, not just replay of
// pre-rotation records).
//
// Disruption: the director's serving cert is a file path under the subject's
// CertDir, bind-mounted from a host dir the harness owns. Mid-run the harness
// rotates those files and bounces the director (StopServices→UpServices). A
// live wss/NATS session does not re-handshake on its own, so the bounce is the
// reconnect trigger; the already-running agent (the director re-attaches to it
// on restart — it does not re-deploy) reconnects against the rotated cert.
//
// Modes (rotation.mode):
//   - same_ca:        leaf re-signed under the same CA — transparent reconnect.
//   - new_ca_recover: CA rolled over and re-served at /dl/cert.pem — a bootstrap
//     agent must re-fetch the new CA and reconnect.
//   - new_ca_reject:  two-phase. Phase 1 rotates to an UNTRUSTED, unserved leaf;
//     the agent MUST fail validation, so delivery STALLS (a missing stall is a
//     SECURITY failure — the agent accepted an untrusted cert). Phase 2 restores
//     a trusted leaf and delivery must resume.
func (r *Runner) runDirectorAgentCertRotation(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	// This specialized handler is dispatched before the generic capability guard
	// in Run, so honor the case's `requires:` here too — otherwise a rotation case
	// declaring a capability could start against a subject that lacks it.
	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	// World-writable so container UIDs can write the mounted cert/compose files,
	// plus the sticky bit so a co-tenant on a multi-user host can't unlink or
	// replace this run's generated certs/compose.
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

	// The director's proxy_tls leaf is served to the agent on the "subject"
	// alias; bake that (and localhost) into the SAN set. certsDir is rotated
	// in place mid-run and reflected into the subject via the CertDir bind mount.
	certsDir := filepath.Join(tmpDir, "certs")
	hosts := []string{"subject", "localhost"}
	if _, err := orchestrator.GenerateTLSCerts(certsDir, hosts); err != nil {
		return results.RunResult{}, fmt.Errorf("generating TLS certs: %w", err)
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
		TLSCertsHost:     certsDir,
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	cleanup := []string{"bench-receiver", "bench-collector", "bench-subject-" + subject.Name}
	for _, e := range tc.Endpoints {
		cleanup = append(cleanup, "bench-"+e.Name)
	}
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	// All rotation waits (settle, stall, drain) are clamped to the overall run
	// deadline so a run can't keep sleeping/polling past Options.Timeout — the
	// same bound the persistence drivers apply via runDeadline.
	runDeadline := startTime.Add(r.opts.Timeout)
	sleepWithinDeadline := func(d time.Duration) error {
		rem := time.Until(runDeadline)
		if rem <= 0 {
			return fmt.Errorf("run timeout (%s) exceeded before the rotation wait completed", r.opts.Timeout)
		}
		if d > rem {
			return fmt.Errorf("run timeout (%s) exceeded during the rotation wait", r.opts.Timeout)
		}
		if err := sleepCtx(r.ctx, d); err != nil {
			return fmt.Errorf("interrupted: %w", err)
		}
		return nil
	}
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	minRecv := tc.Correctness.MinReceived
	if minRecv <= 0 {
		minRecv = 1
	}

	fmt.Println("  starting all services (director deploys the agent; receiver UP throughout)…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting services: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	// Pre-flight: these cases need the agent-capable image. The default
	// vmetric/director image ships no baked vmetric-agent (no
	// /opt/vmetric/package/agent), so the director can never push/run an agent
	// — the run would otherwise sit at 0 records until the initial-wait timeout
	// and fail with a misleading "deploy/enroll/connect failed". Detect the wrong
	// image up front and fail immediately with the actual cause. Inconclusive
	// probes (container not ready) fall through to the timed wait below.
	if present, conclusive := subjectHasAgentPackage(orch.SubjectContainer()); conclusive && !present {
		return results.RunResult{}, fmt.Errorf(
			"subject image %s:%s has no baked vmetric-agent (/opt/vmetric/package/agent missing): "+
				"director↔agent cert-rotation cases need an agent there — "+
				"mount one with the case's mounts: block",
			subject.Image, subject.Version,
		)
	}

	// Phase 0 — wait for the initial deploy→enroll→stream chain to deliver at
	// least min_received records, proving the agent connected before we disturb
	// it. Budget off warmup + a deploy allowance, capped by the overall timeout.
	warmup := tc.WarmupOrDefault(30 * time.Second)
	initialBudget := min(warmup+3*time.Minute, time.Until(runDeadline))
	if initialBudget <= 0 {
		return results.RunResult{}, fmt.Errorf("run timeout (%s) exceeded before the initial delivery wait", r.opts.Timeout)
	}
	fmt.Printf("  waiting for initial delivery (receiver >= %s, up to %s)…\n", formatCount(minRecv), initialBudget)
	var countAtRotation int64
	initialDeadline := time.Now().Add(initialBudget)
	established := false
	for time.Now().Before(initialDeadline) {
		rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr == nil {
			fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
			if rm.LinesReceived >= minRecv {
				countAtRotation = rm.LinesReceived
				established = true
				break
			}
		}
		if err := sleepCtx(r.ctx, 2*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if !established {
		return results.RunResult{}, fmt.Errorf(
			"agent never delivered the initial %s records within %s (subject image %s:%s) — "+
				"deploy/enroll/connect failed; check that the case mounts an agent "+
				"at /opt/vmetric/package/agent",
			formatCount(minRecv), initialBudget, subject.Image, subject.Version,
		)
	}
	fmt.Printf("  agent established — %s records before rotation ✓\n", formatCount(countAtRotation))

	// Phase 1 — rotate the director cert per mode and bounce the director so the
	// agent must re-handshake. resumeBaseline is the receiver count captured
	// immediately before the disruption (and, for reject, AFTER the stall) so the
	// "delivery resumed" verdict reflects only genuine post-disruption reconnects —
	// not pre-rotation arrivals still draining, nor the tolerated stall leak.
	settle := time.Duration(tc.Rotation.SettleSecondsOrDefault()) * time.Second
	var resumeBaseline int64
	var stallFailure string
	switch tc.Rotation.Mode {
	case config.RotationSameCA:
		rmBefore, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("sampling receiver before same-CA rotation: %w", qerr)
		}
		resumeBaseline = rmBefore.LinesReceived
		fmt.Println("  rotating director leaf under the SAME CA, then bouncing the director…")
		if err := rotateAndReload(orch, "subject", func() error {
			return orchestrator.RotateServerCert(certsDir, hosts)
		}); err != nil {
			return results.RunResult{}, err
		}
		if err := sleepWithinDeadline(settle); err != nil {
			return results.RunResult{}, err
		}

	case config.RotationNewCARecover:
		rmBefore, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("sampling receiver before CA rollover: %w", qerr)
		}
		resumeBaseline = rmBefore.LinesReceived
		fmt.Println("  rolling the director CA over (re-served at /dl/cert.pem), then bouncing the director…")
		if err := rotateAndReload(orch, "subject", func() error {
			return orchestrator.RotateServerCertNewCA(certsDir, hosts)
		}); err != nil {
			return results.RunResult{}, err
		}
		if err := sleepWithinDeadline(settle); err != nil {
			return results.RunResult{}, err
		}

	case config.RotationNewCAReject:
		// Phase 1a (negative/security): untrusted, unserved leaf — the agent MUST
		// reject it, so delivery stalls. Sample the count, rotate+bounce, wait the
		// stall window, then require the count did NOT advance.
		rmBefore, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("sampling receiver before untrusted rotation: %w", qerr)
		}
		stall := time.Duration(tc.Rotation.StallSecondsOrDefault()) * time.Second
		fmt.Printf("  rotating director leaf to an UNTRUSTED CA (must be rejected), bouncing, then holding %s…\n", stall)
		if err := rotateAndReload(orch, "subject", func() error {
			return orchestrator.RotateServerCertWrongCA(certsDir, hosts)
		}); err != nil {
			return results.RunResult{}, err
		}
		if err := sleepWithinDeadline(stall); err != nil {
			return results.RunResult{}, err
		}
		rmStall, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("sampling receiver during untrusted window: %w", qerr)
		}
		// A handful of in-flight records may land right as the session drops;
		// tolerate a tiny leak but fail loudly if delivery clearly continued
		// (which would mean the agent accepted the untrusted cert).
		const stallLeak = 3
		advanced := rmStall.LinesReceived - rmBefore.LinesReceived
		if advanced > stallLeak {
			// The subject kept delivering under an untrusted cert — a genuine
			// SECURITY failure of the subject, not a harness error. Record it as a
			// verdict (folded into `passed`/`errs` below) and let the flow continue
			// through Phase 1b/2 so the failed RunResult is still persisted.
			stallFailure = fmt.Sprintf(
				"SECURITY: delivery did NOT stall after rotating to an untrusted director cert "+
					"(%s new records during the %s window; before=%s after=%s) — the agent appears to accept untrusted certs",
				formatCount(advanced), stall, formatCount(rmBefore.LinesReceived), formatCount(rmStall.LinesReceived),
			)
			fmt.Printf("  %s\n", stallFailure)
		} else {
			fmt.Printf("  delivery STALLED under the untrusted cert (%s new records) ✓\n", formatCount(advanced))
		}
		// Resume must be measured against the stalled level, not the pre-rotation
		// count — the ≤stallLeak in-flight records are not a reconnect.
		resumeBaseline = rmStall.LinesReceived

		// Phase 1b (recovery): restore a trusted leaf under the original CA and
		// bounce again; delivery must resume.
		fmt.Println("  restoring a trusted director leaf, then bouncing the director…")
		if err := rotateAndReload(orch, "subject", func() error {
			return orchestrator.RotateServerCert(certsDir, hosts)
		}); err != nil {
			return results.RunResult{}, err
		}
		if err := sleepWithinDeadline(settle); err != nil {
			return results.RunResult{}, err
		}

	default:
		return results.RunResult{}, fmt.Errorf("unknown rotation.mode %q", tc.Rotation.Mode)
	}

	// Phase 2 — wait for the post-rotation RESUME, then drain to stable. The
	// agent's reconnect is not instant: it must detect the dropped session and
	// (for a CA rollover) re-fetch /dl/cert.pem with jitter + backoff, so the
	// count legitimately sits flat at resumeBaseline for a while. Crucially the
	// stable-exit is gated on resume having been observed (count > resumeBaseline)
	// — otherwise that recovery gap looks "stable" and the drain bails before the
	// agent ever reconnects (a false failure). Until resume, we keep polling for
	// the full window; once resumed, six unchanged rounds means drained.
	drainTimeout := 3 * time.Minute
	if tc.Correctness.DrainSeconds > 0 {
		drainTimeout = time.Duration(tc.Correctness.DrainSeconds) * time.Second
	}
	fmt.Printf("  waiting for resume then draining (up to %s)…\n", drainTimeout)
	var lastCount int64
	stableRounds := 0
	resumedObserved := false
	// Clamp the drain to the overall run deadline so it can't poll past Options.Timeout.
	drainDeadline := time.Now().Add(drainTimeout)
	if drainDeadline.After(runDeadline) {
		drainDeadline = runDeadline
	}
	for time.Now().Before(drainDeadline) {
		if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			continue
		}
		fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
		if rm.LinesReceived > resumeBaseline && !resumedObserved {
			resumedObserved = true
			fmt.Println("    delivery resumed after rotation ✓")
		}
		if resumedObserved && rm.LinesReceived == lastCount && rm.LinesReceived > 0 {
			stableRounds++
			if stableRounds >= 6 {
				fmt.Println("    receiver stable — drained")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = rm.LinesReceived
	}

	recvMetrics, err := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
	}

	// Verdict: enough records overall, delivery resumed past the pre-rotation
	// baseline (a live reconnect, not just drained backlog), AND the receiver
	// raised no content failure. The reject case additionally required the stall,
	// already enforced inline above.
	gotEnough := recvMetrics.LinesReceived >= minRecv
	resumed := recvMetrics.LinesReceived > resumeBaseline
	recvOK := recvMetrics.Passed == nil || *recvMetrics.Passed
	passed := gotEnough && resumed && recvOK && stallFailure == ""
	var errs []string
	if stallFailure != "" {
		errs = append(errs, stallFailure)
	}
	if !recvOK {
		if len(recvMetrics.Errors) > 0 {
			errs = append(errs, recvMetrics.Errors...)
		} else {
			errs = append(errs, "receiver flagged a content failure")
		}
	}
	if !gotEnough {
		errs = append(errs, fmt.Sprintf("expected >= %s received records, got %s",
			formatCount(minRecv), formatCount(recvMetrics.LinesReceived)))
	}
	if !resumed {
		errs = append(errs, fmt.Sprintf(
			"delivery did not resume after rotation — %s records pre-rotation, %s at drain (agent never reconnected)",
			formatCount(resumeBaseline), formatCount(recvMetrics.LinesReceived),
		))
	}

	elapsed := time.Since(startTime).Seconds()
	fmt.Printf("  pre-rotation baseline: %s  final: %s\n", formatCount(resumeBaseline), formatCount(recvMetrics.LinesReceived))
	if passed {
		fmt.Printf("  director↔agent cert rotation (%s): PASSED ✓\n", tc.Rotation.Mode)
	} else {
		fmt.Printf("  director↔agent cert rotation (%s): FAILED ✗\n", tc.Rotation.Mode)
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesOut:        recvMetrics.BytesReceived,
		Passed:          &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}

	dir, err := r.saveResult(result, "")
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)

	return result, nil
}

// runDirectorAgentACLRotation drives the director↔agent ACL (allowed_ips)
// hot-reload rotation case. Unlike the cert-rotation driver it does NOT bounce
// the director: it rewrites the director's mounted config in place mid-run and
// relies on the director's refreshACL ticker (re-reads the config every
// acl.update_interval seconds) to apply the new allowlist live. The agent runs
// in a separate container (the `agent:` block), so its bench-network source IP
// — not a director-local address — is what the ACL admits or rejects.
//
//	expect: recover — start BLOCKED (initial allowed_ips excludes the agent → 0
//	                  records); confirm the block, rotate to an allowlist that
//	                  admits the agent, then require delivery to START.
//	expect: revoke  — start ALLOWED (records flow); rotate to an allowlist that
//	                  excludes the agent and require delivery to STOP (the next
//	                  /agent/vmf POST after the refresh is rejected).
func (r *Runner) runDirectorAgentACLRotation(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	// Initial (pre-rotation) config and the rotated config we swap in mid-run.
	// The driver edits ONLY acl.allowed_ips in this single config mid-run.
	initialSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	initialSrc, err = filepath.Abs(initialSrc)
	if err != nil {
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

	// Own the mounted config file: copy the initial config into tmpDir and point
	// the orchestrator at THAT, so the live mounted file is under our control and
	// we can rewrite it in place mid-run. (A non-templated config would otherwise
	// be bind-mounted straight from the read-only case source.)
	mountedSrc := filepath.Join(tmpDir, subject.ConfigFile())
	initialBytes, err := os.ReadFile(initialSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("reading initial config %s: %w", initialSrc, err)
	}
	if err := os.WriteFile(mountedSrc, initialBytes, 0o644); err != nil {
		return results.RunResult{}, fmt.Errorf("staging initial config: %w", err)
	}

	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}

	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    mountedSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	cleanup := []string{"bench-receiver", "bench-collector", "bench-subject-" + subject.Name, "bench-agent"}
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	sleepWithinDeadline := func(d time.Duration) error {
		rem := time.Until(runDeadline)
		if rem <= 0 {
			return fmt.Errorf("run timeout (%s) exceeded before the rotation wait completed", r.opts.Timeout)
		}
		if d > rem {
			return fmt.Errorf("run timeout (%s) exceeded during the rotation wait", r.opts.Timeout)
		}
		if err := sleepCtx(r.ctx, d); err != nil {
			return fmt.Errorf("interrupted: %w", err)
		}
		return nil
	}
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	minRecv := tc.Correctness.MinReceived
	if minRecv <= 0 {
		minRecv = 1
	}

	fmt.Println("  starting all services (agent dials into the director; receiver UP throughout)…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting services: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	if present, conclusive := subjectHasAgentPackage(orch.SubjectContainer()); conclusive && !present {
		return results.RunResult{}, fmt.Errorf(
			"subject image %s:%s has no baked vmetric-agent (/opt/vmetric/package/agent missing): "+
				"director↔agent ACL-rotation cases need an agent there — "+
				"mount one with the case's mounts: block",
			subject.Image, subject.Version,
		)
	}

	// patchAllowedIPs reads the live mounted config, overwrites acl.allowed_ips
	// (and only that key) at every `acl:` mapping, and rewrites the file in place.
	// In-place truncate+write keeps the bind-mounted inode (a rename would orphan
	// the mount) and advances the mtime — exactly what the director's refreshACL
	// change-detection keys on. Editing only allowed_ips means the rotation cannot
	// perturb anything else in the config, so the verdict is never confounded by
	// an unrelated diff.
	patchAllowedIPs := func(ips []string) error {
		raw, err := os.ReadFile(mountedSrc)
		if err != nil {
			return err
		}
		var root map[string]any
		if err := yaml.Unmarshal(raw, &root); err != nil {
			return fmt.Errorf("parsing director config: %w", err)
		}
		if n := setAllowedIPs(root, ips); n == 0 {
			return fmt.Errorf("no acl block found in director config %s — nothing to rotate", mountedSrc)
		}
		out, err := yaml.Marshal(root)
		if err != nil {
			return fmt.Errorf("re-marshaling director config: %w", err)
		}
		return os.WriteFile(mountedSrc, out, 0o644)
	}

	settle := time.Duration(tc.ACLRotation.SettleSecondsOrDefault()) * time.Second
	const aclLeak = 3 // tolerate a few in-flight records around the flip

	var passed bool
	var errs []string
	var beforeCount, finalCount int64

	switch tc.ACLRotation.Expect {
	case config.ACLRotationRecover:
		// Phase 0: confirm the agent is BLOCKED — the receiver count must stay at
		// ~0 across the baseline window. This proves the case really starts blocked
		// (otherwise "delivery after rotation" is vacuous). It also gives the agent
		// time to attempt and retry while denied.
		baseline := time.Duration(tc.ACLRotation.BaselineSecondsOrDefault()) * time.Second
		fmt.Printf("  confirming the agent is BLOCKED for %s (receiver must stay ~0)…\n", baseline)
		if err := sleepWithinDeadline(baseline); err != nil {
			return results.RunResult{}, err
		}
		rmBlocked, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("sampling receiver during the blocked window: %w", qerr)
		}
		fmt.Printf("    received while blocked: %s\n", formatCount(rmBlocked.LinesReceived))
		blockedOK := rmBlocked.LinesReceived <= aclLeak
		if !blockedOK {
			errs = append(errs, fmt.Sprintf(
				"agent was NOT blocked before rotation (%s records during the %s baseline) — the initial allowlist already admits it; the recover transition is untested",
				formatCount(rmBlocked.LinesReceived), baseline,
			))
		}

		// Phase 1: rotate to the allow config; the director's refreshACL must pick
		// it up within acl.update_interval and admit the agent.
		fmt.Println("  rotating director ACL to ADMIT the agent (acl.allowed_ips rewrite, no bounce)…")
		if err := patchAllowedIPs(tc.ACLRotation.AllowedIPs); err != nil {
			return results.RunResult{}, fmt.Errorf("rewriting director config for recover: %w", err)
		}
		if err := sleepWithinDeadline(settle); err != nil {
			return results.RunResult{}, err
		}

		// Phase 2: delivery must START. Drain until min_received or deadline.
		drainTimeout := 3 * time.Minute
		if tc.Correctness.DrainSeconds > 0 {
			drainTimeout = time.Duration(tc.Correctness.DrainSeconds) * time.Second
		}
		fmt.Printf("  waiting for delivery to start (receiver >= %s, up to %s)…\n", formatCount(minRecv), drainTimeout)
		drainDeadline := time.Now().Add(drainTimeout)
		if drainDeadline.After(runDeadline) {
			drainDeadline = runDeadline
		}
		for time.Now().Before(drainDeadline) {
			rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
			if qerr == nil {
				fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
				finalCount = rm.LinesReceived
				if rm.LinesReceived >= minRecv {
					break
				}
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		started := finalCount >= minRecv
		if !started {
			errs = append(errs, fmt.Sprintf(
				"delivery did not start after admitting the agent — %s records (expected >= %s); the ACL hot-reload did not take effect",
				formatCount(finalCount), formatCount(minRecv),
			))
		}
		passed = blockedOK && started

	case config.ACLRotationRevoke:
		// Phase 0: establish delivery — wait until the agent is enrolled and the
		// receiver count clears min_received.
		warmup := tc.WarmupOrDefault(30 * time.Second)
		initialBudget := min(warmup+3*time.Minute, time.Until(runDeadline))
		if initialBudget <= 0 {
			return results.RunResult{}, fmt.Errorf("run timeout (%s) exceeded before the initial delivery wait", r.opts.Timeout)
		}
		fmt.Printf("  waiting for initial delivery (receiver >= %s, up to %s)…\n", formatCount(minRecv), initialBudget)
		initialDeadline := time.Now().Add(initialBudget)
		established := false
		for time.Now().Before(initialDeadline) {
			rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
			if qerr == nil {
				fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
				if rm.LinesReceived >= minRecv {
					beforeCount = rm.LinesReceived
					established = true
					break
				}
			}
			if err := sleepCtx(r.ctx, 2*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if !established {
			return results.RunResult{}, fmt.Errorf(
				"agent never delivered the initial %s records — cannot test revocation (subject image %s:%s); "+
					"check that the case mounts an agent at /opt/vmetric/package/agent",
				formatCount(minRecv), subject.Image, subject.Version,
			)
		}
		fmt.Printf("  delivery established — %s records before revocation ✓\n", formatCount(beforeCount))

		// Phase 1: rotate to the block config; the next /agent/vmf POST after the
		// refresh must be rejected, so delivery STOPS.
		fmt.Println("  rotating director ACL to BLOCK the agent (acl.allowed_ips rewrite, no bounce)…")
		if err := patchAllowedIPs(tc.ACLRotation.AllowedIPs); err != nil {
			return results.RunResult{}, fmt.Errorf("rewriting director config for revoke: %w", err)
		}
		if err := sleepWithinDeadline(settle); err != nil {
			return results.RunResult{}, err
		}

		// Phase 2: confirm delivery STOPPED. Sample once after settle, then again
		// after a second settle; the count must not meaningfully advance between
		// the two post-rotation samples (a few in-flight records right at the flip
		// are tolerated, but no NEW records once the refresh has applied).
		rmAfter1, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("sampling receiver after revocation: %w", qerr)
		}
		if err := sleepWithinDeadline(settle); err != nil {
			return results.RunResult{}, err
		}
		rmAfter2, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			return results.RunResult{}, fmt.Errorf("re-sampling receiver after revocation: %w", qerr)
		}
		finalCount = rmAfter2.LinesReceived
		advanced := rmAfter2.LinesReceived - rmAfter1.LinesReceived
		fmt.Printf("  post-revocation: before=%s after1=%s after2=%s (Δ across the block window: %s)\n",
			formatCount(beforeCount), formatCount(rmAfter1.LinesReceived), formatCount(rmAfter2.LinesReceived), formatCount(advanced))
		// A negative delta means the receiver counter regressed (e.g. a restart or
		// metrics reset) — the monotonic-count assumption the "stopped" check rests
		// on no longer holds, so the result is inconclusive rather than a pass.
		stopped := advanced >= 0 && advanced <= aclLeak
		if advanced < 0 {
			errs = append(errs, fmt.Sprintf(
				"inconclusive: receiver count decreased after blocking the agent (after1=%s after2=%s) — the counter regressed, cannot confirm delivery stopped",
				formatCount(rmAfter1.LinesReceived), formatCount(rmAfter2.LinesReceived),
			))
		} else if !stopped {
			errs = append(errs, fmt.Sprintf(
				"delivery did NOT stop after blocking the agent (%s new records across the block window) — the ACL was not enforced on the live data path",
				formatCount(advanced),
			))
		}
		passed = stopped

	default:
		return results.RunResult{}, fmt.Errorf("unknown acl_rotation.expect %q", tc.ACLRotation.Expect)
	}

	if rm, qerr := r.queryReceiverMetrics(metricsPort, 30*time.Second); qerr == nil {
		finalCount = rm.LinesReceived
	}

	elapsed := time.Since(startTime).Seconds()
	if passed {
		fmt.Printf("  director↔agent ACL rotation (%s): PASSED ✓\n", tc.ACLRotation.Expect)
	} else {
		fmt.Printf("  director↔agent ACL rotation (%s): FAILED ✗\n", tc.ACLRotation.Expect)
	}

	result := results.RunResult{
		TestName:    tc.Name,
		Config:      configName,
		Subject:     subject.Name,
		Version:     subject.Version,
		Hardware:    hardwareID(),
		Timestamp:   startTime,
		DurationSec: elapsed,
		LinesOut:    finalCount,
		Passed:      &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}

	dir, err := r.saveResult(result, "")
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)

	return result, nil
}

// setAllowedIPs sets acl.allowed_ips = ips on every `acl:` mapping reachable in
// the decoded YAML tree (robust to env/cluster/node nesting), returning how many
// it patched. Only that one key is touched; everything else round-trips
// unchanged. Used by runDirectorAgentACLRotation to rotate the director's live
// allowlist in place.
func setAllowedIPs(node any, ips []string) int {
	count := 0
	switch n := node.(type) {
	case map[string]any:
		for k, v := range n {
			if k == "acl" {
				if aclMap, ok := v.(map[string]any); ok {
					seq := make([]any, len(ips))
					for i, s := range ips {
						seq[i] = s
					}
					aclMap["allowed_ips"] = seq
					count++
				}
			}
			count += setAllowedIPs(v, ips)
		}
	case []any:
		for _, e := range n {
			count += setAllowedIPs(e, ips)
		}
	}
	return count
}

// ===== director cluster driver ================================================

// dockerLogsAll returns the full combined logs of a container ("" on error).
func dockerLogsAll(container string) string {
	out, _ := readDockerLogsAll(container)
	return out
}

// readDockerLogsAll returns the full combined logs of a container, or why
// docker could not read them. Tests replace it.
var readDockerLogsAll = func(container string) (string, error) {
	out, err := exec.Command("docker", "logs", container).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker logs %s: %w: %s", container, err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// clusterNodeContainers returns the N node container names the cluster compose
// emits: bench-subject-<name>-1 .. -N (1-based, matching subject-1..N hostnames).
func clusterNodeContainers(subjectName string, n int) []string {
	cs := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		cs = append(cs, fmt.Sprintf("bench-subject-%s-%d", subjectName, i))
	}
	return cs
}

// containerRunning reports whether a docker container is currently running (not
// stopped/exited). Used so a STOPPED ex-leader (whose log buffer still holds its
// old "became leader" line) is never counted as the current leader. A container
// that docker cannot inspect counts as not running. A check that must not take
// that unknown state for a stopped node calls containerRunningState.
func containerRunning(container string) bool {
	running, err := containerRunningState(container)
	return err == nil && running
}

// containerRunningState reports whether a docker container is running, or why
// docker could not say. A container that does not exist, such as a spare node
// that never started, is not running, and that is not an error. Tests replace
// it.
var containerRunningState = func(container string) (bool, error) {
	out, err := exec.Command("docker", "inspect", "-f", "{{.State.Running}}", container).CombinedOutput()
	if err != nil {
		if strings.Contains(string(out), "No such object") || strings.Contains(string(out), "No such container") {
			return false, nil
		}
		return false, fmt.Errorf("docker inspect %s: %w: %s", container, err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)) == "true", nil
}

// clusterFormed reports whether every node logged cluster formation.
func clusterFormed(containers []string) bool {
	for _, c := range containers {
		if !strings.Contains(dockerLogsAll(c), "Cluster initially formed") {
			return false
		}
	}
	return true
}

// waitClusterReady polls until every node has formed the cluster AND a leader is
// elected, or the deadline passes / ctx is cancelled. Returns the leader index
// and whether ready — callers must check ctx.Err() after a not-ready result so
// an interrupt isn't misread as "cluster never formed".
func waitClusterReady(ctx context.Context, containers []string, deadline time.Time) (int, bool) {
	for time.Now().Before(deadline) {
		if clusterFormed(containers) {
			if l, ok := leaderExistsNow(containers); ok {
				return l, true
			}
		}
		if sleepCtx(ctx, 3*time.Second) != nil {
			break
		}
	}
	l, _ := leaderExistsNow(containers)
	return l, false
}

// agentlessDeviceOwner scans all nodes for the most recent agentless device
// placement and returns the owning node NAME (director node.name = "1".."N"), or
// "". The leader logs the FIRST placement in one of two forms depending on the
// code path that runs it:
//   - "Assigned new device {id} ({name}) to node {N}"        (NewDevice branch), or
//   - "Reassigned device {id} ({name}) from  to {N}"          (reassign branch,
//     empty source = initial placement).
//
// Both end with the target node name, so we recognize either and take the last
// whitespace token. (Failover is detected separately by clusterReassignedFrom,
// which matches the specific "from <owner> to" so it can't trip on either of these
// initial-placement lines.)
func agentlessDeviceOwner(containers []string) string {
	owner := ""
	for _, c := range containers {
		for _, line := range strings.Split(dockerLogsAll(c), "\n") {
			if strings.Contains(line, "Assigned new device") || strings.Contains(line, "Reassigned device") {
				if fields := strings.Fields(line); len(fields) > 0 {
					owner = fields[len(fields)-1]
				}
			}
		}
	}
	return owner
}

// agentlessDeliveryWait is how long the agentless failover waits for the
// receiver to get a new line, while the old owner is still down.
const agentlessDeliveryWait = 180 * time.Second

// waitCountGrows polls count until it returns more than before, or until the
// deadline. It returns the last count it read, and whether it grew. A count
// that cannot be read does not grow.
func waitCountGrows(ctx context.Context, count func() (int64, error), before int64, deadline time.Time, poll time.Duration) (int64, bool) {
	last := before
	for {
		if n, err := count(); err == nil {
			last = n
			if n > before {
				return n, true
			}
		}
		if !time.Now().Before(deadline) || sleepCtx(ctx, poll) != nil {
			return last, false
		}
	}
}

// judgeBlockedBeforeChange judges the receiver's count before a config_change
// pushes the changed config: delivery must be blocked, so at most leak lines
// may have arrived. It adds each failure to errs, and returns whether the run
// can go on. A count that can't be read is not 0: it would pass the check that
// delivery was blocked, and become the baseline that delivery must grow past
// after the change. So the run stops there.
func judgeBlockedBeforeChange(rm ReceiverMetrics, readErr error, leak int64, errs *[]string) bool {
	if readErr != nil {
		*errs = append(*errs, fmt.Sprintf("could not read the receiver's count before the config change, so it is not known whether delivery was blocked: %v", readErr))
		return false
	}
	fmt.Printf("  before config change: received=%s (expected ~0; target A is a dead endpoint)\n", formatCount(rm.LinesReceived))
	if rm.LinesReceived > leak {
		*errs = append(*errs, fmt.Sprintf(
			"delivery was not blocked before the change (%s received) — config A is not pointing at a dead target; the change is untested",
			formatCount(rm.LinesReceived),
		))
	}
	return true
}

// judgePipelineData judges a pipeline_data run on the receiver's final read:
// at least minRecv records arrived, and they passed the receiver's content
// check for required. It adds each failure to errs, and returns the final
// count and whether the read succeeded. When the read failed, it judges
// nothing else: an earlier answer leaves out the records that arrived after
// it, in its count and in its content check.
func judgePipelineData(final ReceiverMetrics, readErr error, minRecv int64, required string, errs *[]string) (int64, bool) {
	if readErr != nil {
		*errs = append(*errs, fmt.Sprintf("could not read the receiver's final count and content check, so it is not known whether the delivered pipeline applied: %v", readErr))
		return 0, false
	}
	if final.LinesReceived < minRecv {
		*errs = append(*errs, fmt.Sprintf(
			"delivered pipeline produced too few records at the receiver — %s received (expected >= %s); the VMF-delivered pipeline/library did not apply on the data path",
			formatCount(final.LinesReceived), formatCount(minRecv),
		))
	} else {
		fmt.Printf("  delivered pipeline produced %s record(s) at the receiver ✓\n", formatCount(final.LinesReceived))
	}

	// Honor the receiver's content check — required_substring is mandatory for
	// this scenario (validated in case.go), so the receiver always runs a
	// verdict. A nil verdict means the receiver never evaluated content (a
	// misconfiguration), which must fail rather than pass silently.
	switch {
	case final.Passed == nil:
		*errs = append(*errs, "receiver reported no content verdict despite required_substring being set (content was not validated)")
	case !*final.Passed:
		if len(final.Errors) > 0 {
			*errs = append(*errs, "receiver content check failed (delivered pipeline/library did not produce the expected value): "+strings.Join(final.Errors, "; "))
		} else {
			*errs = append(*errs, "receiver content check failed (delivered pipeline/library did not produce the expected value)")
		}
	default:
		fmt.Printf("  receiver content check passed (every record carries %q) ✓\n", required)
	}
	return final.LinesReceived, true
}

// countBeforeFailover reads the receiver's count once a stopped owner's last
// lines have arrived. Delivery must grow past it for the failover to count.
// When the count can't be read, it fails the action: it sets actionOK to false,
// adds the reason to errs, and returns false, so that delivery is not judged.
// Before, the run then compared with the baseline count, or with 0, so lines
// that arrived before the owner stopped could pass for lines that the new
// owner delivered.
func countBeforeFailover(count func() (int64, error), actionOK *bool, errs *[]string) (int64, bool) {
	n, err := count()
	if err != nil {
		*actionOK = false
		*errs = append(*errs, fmt.Sprintf("could not read the receiver's count after the owner stopped, so it is not known whether delivery resumed after the failover: %v", err))
		return 0, false
	}
	return n, true
}

const (
	// agentlessStopQuiet is how long the lines that a stopped owner had handed on take
	// to arrive.
	agentlessStopQuiet = 5 * time.Second
	// agentlessResumeLines is how many new lines show that delivery resumed. One could be
	// the last of what the old owner handed on.
	agentlessResumeLines = 3
)

// agentlessCollectingNow reports whether a node is ACTIVELY collecting from an
// agentless device right now: its recent logs show the collector forwarding
// records to the router ("Forwarded N log entries from device ... to router").
// This is the director-level proof that a deployed agent is delivering data to
// its owning node — independent of the downstream receiver (cluster E2E delivery
// is judged apart; see runDirectorClusterCorrectness agentless_failover).
func agentlessCollectingNow(container string) bool {
	return strings.Contains(dockerLogsSince(container, "30s"), "entries from device")
}

// ownerContainerOf returns the container of the subject's node owner, or "" when
// no owner is known.
func ownerContainerOf(subjectName, owner string) string {
	if owner == "" {
		return ""
	}
	return fmt.Sprintf("bench-subject-%s-%s", subjectName, owner)
}

// waitAgentlessCollecting waits until the agentless device is assigned to a node
// AND that owner is actively collecting (forwarding to the router). Returns the
// owner node name ("1".."N"), its container, and whether it became ready.
func waitAgentlessCollecting(ctx context.Context, subjectName string, containers []string, deadline time.Time) (string, string, bool) {
	for time.Now().Before(deadline) {
		if owner := agentlessDeviceOwner(containers); owner != "" {
			ownerContainer := ownerContainerOf(subjectName, owner)
			if agentlessCollectingNow(ownerContainer) {
				return owner, ownerContainer, true
			}
		}
		if sleepCtx(ctx, 5*time.Second) != nil {
			break
		}
	}
	// The owner did not collect in time. Name its container all the same, so
	// that the action can still stop it: an empty name made the stop fail, and
	// the case then reported that no failover happened, though none was tried.
	owner := agentlessDeviceOwner(containers)
	return owner, ownerContainerOf(subjectName, owner), false
}

// waitAgentlessCollectingExcluding waits until SOME node other than `exclude`
// (the stopped owner, identified by node name "1".."N") is actively collecting
// the agentless device — i.e. the device failed over and the new owner re-deployed
// and resumed collection. Returns the new owner's name, container, and readiness.
func waitAgentlessCollectingExcluding(ctx context.Context, containers []string, exclude string, deadline time.Time) (string, string, bool) {
	for time.Now().Before(deadline) {
		for i, c := range containers {
			name := strconv.Itoa(i + 1)
			if name == exclude {
				continue
			}
			if agentlessCollectingNow(c) {
				return name, c, true
			}
		}
		if sleepCtx(ctx, 5*time.Second) != nil {
			break
		}
	}
	return "", "", false
}

// waitDeviceCollectingExcluding waits until some node other than `exclude` logs
// `marker` in its recent window, returning that node's name and readiness. It is
// the device_failover analogue of waitAgentlessCollectingExcluding, but keys on a
// caller-supplied marker ("Starting event collection of") instead of "entries
// from device": DB and file collectors log the collect-start line every cycle
// even when a correct checkpoint resume forwards ZERO new records, so the
// rows-forwarded marker would never fire on a clean resume.
// waitDeviceCollecting waits until the placement device is assigned to a node AND
// that owner logs `marker` in its recent window — the device_failover baseline
// analogue of waitAgentlessCollecting. Returns the owner node name, its
// container, and readiness. Delivery to the receiver is a separate (soft) signal:
// a cluster collector device's route/sender may not be co-located with the
// collecting owner, so cross-node payload transport is a known data-plane gap.
func waitDeviceCollecting(ctx context.Context, subjectName string, containers []string, marker string, deadline time.Time) (string, string, bool) {
	for time.Now().Before(deadline) {
		if owner := agentlessDeviceOwner(containers); owner != "" {
			ownerContainer := ownerContainerOf(subjectName, owner)
			if strings.Contains(dockerLogsSince(ownerContainer, "30s"), marker) {
				return owner, ownerContainer, true
			}
		}
		if sleepCtx(ctx, 5*time.Second) != nil {
			break
		}
	}
	// The owner did not collect in time. Name its container all the same, so
	// that the action can still stop it: an empty name made the stop fail, and
	// the case then reported that no failover happened, though none was tried.
	owner := agentlessDeviceOwner(containers)
	return owner, ownerContainerOf(subjectName, owner), false
}

func waitDeviceCollectingExcluding(ctx context.Context, containers []string, exclude, marker string, deadline time.Time) (string, bool) {
	for time.Now().Before(deadline) {
		for i, c := range containers {
			name := strconv.Itoa(i + 1)
			if name == exclude {
				continue
			}
			if strings.Contains(dockerLogsSince(c, "30s"), marker) {
				return name, true
			}
		}
		if sleepCtx(ctx, 5*time.Second) != nil {
			break
		}
	}
	return "", false
}

// clusterReassignedFrom returns the "Reassigned device ... from <owner> to Y"
// failover line found across all nodes, and whether one exists. It matches the
// specific source node (the owner we stopped) so it can NOT be satisfied by the
// INITIAL placement, which the backend logs as "Reassigned device ... from  to N"
// (empty source) — that would make the failover assertion pass without a failover.
// clusterLogLineExcluding returns the first full-history log line containing
// needle on any node OTHER than exclude (a 1-based node name).
func clusterLogLineExcluding(containers []string, exclude, needle string) (string, bool) {
	for i, c := range containers {
		if strconv.Itoa(i+1) == exclude {
			continue
		}
		for _, line := range strings.Split(dockerLogsAll(c), "\n") {
			if strings.Contains(line, needle) {
				return strings.TrimSpace(line), true
			}
		}
	}
	return "", false
}

// clusterLogLineExcludingSince is clusterLogLineExcluding bounded to the log
// lines written since the given RFC3339 timestamp, so an earlier occurrence of
// the needle cannot satisfy a check that is about the disruption window.
func clusterLogLineExcludingSince(containers []string, exclude, needle, since string) (string, bool) {
	for i, c := range containers {
		if strconv.Itoa(i+1) == exclude {
			continue
		}
		for _, line := range strings.Split(dockerLogsSince(c, since), "\n") {
			if strings.Contains(line, needle) {
				return strings.TrimSpace(line), true
			}
		}
	}
	return "", false
}

func clusterReassignedFrom(containers []string, owner string) (string, bool) {
	needle := fmt.Sprintf("from %s to ", owner)
	for _, c := range containers {
		for _, line := range strings.Split(dockerLogsAll(c), "\n") {
			if strings.Contains(line, "Reassigned device") && strings.Contains(line, needle) {
				return strings.TrimSpace(line), true
			}
		}
	}
	return "", false
}

// dockerLogsSince returns a container's logs from the last `since` window (e.g.
// "30s") — used to read CURRENT cluster state, robust to stale history across
// restarts (full logs keep old "became leader" lines forever). since may also be
// a timestamp. Tests replace it.
var dockerLogsSince = func(container, since string) string {
	out, _ := exec.Command("docker", "logs", "--since", since, container).CombinedOutput()
	return string(out)
}

// leaderExistsNow reports whether the cluster currently has a leader and which
// node it is (1-based). It is robust to a SILENT leader: the elected leader logs
// "became leader on" once and then can go quiet for long stretches (followers, by
// contrast, disclaim every few seconds with "not cluster leader"), so a
// recent-window-only signal misses it.
//
// A node is the current leader when ALL of:
//   - it is running (a stopped ex-leader's old "became leader" line still sits in
//     docker's log buffer — exclude it);
//   - its full-history net leadership count is positive (more "became leader on"
//     than "is no longer the leader");
//   - it is NOT disclaiming leadership in the recent window — this rejects a
//     RESTARTED ex-leader that rejoined as a follower (its pre-restart "became
//     leader" line persists, but it now logs "not cluster leader" again).
//
// During quorum loss every survivor disclaims and no node holds net leadership →
// returns (0,false).
func leaderExistsNow(containers []string) (int, bool) {
	n, ok, _ := currentLeader(containers)
	return n, ok
}

// currentLeader is leaderExistsNow that also returns why it could not tell
// whether a node runs, or could not read a running node's full log. Such a
// node may be the leader, so a caller that must know that no node leads cannot
// take the error for "no leader". The error is returned only when no node it
// could read leads.
func currentLeader(containers []string) (int, bool, error) {
	var unread error
	for i, c := range containers {
		running, err := containerRunningState(c)
		if err != nil {
			unread = errors.Join(unread, fmt.Errorf("could not tell whether node %d runs: %w", i+1, err))
			continue
		}
		if !running {
			continue
		}
		full, err := readDockerLogsAll(c)
		if err != nil {
			unread = errors.Join(unread, fmt.Errorf("could not read node %d's log: %w", i+1, err))
			continue
		}
		net := strings.Count(full, "became leader on") - strings.Count(full, "is no longer the leader")
		if net <= 0 {
			continue
		}
		if strings.Contains(dockerLogsSince(c, "20s"), "not cluster leader") {
			continue // restarted ex-leader, now a follower
		}
		return i + 1, true, nil
	}
	return 0, false, unread
}

// electedLeaderSince reports whether any node logged a FRESH leader election
// ("became leader on") within the last `since` window — i.e. a (re-)election just
// happened. Returns the electing node index too.
func electedLeaderSince(containers []string, since string) (int, bool) {
	for i, c := range containers {
		if strings.Contains(dockerLogsSince(c, since), "became leader on") {
			return i + 1, true
		}
	}
	return 0, false
}

// reElection returns the node that logged "became leader on" after the restart
// of the leader began, or why no node did. A leader that is merely present
// after the restart does not show a re-election: it may be the old leader,
// back after the restart. The window starts 2 seconds before the restart, to
// allow for a difference between the host's clock and Docker's.
func reElection(containers []string, restartBegan time.Time) (int, string) {
	since := restartBegan.Add(-2 * time.Second).UTC().Format(time.RFC3339Nano)
	if n, ok := electedLeaderSince(containers, since); ok {
		return n, ""
	}
	return 0, "no node logged \"became leader on\" after the restart of the leader began, so the cluster did not elect a leader again"
}

// leaderWithoutQuorum is for the moment after the harness stopped `stopped` of
// the `total` nodes. That leaves the other nodes without a quorum, so no node
// may lead. It returns why it is wrong when a node still leads, or when it
// cannot read a running node's log, or "" when no node leads.
func leaderWithoutQuorum(containers []string, stopped, total int) string {
	n, ok, err := currentLeader(containers)
	if ok {
		return fmt.Sprintf("node %d still led with %d of %d nodes stopped, but the nodes left have no quorum, so no node may lead", n, stopped, total)
	}
	if err != nil {
		return fmt.Sprintf("could not tell whether a node still led with %d of %d nodes stopped: %v", stopped, total, err)
	}
	return ""
}

// pickFollowerAvoiding returns a 1-based node index that is neither the leader nor
// `avoid` (e.g. the generator's target node), falling back if none qualifies.
func pickFollowerAvoiding(leader, avoid, n int) int {
	for i := 1; i <= n; i++ {
		if i != leader && i != avoid {
			return i
		}
	}
	for i := 1; i <= n; i++ {
		if i != leader {
			return i
		}
	}
	return 1
}

// nodeHasClusterIP reports whether the node container currently has ip bound on one
// of its interfaces. The director leader adds the cluster IP at runtime (ip addr
// add), so it shows up as an "inet <ip>/<prefix>" line in `ip -o addr show`. Returns
// false if the address is absent OR the lookup fails (e.g. the container is down
// mid-restart).
func nodeHasClusterIP(container, ip string) bool {
	out, err := exec.Command("docker", "exec", container, "ip", "-o", "addr", "show").CombinedOutput()
	if err != nil {
		return false
	}
	return strings.Contains(string(out), "inet "+ip+"/")
}

// waitNodeHasClusterIP polls until the node holds ip, or the deadline passes /
// ctx is cancelled.
func waitNodeHasClusterIP(ctx context.Context, container, ip string, deadline time.Time) bool {
	for time.Now().Before(deadline) {
		if nodeHasClusterIP(container, ip) {
			return true
		}
		if sleepCtx(ctx, 3*time.Second) != nil {
			break
		}
	}
	return false
}

// runDirectorClusterCorrectness drives a multi-node director cluster: it brings up
// N director nodes (rendered one config per node via {{@.NodeID@}}), waits for the
// cluster to form and elect a leader, drives the case workload (a generator at
// subject-1 or an agentless endpoint), then performs the optional disruptive
// cluster.action and asserts the cluster recovers (re-elects a leader / fails a
// device over / regains quorum) while delivery continues.
func (r *Runner) runDirectorClusterCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s  (cluster: %d nodes, tls=%v, action=%q)\n",
		tc.Name, subject.Name, subject.Version, configName, tc.Cluster.Nodes, tc.Cluster.TLS, tc.Cluster.Action)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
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

	runCfg := orchestrator.RunConfig{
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
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	nodes := clusterNodeContainers(subject.Name, tc.Cluster.Nodes)
	cleanup := append([]string{"bench-receiver", "bench-collector", "bench-agent"}, nodes...)
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)

	minRecv := tc.Correctness.MinReceived
	if minRecv <= 0 {
		minRecv = 1
	}

	fmt.Printf("  starting %d-node cluster + workload…\n", tc.Cluster.Nodes)
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting cluster: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	// Phase 1: wait for the cluster to FORM + elect a leader (slow — JetStream
	// quorum stabilization). Budget the case warmup (clusters need ~90-120s).
	warmup := tc.WarmupOrDefault(120 * time.Second)
	formDeadline := time.Now().Add(warmup)
	if formDeadline.After(runDeadline) {
		formDeadline = runDeadline
	}
	fmt.Printf("  waiting for cluster to form + elect a leader (up to %s)…\n", time.Until(formDeadline).Round(time.Second))
	leader, ready := waitClusterReady(r.ctx, nodes, formDeadline)

	var passed bool
	var errs []string
	var finalCount int64

	if !ready {
		errs = append(errs, fmt.Sprintf("cluster did not form/elect a leader within %s (formed=%v leaderIdx=%d)", warmup, clusterFormed(nodes), leader))
		passed = false
	} else {
		fmt.Printf("  cluster formed; leader = node %d\n", leader)

		// Phase 2: baseline. Two shapes:
		//  - agentless cases assert at the DIRECTOR level — the device deploys and the
		//    OWNING node collects (forwards to the router). Downstream receiver delivery
		//    is NOT the baseline gate here: cluster agentless E2E delivery has a known
		//    gap (a router job can be processed on a different node than the one that
		//    wrote the payload, and cross-node payload object-store reads can return
		//    NotFound → "payload evicted"), so it is logged as a soft signal only.
		//  - all other cases assert downstream receiver delivery reaches min_received
		//    (the tcp "direct path" delivers reliably in a cluster).
		drainTimeout := 3 * time.Minute
		if tc.Correctness.DrainSeconds > 0 {
			drainTimeout = time.Duration(tc.Correctness.DrainSeconds) * time.Second
		}
		drainDeadline := time.Now().Add(drainTimeout)
		if drainDeadline.After(runDeadline) {
			drainDeadline = runDeadline
		}

		isAgentless := tc.Cluster.Action == "agentless_failover"
		isClusterIP := tc.Cluster.Action == "cluster_ip_failover"
		isDeviceFailover := tc.Cluster.Action == "device_failover" || tc.Cluster.Action == "owner_pause_fence"
		var baselineOK bool
		var owner, ownerContainer string

		if isAgentless {
			fmt.Printf("  baseline: waiting for the agentless device to deploy + collect (up to %s)…\n", time.Until(drainDeadline).Round(time.Second))
			owner, ownerContainer, baselineOK = waitAgentlessCollecting(r.ctx, subject.Name, nodes, drainDeadline)
			if baselineOK {
				fmt.Printf("  agentless device deployed; owner = node %s (%s), collecting ✓\n", owner, ownerContainer)
			} else {
				errs = append(errs, "agentless device did not deploy/collect on any node during baseline")
			}
			r.sampleDelivery(metricsPort, 0) // soft: downstream E2E delivery (see note above)
		} else if isDeviceFailover {
			// A placement collector device (DB / file). The baseline is the
			// director-level proof — the device is assigned to ONE node and that
			// owner runs a collect cycle. Receiver delivery is a SOFT signal: a
			// cluster collector device's route/sender may not be co-located with
			// the collecting owner, so cross-node payload transport is a known
			// data-plane gap (the same one agentless_failover soft-logs). The hard
			// verdict is single-owner placement + automatic failover + resume.
			fmt.Printf("  baseline: waiting for the device to be placed + run a collect cycle (up to %s)…\n", time.Until(drainDeadline).Round(time.Second))
			owner, ownerContainer, baselineOK = waitDeviceCollecting(r.ctx, subject.Name, nodes, "Starting event collection of", drainDeadline)
			if baselineOK {
				fmt.Printf("  device placed; owner = node %s (%s), collecting ✓\n", owner, ownerContainer)
			} else {
				errs = append(errs, "device was not placed / did not run a collect cycle on any node during baseline")
			}
			if rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second); qerr == nil {
				finalCount = rm.LinesReceived
				fmt.Printf("  (soft) baseline delivery: %s\n", formatCount(finalCount))
			}
		} else if isClusterIP {
			// The VIP test's baseline is simply a formed cluster with a leader (already
			// asserted by waitClusterReady above). Downstream delivery is a SOFT signal
			// here — logged, not gated — so the verdict isolates VIP placement/migration
			// from cluster data-plane behavior.
			baselineOK = true
			if rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second); qerr == nil {
				finalCount = rm.LinesReceived
				fmt.Printf("  (soft) baseline delivery: %s\n", formatCount(finalCount))
			}
		} else {
			fmt.Printf("  baseline: waiting for delivery (receiver >= %s, up to %s)…\n", formatCount(minRecv), time.Until(drainDeadline).Round(time.Second))
			for time.Now().Before(drainDeadline) {
				if rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second); qerr == nil {
					finalCount = rm.LinesReceived
					fmt.Printf("    received: %s\n", formatCount(finalCount))
					if finalCount >= minRecv {
						break
					}
				}
				if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}
			}
			baselineOK = finalCount >= minRecv
			if !baselineOK {
				errs = append(errs, fmt.Sprintf("baseline delivery did not reach min_received (%s < %s)", formatCount(finalCount), formatCount(minRecv)))
			}
		}

		// Phase 3: the disruptive action + recovery assertion.
		actionOK := true
		settle := time.Duration(tc.Cluster.SettleOrDefault()) * time.Second
		switch tc.Cluster.Action {
		case "":
			// baseline only — already asserted (form + leader + flow).
		case "restart_follower":
			// Restart a follower that is NOT node 1 (the generator's target), so the
			// data path stays up and we test pure follower churn.
			follower := pickFollowerAvoiding(leader, 1, tc.Cluster.Nodes)
			fmt.Printf("  restarting FOLLOWER node %d (%s)…\n", follower, nodes[follower-1])
			if rerr := exec.Command("docker", "restart", "-t", "10", nodes[follower-1]).Run(); rerr != nil {
				actionOK = false
				errs = append(errs, fmt.Sprintf("docker restart %s failed: %v (disruption did not happen)", nodes[follower-1], rerr))
			}
			if err := sleepCtx(r.ctx, settle); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
			if _, ok := leaderExistsNow(nodes); !ok {
				actionOK = false
				errs = append(errs, "no leader after restarting a follower (cluster unexpectedly lost leadership)")
			} else {
				fmt.Println("  cluster still has a leader after the follower restart ✓")
			}
			r.sampleDelivery(metricsPort, finalCount)
		case "restart_leader":
			fmt.Printf("  restarting LEADER node %d (%s)…\n", leader, nodes[leader-1])
			// A leader restart must make the cluster elect a leader again, so a
			// node must log "became leader on" after the restart began. The
			// election can come while docker restart still runs, so the window
			// starts when the restart begins, not when it ends.
			restartBegan := time.Now()
			if rerr := exec.Command("docker", "restart", "-t", "10", nodes[leader-1]).Run(); rerr != nil {
				actionOK = false
				errs = append(errs, fmt.Sprintf("docker restart %s failed: %v (disruption did not happen)", nodes[leader-1], rerr))
			}
			if err := sleepCtx(r.ctx, settle); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
			if elIdx, why := reElection(nodes, restartBegan); why != "" {
				actionOK = false
				errs = append(errs, why)
			} else {
				fmt.Printf("  re-election after leader restart: node %d became leader ✓\n", elIdx)
			}
			r.sampleDelivery(metricsPort, finalCount)
		case "stop_two_recover":
			// Stop a quorum-removing majority of the highest-index nodes (keep node 1 =
			// subject-1, the generator target, up). For N nodes quorum is N/2+1, so
			// stopping ceil(N/2) nodes leaves the survivors below quorum (no leader) —
			// stopping a fixed two would NOT lose quorum for N>3. Then restart them and
			// assert the cluster regains quorum and elects a leader.
			toStop := (tc.Cluster.Nodes + 1) / 2
			var stopped []string
			for i := 0; i < toStop; i++ {
				stopped = append(stopped, nodes[tc.Cluster.Nodes-1-i])
			}
			fmt.Printf("  stopping %d/%d nodes (%s) to lose quorum…\n", len(stopped), tc.Cluster.Nodes, strings.Join(stopped, ", "))
			for _, c := range stopped {
				if serr := exec.Command("docker", "stop", "-t", "10", c).Run(); serr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker stop %s failed: %v (disruption did not happen)", c, serr))
				}
			}
			if err := sleepCtx(r.ctx, settle); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
			if why := leaderWithoutQuorum(nodes, len(stopped), tc.Cluster.Nodes); why != "" {
				actionOK = false
				errs = append(errs, why)
			} else {
				fmt.Printf("  quorum lost (no leader with %d/%d nodes down), as expected ✓\n", len(stopped), tc.Cluster.Nodes)
			}
			fmt.Println("  restarting the stopped nodes to restore quorum…")
			for _, c := range stopped {
				if serr := exec.Command("docker", "start", c).Run(); serr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker start %s failed: %v", c, serr))
				}
			}
			recDeadline := time.Now().Add(warmup)
			if recDeadline.After(runDeadline) {
				recDeadline = runDeadline
			}
			fmt.Printf("  waiting for cluster to recover + re-elect a leader (up to %s)…\n", time.Until(recDeadline).Round(time.Second))
			l2, ok2 := waitClusterReady(r.ctx, nodes, recDeadline)
			if !ok2 {
				actionOK = false
				errs = append(errs, fmt.Sprintf("cluster did not recover a leader after restarting the two nodes (leaderIdx=%d)", l2))
			} else {
				fmt.Printf("  cluster recovered; leader = node %d ✓\n", l2)
			}
		case "agentless_failover":
			// owner/ownerContainer were resolved in the baseline phase.
			if owner == "" {
				actionOK = false
				errs = append(errs, "could not determine the agentless device owner (no 'Assigned new device'/'Reassigned device' log) — failover untestable")
			} else {
				// STOP the owner, wait past the heartbeat timeout for the leader to
				// reassign the device, THEN start it again. A plain `docker restart`
				// brings the node back within its ~10s graceful-stop window — shorter
				// than the ~15s heartbeat timeout — so the leader may never see it as
				// down and never reassign. The stop/wait/start sequence guarantees the
				// owner is down long enough, while still returning the cluster to full
				// strength afterwards (matching "the node that starts the agentless
				// machine gets restarted").
				fmt.Printf("  agentless device owner = node %s (%s); stopping it to force a failover…\n", owner, ownerContainer)
				if serr := exec.Command("docker", "stop", "-t", "10", ownerContainer).Run(); serr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker stop %s failed: %v (disruption did not happen)", ownerContainer, serr))
				}
				// Lines the owner had handed on still arrive for a moment after it stops,
				// and they would pass for a new owner's lines. So the count that delivery
				// must grow past is read once they have arrived.
				if err := sleepCtx(r.ctx, agentlessStopQuiet); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}
				count := func() (int64, error) {
					rm, err := r.queryReceiverMetrics(metricsPort, 10*time.Second)
					if err != nil {
						return 0, err
					}
					return rm.LinesReceived, nil
				}
				preFailover, countRead := countBeforeFailover(count, &actionOK, &errs)
				fmt.Printf("  waiting %s for the leader to detect the down node and reassign the device…\n", settle)
				if err := sleepCtx(r.ctx, settle); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}

				// HARD 1: the device is reassigned AWAY FROM the stopped owner — the
				//   automatic ownership failover the case exists to prove ("the new owner is
				//   another node automatically").
				if line, ok := clusterReassignedFrom(nodes, owner); ok {
					fmt.Printf("  failover observed: %s\n", line)
				} else {
					actionOK = false
					errs = append(errs, fmt.Sprintf("no device reassignment ('Reassigned device ... from %s to Y') after the owning node went down — failover did not happen", owner))
				}
				// HARD 2: a leader still exists (the cluster stayed healthy across the loss).
				if _, ok := leaderExistsNow(nodes); !ok {
					actionOK = false
					errs = append(errs, "no leader after the owning node went down")
				}
				collectDeadline := time.Now().Add(settle + 90*time.Second)
				if collectDeadline.After(runDeadline) {
					collectDeadline = runDeadline
				}
				if newOwner, _, ok := waitAgentlessCollectingExcluding(r.ctx, nodes, owner, collectDeadline); ok {
					fmt.Printf("  (soft) a surviving node (%s) is collecting the device after failover ✓\n", newOwner)
				} else {
					fmt.Println("  (soft) no survivor observed collecting within the window")
				}
				// HARD 3: delivery resumes, while the old owner is still down. The
				//   endpoint goes on adding lines to the file that the agent reads, so
				//   the receiver must get more lines than it had when the owner stopped.
				//   A device that moved but delivers nothing is a failed failover, and
				//   the old owner's return must not be what brings the lines.
				deliveryDeadline := time.Now().Add(agentlessDeliveryWait)
				if deliveryDeadline.After(runDeadline) {
					deliveryDeadline = runDeadline
				}
				// Without a count from when the owner stopped, there is nothing for
				// delivery to grow past, and the action failed above.
				if !countRead {
					fmt.Println("  delivery after the failover not judged: the count from when the owner stopped could not be read")
				} else if got, ok := waitCountGrows(r.ctx, count, preFailover+agentlessResumeLines-1, deliveryDeadline, 5*time.Second); ok {
					fmt.Printf("  delivery resumed after the failover: %s lines, %s when the owner stopped ✓\n", formatCount(got), formatCount(preFailover))
				} else {
					actionOK = false
					errs = append(errs, fmt.Sprintf("delivery did not resume after the failover: the receiver has %s lines, and it had %s when the owner stopped", formatCount(got), formatCount(preFailover)))
				}
				// Bring the owner back so the cluster returns to full strength.
				fmt.Printf("  starting node %s again to restore the cluster…\n", ownerContainer)
				if serr := exec.Command("docker", "start", ownerContainer).Run(); serr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker start %s failed: %v", ownerContainer, serr))
				}
			}
		case "device_failover":
			// Generalized placement-device failover (DB / file). The baseline branch
			// above already set owner/ownerContainer; re-confirm the current owner
			// here before the disruption. Receiver delivery is a SOFT signal — a
			// DB/file device's route/sender may not be co-located with the collecting
			// owner, the same cross-node data-plane gap agentless_failover soft-logs —
			// so the verdict is passed = baselineOK && actionOK (below), not gated on
			// delivery.
			owner = agentlessDeviceOwner(nodes)
			if owner == "" {
				actionOK = false
				errs = append(errs, "could not determine the placement device owner (no 'Assigned/Reassigned device' log) — failover untestable")
			} else {
				ownerContainer = ownerContainerOf(subject.Name, owner)
				preFailover := finalCount
				fmt.Printf("  placement device owner = node %s (%s); stopping it to force a failover…\n", owner, ownerContainer)

				// STOP (not restart): the owner must stay down past the ~15s
				// heartbeat timeout so the leader reassigns; start it again after.
				if serr := exec.Command("docker", "stop", "-t", "10", ownerContainer).Run(); serr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker stop %s failed: %v (disruption did not happen)", ownerContainer, serr))
				}
				fmt.Printf("  waiting %s for the leader to detect the down node and reassign the device…\n", settle)
				if err := sleepCtx(r.ctx, settle); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}

				// Reassignment log (informational). The leader logs "Reassigned
				// device ... from <owner> to Y" when the OWNER was a follower. When
				// the owner was ALSO the leader (placement can land there), the
				// newly elected leader may log a fresh "Assigned new device ... to Y"
				// instead — so the absence of a "from <owner>" line is NOT a
				// failure. HARD 1 below (a survivor actively collecting the device on
				// a node != owner) is the robust, placement-form-independent proof
				// that the device failed over.
				if line, ok := clusterReassignedFrom(nodes, owner); ok {
					fmt.Printf("  failover observed: %s\n", line)
				} else {
					fmt.Printf("  (note) no 'Reassigned ... from %s to Y' line (owner was likely the leader; relying on the survivor-collecting proof below)\n", owner)
				}
				// HARD 1: a survivor (node != stopped owner) actually RAN a poll cycle
				//   on the reassigned device — proving the device failed over AND the
				//   new owner resumed from the persisted checkpoint (a clean DB/file
				//   resume forwards 0 new records, so key on the collect-start line,
				//   not rows-forwarded). Checked while the old owner is still down so
				//   placement is firmly on the survivor.
				collectDeadline := time.Now().Add(settle + 90*time.Second)
				if collectDeadline.After(runDeadline) {
					collectDeadline = runDeadline
				}
				if newOwner, ok := waitDeviceCollectingExcluding(r.ctx, nodes, owner, "Starting event collection of", collectDeadline); ok {
					fmt.Printf("  survivor node %s re-homed the device and ran a poll cycle ✓\n", newOwner)
				} else {
					actionOK = false
					errs = append(errs, "no survivor ran a collection cycle after failover — device did not fail over")
				}
				// HARD 2: a leader still exists after the loss (cluster stayed healthy).
				if _, ok := leaderExistsNow(nodes); !ok {
					actionOK = false
					errs = append(errs, "no leader after the owning node went down")
				}

				// Restore full strength.
				fmt.Printf("  starting node %s again to restore the cluster…\n", ownerContainer)
				if serr := exec.Command("docker", "start", ownerContainer).Run(); serr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker start %s failed: %v", ownerContainer, serr))
				}
				r.sampleDelivery(metricsPort, preFailover)
			}
		case "owner_pause_fence":
			// The zombie-owner case the ownership lease exists for. Pausing the
			// owner's container freezes the process: no device heartbeats, no lease
			// renewals, but the container stays "running" and, when unpaused, the
			// process resumes with a stale device map still naming it the owner.
			// Without the lease it would keep collecting next to the survivor.
			owner = agentlessDeviceOwner(nodes)
			if owner == "" {
				actionOK = false
				errs = append(errs, "could not determine the placement device owner (no 'Assigned/Reassigned device' log) — fence untestable")
			} else {
				ownerContainer = ownerContainerOf(subject.Name, owner)
				preFailover := finalCount
				fmt.Printf("  placement device owner = node %s (%s); pausing it to freeze heartbeats and lease renewals…\n", owner, ownerContainer)
				pausedAt := time.Now().UTC()
				if perr := exec.Command("docker", "pause", ownerContainer).Run(); perr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker pause %s failed: %v (disruption did not happen)", ownerContainer, perr))
				}
				fmt.Printf("  waiting %s for the leader to reassign and a survivor to take the ownership lease…\n", settle)
				if err := sleepCtx(r.ctx, settle); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}

				// HARD 1: a survivor ran a collect cycle on the device while the owner
				// was frozen — the device failed over.
				collectDeadline := time.Now().Add(settle + 90*time.Second)
				if collectDeadline.After(runDeadline) {
					collectDeadline = runDeadline
				}
				newOwner, reHomed := waitDeviceCollectingExcluding(r.ctx, nodes, owner, "Starting event collection of", collectDeadline)
				if reHomed {
					fmt.Printf("  survivor node %s re-homed the device and ran a poll cycle ✓\n", newOwner)
				} else {
					actionOK = false
					errs = append(errs, "no survivor ran a collection cycle while the owner was paused — device did not fail over")
				}
				// HARD 2: the survivor took the ownership lease, not merely the map slot.
				// Bounded to the disruption window: a lease taken during the initial
				// placement churn, before the pause, must not satisfy this.
				if line, ok := clusterLogLineExcludingSince(nodes, owner, "Acquired ownership lease for device", pausedAt.Format(time.RFC3339)); ok {
					fmt.Printf("  lease taken over: %s\n", line)
				} else {
					actionOK = false
					errs = append(errs, "no survivor logged 'Acquired ownership lease for device' — the lease did not change hands")
				}
				// HARD 3: a leader still exists.
				if _, ok := leaderExistsNow(nodes); !ok {
					actionOK = false
					errs = append(errs, "no leader while the owning node was paused")
				}

				// Thaw the zombie. It wakes believing it owns the device.
				unpausedAt := time.Now().UTC()
				fmt.Printf("  unpausing node %s (%s); it must fence itself instead of collecting…\n", owner, ownerContainer)
				if uerr := exec.Command("docker", "unpause", ownerContainer).Run(); uerr != nil {
					actionOK = false
					errs = append(errs, fmt.Sprintf("docker unpause %s failed: %v", ownerContainer, uerr))
				}
				// HARD 4: the old owner gives the device up within the settle window,
				// and its lease bookkeeping says so. Two paths are legitimate: the
				// lease keeper's renew tick finds the key taken over and fences
				// ("lost on node"), or the 1s placement gate sees the map naming the
				// survivor first, stops the collector, and the revision-checked
				// release refuses to touch the survivor's lease ("was not released").
				// A successful "Released ownership lease" here would mean the old
				// revision was still current, i.e. nobody took the lease — a failure.
				fenceDeadline := time.Now().Add(settle)
				if fenceDeadline.After(runDeadline) {
					fenceDeadline = runDeadline
				}
				fenced := false
				for time.Now().Before(fenceDeadline) {
					logs := dockerLogsSince(ownerContainer, unpausedAt.Format(time.RFC3339))
					if strings.Contains(logs, "Ownership lease for device") &&
						(strings.Contains(logs, "lost on node "+owner) || strings.Contains(logs, "was not released by node "+owner)) {
						fenced = true
						break
					}
					if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
						return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
					}
				}
				if fenced {
					fmt.Printf("  old owner node %s fenced itself after unpause ✓\n", owner)
				} else {
					actionOK = false
					errs = append(errs, fmt.Sprintf("old owner node %s did not log the ownership-lease fence (lost / not released) within %s of being unpaused", owner, settle))
				}
				if strings.Contains(dockerLogsSince(ownerContainer, unpausedAt.Format(time.RFC3339)), "Released ownership lease for device") {
					actionOK = false
					errs = append(errs, fmt.Sprintf("old owner node %s released the ownership lease with its stale revision after unpause — the survivor never held it", owner))
				}
				// SOFT: whether the zombie managed a poll between waking and fencing.
				// Bounded by the renew tick, harmless for cursor-based devices (the
				// cursor lives in the replicated bucket), but worth knowing.
				if strings.Contains(dockerLogsSince(ownerContainer, unpausedAt.Format(time.RFC3339)), "Starting event collection of") {
					fmt.Printf("  (soft) old owner ran one poll cycle between waking and fencing\n")
				} else {
					fmt.Printf("  (soft) old owner ran no poll cycle after waking ✓\n")
				}
				// HARD: the fenced owner must not re-acquire while the survivor holds it.
				if err := sleepCtx(r.ctx, 20*time.Second); err != nil {
					return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
				}
				if strings.Contains(dockerLogsSince(ownerContainer, unpausedAt.Format(time.RFC3339)), "Acquired ownership lease for device") {
					actionOK = false
					errs = append(errs, fmt.Sprintf("old owner node %s re-acquired the ownership lease after being fenced while a survivor owned the device", owner))
				} else {
					fmt.Printf("  old owner node %s did not re-acquire the lease ✓\n", owner)
				}
				r.sampleDelivery(metricsPort, preFailover)
			}
		case "cluster_ip_failover":
			// The elected leader must hold the virtual IP; followers must not. Then
			// restart the leader and assert the IP migrates to the newly elected leader
			// (and the old leader, now a follower, no longer holds it).
			vip := tc.Cluster.IP
			ipDeadline := time.Now().Add(settle)
			if ipDeadline.After(runDeadline) {
				ipDeadline = runDeadline
			}
			fmt.Printf("  asserting leader node %d holds the cluster IP %s…\n", leader, vip)
			if !waitNodeHasClusterIP(r.ctx, nodes[leader-1], vip, ipDeadline) {
				actionOK = false
				errs = append(errs, fmt.Sprintf("leader node %d did not bind the cluster IP %s", leader, vip))
			} else {
				fmt.Printf("  leader holds %s ✓\n", vip)
			}
			for i, c := range nodes {
				if i+1 != leader && nodeHasClusterIP(c, vip) {
					actionOK = false
					errs = append(errs, fmt.Sprintf("follower node %d also holds the cluster IP %s (should be leader-only)", i+1, vip))
				}
			}
			// STOP the leader (not `docker restart`): a restart's brief downtime can be
			// shorter than the RAFT election window, letting the same node regain
			// leadership so the VIP never actually moves (and the "released" check below
			// would be skipped). Stopping it guarantees a DIFFERENT survivor wins and
			// binds the VIP; we then start it again and assert it rejoined WITHOUT the IP.
			oldLeader := leader
			fmt.Printf("  stopping LEADER node %d (%s) to force the cluster IP to migrate…\n", oldLeader, nodes[oldLeader-1])
			if serr := exec.Command("docker", "stop", "-t", "10", nodes[oldLeader-1]).Run(); serr != nil {
				actionOK = false
				errs = append(errs, fmt.Sprintf("docker stop %s failed: %v (disruption did not happen)", nodes[oldLeader-1], serr))
			}
			if err := sleepCtx(r.ctx, settle); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
			newLeader, haveLeader := leaderExistsNow(nodes)
			switch {
			case !haveLeader:
				actionOK = false
				errs = append(errs, "no leader elected among survivors after stopping the leader (cluster IP cannot migrate)")
			case newLeader == oldLeader:
				// The stopped node is excluded by leaderExistsNow (containerRunning);
				// reaching here would mean leadership never actually moved.
				actionOK = false
				errs = append(errs, fmt.Sprintf("leadership did not move off the stopped node %d", oldLeader))
			default:
				fmt.Printf("  new leader = node %d\n", newLeader)
				migDeadline := time.Now().Add(settle)
				if migDeadline.After(runDeadline) {
					migDeadline = runDeadline
				}
				if !waitNodeHasClusterIP(r.ctx, nodes[newLeader-1], vip, migDeadline) {
					actionOK = false
					errs = append(errs, fmt.Sprintf("cluster IP %s did not migrate to the new leader (node %d)", vip, newLeader))
				} else {
					fmt.Printf("  cluster IP %s migrated to node %d ✓\n", vip, newLeader)
				}
			}
			// Bring the old leader back; it must rejoin as a follower WITHOUT the VIP.
			fmt.Printf("  starting node %s again to restore the cluster…\n", nodes[oldLeader-1])
			if serr := exec.Command("docker", "start", nodes[oldLeader-1]).Run(); serr != nil {
				actionOK = false
				errs = append(errs, fmt.Sprintf("docker start %s failed: %v", nodes[oldLeader-1], serr))
			} else {
				// Brief wait for the container to come up: a fresh start wipes the netns
				// and a follower never binds the VIP, so it must be absent. Check soon
				// (before any later re-election could legitimately move leadership back).
				if d := time.Until(runDeadline); d > 0 {
					if err := sleepCtx(r.ctx, min(10*time.Second, d)); err != nil {
						return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
					}
				}
				if nodeHasClusterIP(nodes[oldLeader-1], vip) {
					actionOK = false
					errs = append(errs, fmt.Sprintf("restarted node %d (former leader) holds the cluster IP %s despite being a follower", oldLeader, vip))
				} else {
					fmt.Printf("  former leader node %d does not hold the cluster IP ✓\n", oldLeader)
				}
			}
			r.sampleDelivery(metricsPort, finalCount)
		}

		passed = baselineOK && actionOK
	}

	rm, qerr := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if qerr == nil {
		finalCount = rm.LinesReceived
		// device_failover: receiver delivery is a SOFT signal. A cluster collector
		// device's route/sender may run on a different node than the collecting
		// owner, so cross-node payload transport is a known data-plane gap
		// (mem:// → not-found, natsobj → evicted) — the same gap agentless_failover
		// soft-logs. When delivery DOES happen (owner co-located with the router),
		// the receiver's dedup verdict shows the resumed cursor did not re-deliver;
		// log it either way. Only the duplicates of a device_failover case that
		// sets validate_dedup fail the run, below: the gap loses lines, but it
		// does not send any twice.
		if tc.Cluster != nil && (tc.Cluster.Action == "device_failover" || tc.Cluster.Action == "owner_pause_fence") {
			switch {
			case rm.Passed != nil && !*rm.Passed:
				fmt.Printf("  (soft) post-failover delivery correctness: FAILED — known cluster cross-node data-plane gap (%s)\n", strings.Join(rm.Errors, "; "))
			case finalCount > 0:
				fmt.Printf("  (soft) post-failover delivery: %s delivered, receiver dedup clean (resumed cursor did not re-deliver)\n", formatCount(finalCount))
			default:
				fmt.Println("  (soft) post-failover delivery: 0 at the receiver (owner not co-located with router — known cluster data-plane gap)")
			}
		}
	}
	if tc.Cluster != nil && tc.Cluster.Action == "device_failover" && tc.Correctness.ValidateDedup {
		if why := failoverDuplicates(tc.Correctness, rm, qerr); why != "" {
			passed = false
			errs = append(errs, why)
			fmt.Printf("  ✗ %s\n", why)
		} else {
			fmt.Printf("  duplicates at the receiver: %s, within what the case allows ✓\n", formatCount(rm.Duplicates))
		}
	}

	// Cluster resource usage: the collector samples every node container and
	// sums them per tick, so these figures are the whole cluster's footprint.
	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	elapsed := time.Since(startTime).Seconds()
	if passed {
		fmt.Printf("  director cluster (%s): PASSED ✓\n", clusterActionLabel(tc.Cluster.Action))
	} else {
		fmt.Printf("  director cluster (%s): FAILED ✗\n", clusterActionLabel(tc.Cluster.Action))
		// On failure, dump a short tail of each node's log to aid diagnosis.
		for _, c := range nodes {
			out, _ := exec.Command("docker", "logs", "--tail", "12", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB (cluster total)\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		LinesOut:        finalCount,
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
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// failoverDuplicates judges the receiver's duplicates for a device_failover
// case that sets validate_dedup. A new owner that starts the device from the
// beginning, instead of from the saved position, sends lines again, and the
// receiver counts them as duplicates. The case may allow a few duplicates for
// lines that were on their way during the handover: max_overdelivery_pct of
// the unique lines. Without it, no duplicate is allowed. It returns why the
// duplicates fail the case, or "" when they do not. A receiver that could not
// be read fails the case too, because its duplicates are not known.
func failoverDuplicates(c config.CorrectnessConfig, rm ReceiverMetrics, readErr error) string {
	if !c.ValidateDedup {
		return ""
	}
	if readErr != nil {
		return fmt.Sprintf("could not read the receiver's counts, so the duplicates after the failover were not checked: %v", readErr)
	}
	allowed := int64(float64(rm.UniqueLines) * c.MaxOverDeliveryPct / 100)
	if rm.Duplicates <= allowed {
		return ""
	}
	if c.MaxOverDeliveryPct > 0 {
		return fmt.Sprintf("the receiver got %s duplicate lines, but max_overdelivery_pct allows only %s (%.1f%% of its %s unique lines)",
			formatCount(rm.Duplicates), formatCount(allowed), c.MaxOverDeliveryPct, formatCount(rm.UniqueLines))
	}
	return fmt.Sprintf("the receiver got %s duplicate lines, and validate_dedup allows none", formatCount(rm.Duplicates))
}

// sampleDelivery logs the current receiver count after a disruption WITHOUT
// failing the verdict — used for restart cases where the finite generator may have
// already drained, so continued delivery is informative but not required (the
// cluster-health assertion is the hard verdict; the baseline proved data flows).
func (r *Runner) sampleDelivery(metricsPort int, before int64) {
	if rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second); qerr == nil {
		fmt.Printf("    post-action received: %s (was %s)\n", formatCount(rm.LinesReceived), formatCount(before))
	}
}

func clusterActionLabel(action string) string {
	if action == "" {
		return "baseline"
	}
	return action
}

// ── Fleet automation simulator control ─────────────────────────────────────────

// fleetStatus mirrors the bench fleet simulator's /status JSON. Each director's
// inbound frames are keyed by "<action>.<command>" (e.g. "req.health",
// "rep.remote_check") with a count and the last payload seen.
type fleetStatBucket struct {
	Events       int64 `json:"events"`
	EventsIn     int64 `json:"events_in"`
	EventsOut    int64 `json:"events_out"`
	ErrorCount   int64 `json:"error_count"`
	DroppedCount int64 `json:"dropped_count"`
	BytesIn      int64 `json:"bytes_in"`
	BytesOut     int64 `json:"bytes_out"`
	ExecCount    int64 `json:"exec_count"`   // pipeline.* only: per-processor execution count
	ExecTimeNs   int64 `json:"exec_time_ns"` // pipeline.* only: per-processor execution time
}

// subjectCPULimit and subjectMemLimit resolve the subject container's cgroup
// ceilings: the case's own pin when it sets one, otherwise the --cpu-limit /
// --mem-limit flags. The case wins because a case that pins a limit is
// asserting on it — see Case.SubjectCPULimit.
func subjectCPULimit(tc *config.TestCase, flag string) string {
	if tc != nil && tc.SubjectCPULimit != "" {
		return tc.SubjectCPULimit
	}
	return flag
}

func subjectMemLimit(tc *config.TestCase, flag string) string {
	if tc != nil && tc.SubjectMemLimit != "" {
		return tc.SubjectMemLimit
	}
	return flag
}

// fleetResourceSample mirrors the simulator's per-item DeviceResource gauge.
type fleetResourceSample struct {
	Samples  int64 `json:"samples"`
	Count    int64 `json:"count"`
	Total    int64 `json:"total"`
	Used     int64 `json:"used"`
	Cores    int64 `json:"cores"`
	Threads  int64 `json:"threads"`
	Sockets  int64 `json:"sockets"`
	DeviceID int64 `json:"device_id"`
}

type fleetStatus struct {
	Directors map[string]struct {
		Connected bool `json:"connected"`
		Connects  int  `json:"connects"`
		Inbound   map[string]struct {
			Count    int    `json:"count"`
			LastData string `json:"last_data"`
			MaxLen   int    `json:"max_len"`
		} `json:"inbound"`
		// Stats are decoded from the director's forwarded VMF metric frames by
		// the simulator (see fleetsim/vmfstats.go), keyed by "<inputtype>.<type>"
		// e.g. "route.in", "target.out".
		Stats map[string]fleetStatBucket `json:"stats"`
		// Resources are the DeviceResource (inputtype=4) gauge rows, keyed
		// "<resource type>.<identifier>" e.g. "cpu.container",
		// "runtime.container". LAST value seen, not summed — see
		// fleetsim/vmfstats.go resourceSample.
		Resources    map[string]fleetResourceSample `json:"resources"`
		StatsFrames  int                            `json:"stats_frames"`
		StatsRecords int                            `json:"stats_records"`
	} `json:"directors"`
}

// statField returns the named counter of a decoded stats bucket for a director.
func (st *fleetStatus) statField(id, bucket, field string) (int64, bool) {
	d, ok := st.Directors[id]
	if !ok {
		return 0, false
	}
	b, ok := d.Stats[bucket]
	if !ok {
		return 0, false
	}
	switch field {
	case "events_in":
		return b.EventsIn, true
	case "events_out":
		return b.EventsOut, true
	case "error_count":
		return b.ErrorCount, true
	case "dropped_count":
		return b.DroppedCount, true
	case "bytes_in":
		return b.BytesIn, true
	case "bytes_out":
		return b.BytesOut, true
	case "events":
		return b.Events, true
	case "exec_count":
		return b.ExecCount, true
	case "exec_time_ns":
		return b.ExecTimeNs, true
	}
	return 0, false
}

// resourceField returns the named field of a decoded DeviceResource item.
func (st *fleetStatus) resourceField(id, key, field string) (int64, bool) {
	d, ok := st.Directors[id]
	if !ok {
		return 0, false
	}
	r, ok := d.Resources[key]
	if !ok {
		return 0, false
	}
	switch field {
	case "samples":
		return r.Samples, true
	case "count":
		return r.Count, true
	case "total":
		return r.Total, true
	case "used":
		return r.Used, true
	case "cores":
		return r.Cores, true
	case "threads":
		return r.Threads, true
	case "sockets":
		return r.Sockets, true
	case "device_id":
		return r.DeviceID, true
	}
	return 0, false
}

// fleetWaitResources polls until every expected DeviceResource item exists and
// satisfies its bounds.
//
// Unlike fleetWaitStats it never fails early on a high reading: these are
// gauges, and the value the subject reports depends on what it was doing during
// that 250 ms sample. A bound violation is only fatal once the deadline passes,
// so a case can wait for a container to warm up without a flaky first tick
// deciding the verdict.
func fleetWaitResources(ctx context.Context, simContainer, dirID string, expect map[string]map[string]config.ResourceBound, deadline time.Time) error {
	var lastErr error
	for {
		st, err := fleetSimStatus(simContainer)
		if err != nil {
			lastErr = err
		} else {
			lastErr = nil
			for key, fields := range expect {
				for field, bound := range fields {
					got, ok := st.resourceField(dirID, key, field)
					if !ok {
						lastErr = fmt.Errorf("resource %s.%s not reported", key, field)
						break
					}
					if err := bound.Check(got); err != nil {
						lastErr = fmt.Errorf("resource %s.%s %w", key, field, err)
						break
					}
				}
				if lastErr != nil {
					break
				}
			}
			if lastErr == nil {
				return nil
			}
		}
		if !time.Now().Before(deadline) {
			if lastErr == nil {
				lastErr = fmt.Errorf("resource expectations not reached by deadline")
			}
			return lastErr
		}
		if err := sleepCtx(ctx, 3*time.Second); err != nil {
			return fmt.Errorf("interrupted: %w", err)
		}
	}
}

func (st *fleetStatus) connected(id string) bool {
	d, ok := st.Directors[id]
	return ok && d.Connected
}
func (st *fleetStatus) connects(id string) int { return st.Directors[id].Connects }
func (st *fleetStatus) count(id, key string) int {
	d, ok := st.Directors[id]
	if !ok {
		return 0
	}
	return d.Inbound[key].Count
}

func (st *fleetStatus) lastData(id, key string) string {
	d, ok := st.Directors[id]
	if !ok {
		return ""
	}
	return d.Inbound[key].LastData
}

// maxLen returns the largest frame (bytes) seen for the director's inbound key,
// or 0 if absent. Used to distinguish a real data frame from tiny lifecycle markers.
func (st *fleetStatus) maxLen(id, key string) int {
	d, ok := st.Directors[id]
	if !ok {
		return 0
	}
	return d.Inbound[key].MaxLen
}

// fleetSimStatus reads the simulator's observation snapshot via `docker exec wget`.
// We use the busybox `wget` that ships in the simulator's alpine base rather than
// curl, so the bench-fleetsim image needs no extra package (and carries no extra
// CVE surface — it scores Docker Scout grade A like the other bench helpers). The
// control API is not host-published; it is reached inside the bench network.
// busybox wget has no request-timeout flag, so the exec is bounded by a context.
func fleetSimStatus(simContainer string) (*fleetStatus, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", simContainer,
		"wget", "-q", "-O", "-", "http://127.0.0.1:8090/status").Output()
	if err != nil {
		return nil, err
	}
	var st fleetStatus
	if err := json.Unmarshal(out, &st); err != nil {
		return nil, fmt.Errorf("decode sim status: %w (raw: %.200s)", err, string(out))
	}
	return &st, nil
}

// fleetSimSend tells the simulator to send a platform→director command. busybox
// wget POSTs the JSON body via --post-data (the sim's sendHandler reads the raw
// body with json.Unmarshal, so the request content-type is irrelevant).
func fleetSimSend(simContainer, dirID, command string, params map[string]any) (string, error) {
	body, _ := json.Marshal(map[string]any{"director": dirID, "command": command, "params": params})
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", simContainer,
		"wget", "-q", "-O", "-", "--post-data="+string(body),
		"http://127.0.0.1:8090/send").CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("sim send %s: %w (out: %.200s)", command, err, string(out))
	}
	return string(out), nil
}

// fleetSimDLProbe asks the simulator to fire GET probes at the director's /dl
// endpoint (params: url, device_id, token, count, concurrency) and returns the
// observed HTTP status histogram (status-code string → count). Status "0" means
// the request never got an HTTP response (director not up / connection error).
func fleetSimDLProbe(simContainer string, params map[string]any) (map[string]int, error) {
	body, _ := json.Marshal(params)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", simContainer,
		"wget", "-q", "-T", "100", "-O", "-", "--post-data="+string(body),
		"http://127.0.0.1:8090/dlprobe").CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("dlprobe: %w (out: %.200s)", err, string(out))
	}
	var resp struct {
		Histogram map[string]int `json:"histogram"`
	}
	if err := json.Unmarshal(out, &resp); err != nil {
		return nil, fmt.Errorf("decode dlprobe: %w (raw: %.200s)", err, string(out))
	}
	return resp.Histogram, nil
}

// fleetWaitConnected polls until the director shows connected at the simulator.
func fleetWaitConnected(ctx context.Context, simContainer, dirID string, deadline time.Time) bool {
	for time.Now().Before(deadline) {
		if st, err := fleetSimStatus(simContainer); err == nil && st.connected(dirID) {
			return true
		}
		if sleepCtx(ctx, 3*time.Second) != nil {
			break
		}
	}
	return false
}

// fleetWaitCount polls until inbound[key].count >= min for the director, returning
// the final count and whether the threshold was reached.
func fleetWaitCount(ctx context.Context, simContainer, dirID, key string, min int, deadline time.Time) (int, bool) {
	last := 0
	for time.Now().Before(deadline) {
		if st, err := fleetSimStatus(simContainer); err == nil {
			last = st.count(dirID, key)
			if last >= min {
				return last, true
			}
		}
		if sleepCtx(ctx, 3*time.Second) != nil {
			break
		}
	}
	return last, false
}

// fleetWaitMaxLen polls until the largest frame seen for inbound[key] is >= min
// bytes (or the deadline passes), returning the final max and whether it was
// reached. A capture's lifecycle markers ("Capture Started/Completed", tiny)
// arrive immediately on session start, while real captured data only flushes on
// the session's periodic (≈5s) ticker — so this must POLL, not sample once.
func fleetWaitMaxLen(ctx context.Context, simContainer, dirID, key string, min int, deadline time.Time) (int, bool) {
	last := 0
	for time.Now().Before(deadline) {
		if st, err := fleetSimStatus(simContainer); err == nil {
			last = st.maxLen(dirID, key)
			if last >= min {
				return last, true
			}
		}
		if sleepCtx(ctx, 3*time.Second) != nil {
			break
		}
	}
	return last, false
}

// fleetWaitStats polls the simulator's DECODED stats until every expected
// bucket/counter is reached, then requires an EXACT match — the counters are
// deterministic for a fixed, replayed input, so an over-count is as much a
// failure as an under-count. Returns nil on success, or an error describing the
// outstanding mismatch when the deadline passes.
func fleetWaitStats(ctx context.Context, simContainer, dirID string, expect map[string]map[string]int64, deadline time.Time) error {
	var lastErr error
	for {
		st, err := fleetSimStatus(simContainer)
		if err != nil {
			lastErr = err
		} else {
			lastErr = nil
			reached := true
			for bucket, fields := range expect {
				for field, want := range fields {
					got, ok := st.statField(dirID, bucket, field)
					switch {
					case got > want:
						// Stats must be exact — an over-count is a hard failure.
						return fmt.Errorf("%s.%s = %d, want exactly %d (over-counted)", bucket, field, got, want)
					case !ok || got < want:
						reached = false
						lastErr = fmt.Errorf("%s.%s = %d, want %d", bucket, field, got, want)
					}
				}
			}
			if reached {
				return nil
			}
		}
		if !time.Now().Before(deadline) {
			if lastErr == nil {
				lastErr = fmt.Errorf("stats not reached by deadline")
			}
			return lastErr
		}
		if err := sleepCtx(ctx, 3*time.Second); err != nil {
			return fmt.Errorf("interrupted: %w", err)
		}
	}
}

// fleetStr returns v, or def when v is empty.
func fleetStr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// zipSingleFile returns a ZIP archive containing one entry (name → content). Used
// to package a config for the director's config-set path, which unzips + parses a
// ZIP as a plain config tree (vs treating raw bytes as a packaged .vmf).
func zipSingleFile(name string, content []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create(name)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(content); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// runFleetAutomationCorrectness drives the director's fleet/automation path against
// the bench fleet simulator: the director dials the simulator's WebSocket
// (fleet.type=vmetric + a custom ws URL to the fleet-sim endpoint), and the driver
// asserts the platform<->director automation functions for tc.Fleet.Scenario.
func (r *Runner) runFleetAutomationCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	fc := tc.Fleet

	// Dispatched before the generic capability guard in Run, so honor the case's
	// requires: here too — otherwise a fleet case could start against a subject
	// that lacks a required capability.
	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  (fleet scenario=%q)\n",
		tc.Name, subject.Name, subject.Version, fc.Scenario)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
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

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    srcCfg,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		VerifierImage:    r.opts.VerifierImage, // pipeline_verify reuses the DuckDB verifier
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	simContainer := fc.SimContainerOrDefault()
	dirID := fc.DirectorIDOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	cleanup := []string{"bench-receiver", "bench-collector", "bench-agent", "bench-generator", subjectContainer, simContainer}
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(fc.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(20 * time.Second)

	fmt.Println("  starting director + fleet simulator…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting fleet topology: %w", err)
	}

	var passed bool
	var errs []string
	var finalCount int64

	// bad_token: the director's token is wrong; assert it NEVER connects. Watch
	// the monotonic connects COUNTER (not just the current connected snapshot):
	// a brief successful auth that drops between polls still bumps the counter,
	// so any increase over the baseline means auth was not enforced.
	if fc.Scenario == "bad_token" {
		before := 0
		if st0, e := fleetSimStatus(simContainer); e == nil {
			before = st0.connects(dirID)
		}
		deadline := time.Now().Add(warmup + settle)
		if deadline.After(runDeadline) {
			deadline = runDeadline
		}
		fmt.Printf("  asserting the director does NOT connect with a bad token (up to %s)…\n", time.Until(deadline).Round(time.Second))
		connected := false
		for time.Now().Before(deadline) {
			if st, e := fleetSimStatus(simContainer); e == nil && (st.connected(dirID) || st.connects(dirID) > before) {
				connected = true
				break
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if connected {
			errs = append(errs, "director connected despite a bad fleet token (auth not enforced)")
		} else {
			fmt.Println("  director did not connect with a bad token, as expected ✓")
		}
		passed = len(errs) == 0
		return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
	}

	// All other scenarios: wait for the director to connect first.
	// EXCEPTION: agent_download_gate does not use the fleet link at all — the
	// director serves /dl straight from its own mounted config (which carries an
	// environments block) and the simulator only probes /dl. Skip the connect
	// gate (and the deliver_config step below is already a no-op without one).
	if fc.Scenario != "agent_download_gate" {
		connDeadline := time.Now().Add(warmup + 90*time.Second)
		if connDeadline.After(runDeadline) {
			connDeadline = runDeadline
		}
		fmt.Printf("  waiting for the director to connect to the fleet simulator (up to %s)…\n", time.Until(connDeadline).Round(time.Second))
		if !fleetWaitConnected(r.ctx, simContainer, dirID, connDeadline) {
			errs = append(errs, "director never connected to the fleet simulator")
			passed = false
			return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
		}
		fmt.Println("  director connected to the fleet simulator ✓")
	}

	// Deliver the audited operational config (the platform's job). A fleet
	// director loads its operational config (environments/devices/targets/routes/
	// proxy_tls) only from an encoded vmetric.vmf delivered by the platform — it
	// rejects plain YAML by design — so scenarios needing a real pipeline
	// (live_data/stats) or the agent-comm interface (enrollment) must have it
	// pushed here. The director writes it to Path.Config/vmetric.vmf, applies, and
	// reloads (SystemDB), bringing up its listeners + agent-comm HTTPS server.
	if fc.DeliverConfig != "" {
		vmfPath := filepath.Join(caseDir, "configs", fc.DeliverConfig)
		vmfBytes, e := os.ReadFile(vmfPath)
		if e != nil {
			errs = append(errs, "cannot read deliver_config "+fc.DeliverConfig+": "+e.Error())
			passed = false
			return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
		}
		fmt.Printf("  delivering operational config (%s, %d bytes vmf)…\n", fc.DeliverConfig, len(vmfBytes))
		b64 := base64.StdEncoding.EncodeToString(vmfBytes)
		if _, se := fleetSimSend(simContainer, dirID, "config", map[string]any{"data_b64": b64}); se != nil {
			errs = append(errs, "failed to deliver operational config: "+se.Error())
			passed = false
			return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
		}
		// Confirm the director APPLIED the config via its fleet-link
		// acknowledgment (a rep.config reply with executed=true), not by grepping
		// the subject's logs. The director's data listeners come up as part of the
		// apply, so the ack is an equivalent readiness signal — and crucially it is
		// CONFIG-INDEPENDENT: the old log-grep read `docker logs` (container
		// stdout), which is SILENT unless the case sets debug.console/log.status, so
		// it spuriously warned on a director that had in fact applied the config and
		// brought its pipeline up (confirmed: a debug.level-only config writes logs
		// to neither stdout nor a file). The rep.config ack is emitted regardless of
		// the director's logging configuration. A missing ack, or a reply that is
		// not executed=true, is a fatal setup failure: the delivered config never
		// took effect, so the scenario below would assert against an un-applied
		// director and could report a false success. Mirrors the hard-fail in the
		// config_update scenario.
		applyDeadline := time.Now().Add(settle + 60*time.Second)
		if applyDeadline.After(runDeadline) {
			applyDeadline = runDeadline
		}
		if _, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.config", 1, applyDeadline); !ok {
			errs = append(errs, "director did not acknowledge the delivered config over the fleet link")
			passed = false
			return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
		}
		last := ""
		if st, e := fleetSimStatus(simContainer); e == nil {
			last = st.lastData(dirID, "rep.config")
		}
		if !strings.Contains(last, "\"executed\":true") {
			errs = append(errs, fmt.Sprintf("director replied to the delivered config but did not report it executed: %.200s", last))
			passed = false
			return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
		}
		fmt.Println("  director applied the delivered config (executed) ✓")
	}

	// Resilience: bounce the director mid-stream. An agent that is streaming must
	// buffer + retry across the restart (no error storm — the agent controls its
	// own retry cadence, there is no server-side NAK redelivery on the
	// /agent/vmf path), and once the director is back every record must still be
	// accounted for in the decoded stats (ExpectStats is asserted AFTER this).
	// Pair with a persistent_storage director so staged payloads survive the
	// bounce. Stop+start restarts the SAME container, so the director's storage +
	// last-applied config survive; we re-deliver the config anyway in case it
	// waits for the platform after a restart.
	if fc.RestartMidRun {
		// restart_mid_run only makes sense for the stats scenario: it asserts
		// ExpectStats AFTER the bounce (resilience of the decoded stats). For any
		// other scenario the restart would run but nothing downstream validates it,
		// so reject the combination up front rather than silently bouncing the
		// director and proceeding.
		if fc.Scenario != "stats" {
			errs = append(errs, fmt.Sprintf("restart_mid_run is only supported for the stats scenario, not %q", fc.Scenario))
			passed = false
			return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
		}
		fmt.Println("  letting the agent stream before the restart…")
		if err := sleepCtx(r.ctx, 25*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		fmt.Println("  restarting the director (stop + start) mid-stream…")
		if err := orch.StopServices(30*time.Second, "subject"); err != nil {
			errs = append(errs, "failed to stop director for restart: "+err.Error())
		}
		// Director-down window — the agent should retry, not storm.
		if err := sleepCtx(r.ctx, 8*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		if err := orch.UpServices("subject"); err != nil {
			errs = append(errs, "failed to restart director: "+err.Error())
		}
		if !fleetWaitConnected(r.ctx, simContainer, dirID, time.Now().Add(90*time.Second)) {
			errs = append(errs, "director did not reconnect to the fleet simulator after restart")
		} else {
			fmt.Println("  director reconnected after restart ✓")
			if fc.DeliverConfig != "" {
				if vmfBytes, e := os.ReadFile(filepath.Join(caseDir, "configs", fc.DeliverConfig)); e == nil {
					b64 := base64.StdEncoding.EncodeToString(vmfBytes)
					_, _ = fleetSimSend(simContainer, dirID, "config", map[string]any{"data_b64": b64})
					_, _ = fleetWaitCount(r.ctx, simContainer, dirID, "rep.config", 2, time.Now().Add(60*time.Second))
					fmt.Println("  re-delivered operational config after restart ✓")
				}
			}
		}
	}

	scenarioDeadline := func() time.Time {
		d := time.Now().Add(settle + 60*time.Second)
		if d.After(runDeadline) {
			d = runDeadline
		}
		return d
	}

	switch fc.Scenario {
	case "connect":
		// Heartbeat/health + connection_state must be published periodically.
		minHealth := fc.MinHealth
		if minHealth <= 0 {
			minHealth = 2
		}
		fmt.Printf("  waiting for >= %d health frames + connection_state…\n", minHealth)
		hc, okH := fleetWaitCount(r.ctx, simContainer, dirID, "req.health", minHealth, scenarioDeadline())
		finalCount = int64(hc)
		if !okH {
			errs = append(errs, fmt.Sprintf("director did not publish >= %d health frames (got %d)", minHealth, hc))
		} else {
			fmt.Printf("  health frames: %d ✓\n", hc)
		}
		if cs, okC := fleetWaitCount(r.ctx, simContainer, dirID, "req.connection_state", 1, scenarioDeadline()); !okC {
			errs = append(errs, "director did not publish connection_state")
		} else {
			fmt.Printf("  connection_state frames: %d ✓\n", cs)
		}
		// The director should also have requested its config on connect.
		if st, e := fleetSimStatus(simContainer); e != nil {
			errs = append(errs, "could not read simulator status to confirm the initial config request: "+e.Error())
		} else if st.count(dirID, "req.config") < 1 {
			errs = append(errs, "director did not send an initial config request")
		} else {
			fmt.Println("  initial config request seen ✓")
		}

	case "agent_download_gate":
		// The director serves /dl over plain HTTP on its discovery port (8080).
		// It authorizes each agent binary download from the device's update policy
		// in the subject config (immediate/scheduled/authorized → 200; user-action
		// without authorization → 403), and throttles concurrent downloads (429).
		// fleetsim probes /dl by the subject's network hostname.
		osArch := fleetStr(fc.DownloadOSArch, "linux/amd64")
		dlURL := "http://subject:8080/dl/agent/" + osArch
		probe := func(devID string, count, conc int) (map[string]int, error) {
			return fleetSimDLProbe(simContainer, map[string]any{
				"url": dlURL, "device_id": devID, "count": count, "concurrency": conc,
			})
		}

		// Readiness: the director needs its environment config + listeners up
		// before /dl serves. An unmanaged probe returns a real HTTP status (403),
		// while a connection error is bucketed as "0".
		fmt.Println("  waiting for the director's /dl endpoint to serve…")
		ready := false
		// Snapshot the deadline once so the wait expires at a fixed settle-based
		// point; recomputing scenarioDeadline() each iteration would slide it
		// forward (to runDeadline) instead of failing fast like the other waits.
		readyDeadline := scenarioDeadline()
		for time.Now().Before(readyDeadline) {
			if h, e := probe("0", 1, 1); e == nil && len(h) > 0 && h["0"] == 0 {
				ready = true
				break
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if !ready {
			errs = append(errs, "director /dl endpoint never returned an HTTP response")
			break
		}
		fmt.Println("  /dl endpoint is serving ✓")

		// Per-device gate assertions.
		for _, p := range fc.DownloadGate {
			h, e := probe(p.DeviceID, 1, 1)
			if e != nil {
				errs = append(errs, fmt.Sprintf("dl probe device=%s failed: %v", p.DeviceID, e))
				continue
			}
			// probe(_, 1, 1) fires exactly one request, so the histogram must have
			// exactly one nonzero bucket — the observed status. Require that
			// explicitly rather than depending on map-iteration order.
			got, nonzero := 0, 0
			for codeStr, n := range h {
				if n > 0 {
					got, _ = strconv.Atoi(codeStr)
					nonzero++
				}
			}
			if nonzero != 1 {
				errs = append(errs, fmt.Sprintf("device %s: /dl probe returned %d nonzero status buckets, want exactly 1 (hist %v)", p.DeviceID, nonzero, h))
				continue
			}
			if got != p.ExpectCode {
				errs = append(errs, fmt.Sprintf("device %s: /dl returned %d, want %d", p.DeviceID, got, p.ExpectCode))
			} else {
				fmt.Printf("  device %s -> %d ✓\n", p.DeviceID, got)
			}
		}

		// Throttle burst: fire N concurrent downloads for an ALLOWED device (a
		// blocked device 403s before acquiring a slot, so it can't exercise the
		// throttle) and assert at least ThrottleMin429 come back 429.
		if fc.ThrottleCount > 0 {
			// validateFleet guarantees ThrottleDeviceID is set (an allowed device)
			// whenever ThrottleCount > 0, so there is no blocked-"0" fallback here —
			// that would 403 before acquiring a slot and never reach the 429 check.
			tdev := fc.ThrottleDeviceID
			h, e := probe(tdev, fc.ThrottleCount, fc.ThrottleCount)
			if e != nil {
				errs = append(errs, "throttle probe failed: "+e.Error())
			} else {
				got429 := h["429"]
				finalCount = int64(got429)
				if got429 < fc.ThrottleMin429 {
					errs = append(errs, fmt.Sprintf("throttle: got %d×429 across %d concurrent, want >= %d (hist %v)", got429, fc.ThrottleCount, fc.ThrottleMin429, h))
				} else {
					fmt.Printf("  throttle: %d/%d concurrent downloads got 429 ✓\n", got429, fc.ThrottleCount)
				}
			}
		}

	case "remote_check":
		expect := fc.ExpectRemoteResultOrDefault()
		params := map[string]any{
			"address":  fc.RemoteAddress,
			"username": fleetStr(fc.RemoteUsername, "root"),
			"password": fc.RemotePassword,
			"port":     fc.RemotePort,
			"timeout":  10,
		}
		fmt.Printf("  sending remote_check (ssh %s:%d), expecting result=%d…\n", fc.RemoteAddress, fc.RemotePort, expect)
		if _, e := fleetSimSend(simContainer, dirID, "remote_check_ssh", params); e != nil {
			errs = append(errs, "failed to send remote_check: "+e.Error())
		}
		if _, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.remote_check", 1, scenarioDeadline()); !ok {
			errs = append(errs, "no remote_check reply from director")
		} else {
			last := ""
			if st, e := fleetSimStatus(simContainer); e == nil {
				last = st.lastData(dirID, "rep.remote_check")
			}
			fmt.Printf("  remote_check reply: %s\n", last)
			needle := fmt.Sprintf("\"result\":%d", expect)
			if !strings.Contains(last, needle) {
				errs = append(errs, fmt.Sprintf("remote_check reply did not report result=%d: %s", expect, last))
			} else {
				fmt.Printf("  remote_check result=%d ✓\n", expect)
			}
		}

	case "config_update":
		// pushConfig ships configs/<filename> to the director as a ZIP containing
		// vmetric.yml. The director's config-set path treats a non-zip payload as a
		// packaged .vmf, while a ZIP is unzipped and parsed as a plain config tree;
		// it validates + atomically swaps it in and replies executed=true. The
		// director keys one rep.config per push, so wantReplies is the cumulative
		// reply count to wait for (1 for the first push, 2 for the second).
		pushConfig := func(filename string, wantReplies int) error {
			p := filepath.Join(caseDir, "configs", filename)
			raw, e := os.ReadFile(p)
			if e != nil {
				return fmt.Errorf("reading configs/%s: %w", filename, e)
			}
			zipped, ze := zipSingleFile("vmetric.yml", raw)
			if ze != nil {
				return fmt.Errorf("zipping %s: %w", filename, ze)
			}
			fmt.Printf("  pushing config %s (%d bytes raw, %d zipped)…\n", filename, len(raw), len(zipped))
			b64 := base64.StdEncoding.EncodeToString(zipped)
			if _, se := fleetSimSend(simContainer, dirID, "config", map[string]any{"data_b64": b64}); se != nil {
				return fmt.Errorf("pushing %s: %w", filename, se)
			}
			if _, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.config", wantReplies, scenarioDeadline()); !ok {
				return fmt.Errorf("no config reply from director after pushing %s", filename)
			}
			last := ""
			if st, e := fleetSimStatus(simContainer); e == nil {
				last = st.lastData(dirID, "rep.config")
			}
			fmt.Printf("  config reply: %.300s\n", last)
			if !strings.Contains(last, "\"executed\":true") {
				return fmt.Errorf("director did not apply %s (executed!=true): %s", filename, last)
			}
			return nil
		}

		if !fc.IsConfigUpdateDataPlane() {
			// Legacy control-plane check (Update Triggered): push configs/update.yml
			// and assert the director applies it (executed=true). No data-plane
			// sampling — this only proves the platform→director config-apply path.
			if e := pushConfig("update.yml", 1); e != nil {
				errs = append(errs, e.Error())
			} else {
				fmt.Println("  config applied (executed) ✓")
			}
			break
		}

		// Data-plane check: prove a device/target/route/pipeline config UPDATE
		// actually changes what the receiver sees, not merely that the director
		// ACKs it. The BEFORE pipeline arrived as an encoded .vmf via deliver_config
		// (delivered above, before this switch) — a fleet director loads its
		// operational pipeline ONLY from an encoded vmetric.vmf, so a zipped plain
		// YAML push never brings the pipeline up. Here we confirm the receiver stays
		// ~0, push the AFTER .vmf (configs/update.vmf, RAW — not zipped, so the
		// config-set path treats it as a packaged vmf), and confirm delivery STARTS
		// (>= min_received, plus required_substring if set). A generator (started by
		// orch.Up) drives traffic throughout.
		const cfgUpdateLeak = 3 // tolerate a few in-flight records around the flip
		minRecv := tc.Correctness.MinReceived
		if minRecv <= 0 {
			minRecv = 1
		}

		metricsPort, stopPortFwd, mErr := orch.ReceiverMetricsPort()
		if mErr != nil {
			errs = append(errs, "setting up receiver access: "+mErr.Error())
			break
		}
		defer stopPortFwd()

		// pushVMF ships configs/<filename> (an encoded .vmf) to the director as RAW
		// bytes (no zip), so the config-set path applies it as the operational
		// config and the director's encoded-change poll reloads it. deliver_config
		// already produced one rep.config reply, so wait for the count to advance.
		pushVMF := func(filename string) error {
			p := filepath.Join(caseDir, "configs", filename)
			raw, e := os.ReadFile(p)
			if e != nil {
				return fmt.Errorf("reading configs/%s: %w", filename, e)
			}
			before := 0
			if st, e := fleetSimStatus(simContainer); e == nil {
				before = st.count(dirID, "rep.config")
			}
			fmt.Printf("  pushing config %s (%d bytes vmf)…\n", filename, len(raw))
			b64 := base64.StdEncoding.EncodeToString(raw)
			if _, se := fleetSimSend(simContainer, dirID, "config", map[string]any{"data_b64": b64}); se != nil {
				return fmt.Errorf("pushing %s: %w", filename, se)
			}
			if _, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.config", before+1, scenarioDeadline()); !ok {
				return fmt.Errorf("no config reply from director after pushing %s", filename)
			}
			last := ""
			if st, e := fleetSimStatus(simContainer); e == nil {
				last = st.lastData(dirID, "rep.config")
			}
			fmt.Printf("  config reply: %.300s\n", last)
			if !strings.Contains(last, "\"executed\":true") {
				return fmt.Errorf("director did not apply %s (executed!=true): %s", filename, last)
			}
			return nil
		}

		// Snapshot the receiver's lifetime count at baseline start so the
		// suppression check below compares the delta over the window rather than
		// the cumulative total (consistent with the AFTER phase).
		rmStart, qErr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qErr != nil {
			errs = append(errs, "sampling receiver at baseline start: "+qErr.Error())
			break
		}
		startCount := rmStart.LinesReceived

		// Phase 1: confirm delivery is SUPPRESSED across the baseline window (the
		// BEFORE .vmf is already live). Proves the case really starts suppressed;
		// otherwise "delivery after the update" would be vacuous.
		baseline := time.Duration(fc.BaselineSecondsOrDefault()) * time.Second
		if rem := time.Until(runDeadline); rem < baseline {
			baseline = rem
		}
		fmt.Printf("  confirming delivery is SUPPRESSED for %s (receiver must stay ~0)…\n", baseline)
		if baseline > 0 {
			if err := sleepCtx(r.ctx, baseline); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		rmBase, qErr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qErr != nil {
			errs = append(errs, "sampling receiver during the baseline window: "+qErr.Error())
			break
		}
		baseCount := rmBase.LinesReceived
		leakedDuringBaseline := baseCount - startCount
		fmt.Printf("    received while suppressed: %s\n", formatCount(leakedDuringBaseline))
		if leakedDuringBaseline > cfgUpdateLeak {
			errs = append(errs, fmt.Sprintf(
				"delivery was NOT suppressed by the BEFORE config (%s records during the %s baseline) — the update verdict would be vacuous",
				formatCount(leakedDuringBaseline), baseline,
			))
		}

		// Phase 2: AFTER pipeline (configs/update.vmf) — enables delivery.
		fmt.Println("  pushing the AFTER pipeline (update.vmf)…")
		if e := pushVMF("update.vmf"); e != nil {
			errs = append(errs, "AFTER config: "+e.Error())
			break
		}

		// Phase 4: delivery must START — drain until min_received NEW records (over
		// the baseline) arrive, or the deadline passes.
		drainTimeout := time.Duration(fc.SettleOrDefault()) * time.Second
		if tc.Correctness.DrainSeconds > 0 {
			drainTimeout = time.Duration(tc.Correctness.DrainSeconds) * time.Second
		}
		fmt.Printf("  waiting for delivery to start (receiver >= %s new, up to %s)…\n", formatCount(minRecv), drainTimeout)
		drainDeadline := time.Now().Add(drainTimeout)
		if drainDeadline.After(runDeadline) {
			drainDeadline = runDeadline
		}
		var lastRM ReceiverMetrics
		for time.Now().Before(drainDeadline) {
			rm, e := r.queryReceiverMetrics(metricsPort, 10*time.Second)
			if e == nil {
				lastRM = rm
				finalCount = rm.LinesReceived
				fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
				if rm.LinesReceived-baseCount >= minRecv {
					break
				}
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		delivered := finalCount - baseCount
		if delivered < minRecv {
			errs = append(errs, fmt.Sprintf(
				"delivery did not start after the config update — %s new records (expected >= %s); the update did not take effect on the data plane",
				formatCount(delivered), formatCount(minRecv),
			))
		} else {
			fmt.Printf("  delivery started after the update — %s new records ✓\n", formatCount(delivered))
		}

		// Content check: when a required_substring is set, the receiver enforces it
		// on every received line and reports Passed=false on any miss (e.g. a
		// pre-process/post-process pipeline whose update did not actually apply).
		if tc.Correctness.RequiredSubstring != "" && lastRM.Passed != nil && !*lastRM.Passed {
			msg := "receiver content check failed (required_substring not satisfied on every line)"
			if len(lastRM.Errors) > 0 {
				msg += ": " + strings.Join(lastRM.Errors, "; ")
			}
			errs = append(errs, msg)
		}

	case "config_change":
		// deliver_config (the pre-step) already delivered operational config A,
		// which points the target at a DEAD endpoint so delivery is blocked. Here
		// we confirm it is blocked, push the SECOND VMF (configs/update.vmf) which
		// repoints the target at the working receiver, and assert delivery STARTS —
		// proving a live target config change pushed over the real fleet/platform
		// link is applied AND reconciled (pool rebuild) on a running director, with
		// no restart.
		// The changed config (B) is pushed from configs/update.vmf — reusing the
		// "update config" file convention (config_update reads configs/update.yml),
		// so no new case field is needed. deliver_config provided the initial
		// config (A); this is the mid-run change.
		changePath := filepath.Join(caseDir, "configs", "update.vmf")
		if _, statErr := os.Stat(changePath); statErr != nil {
			errs = append(errs, "config_change scenario requires configs/update.vmf (the changed VMF to push): "+statErr.Error())
			break
		}
		metricsPort, stopPortFwd, mErr := orch.ReceiverMetricsPort()
		if mErr != nil {
			errs = append(errs, "config_change: receiver metrics unavailable: "+mErr.Error())
			break
		}
		defer stopPortFwd()
		minRecv := tc.Correctness.MinReceived
		if minRecv <= 0 {
			minRecv = 1
		}
		const leak = 5

		// Phase 0: confirm delivery is BLOCKED under config A (dead target), so
		// post-change delivery is attributable to the pushed change.
		if d := min(15*time.Second, time.Until(runDeadline)); d > 0 {
			if err := sleepCtx(r.ctx, d); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		rmB, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if !judgeBlockedBeforeChange(rmB, qerr, leak, &errs) {
			break
		}

		// Phase 1: push the changed VMF (config B → working target) over the fleet link.
		raw, e := os.ReadFile(changePath)
		if e != nil {
			errs = append(errs, "cannot read configs/update.vmf: "+e.Error())
			break
		}
		before := 0
		if st, se := fleetSimStatus(simContainer); se == nil {
			before = st.count(dirID, "rep.config")
		}
		fmt.Printf("  pushing changed VMF config (configs/update.vmf, %d bytes) over the fleet link…\n", len(raw))
		if _, se := fleetSimSend(simContainer, dirID, "config",
			map[string]any{"data_b64": base64.StdEncoding.EncodeToString(raw)}); se != nil {
			errs = append(errs, "failed to push changed config: "+se.Error())
			break
		}
		if _, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.config", before+1, scenarioDeadline()); !ok {
			errs = append(errs, "no config reply from director after the change push")
		}

		// Phase 2: delivery must START — the new working target took effect via
		// the director's config reload + sender reconcile (pool rebuild).
		drainTimeout := time.Duration(tc.Correctness.DrainSeconds) * time.Second
		if drainTimeout <= 0 {
			drainTimeout = 2 * time.Minute
		}
		dd := time.Now().Add(drainTimeout)
		if dd.After(runDeadline) {
			dd = runDeadline
		}
		// Require delivery to grow by minRecv ABOVE the pre-change baseline, so
		// success proves new lines arrived after the change rather than letting
		// pre-existing (leaked) traffic satisfy an absolute total.
		target := rmB.LinesReceived + minRecv
		fmt.Printf("  waiting for delivery to START after the change (receiver >= %s = baseline %s + %s, up to %s)…\n",
			formatCount(target), formatCount(rmB.LinesReceived), formatCount(minRecv), drainTimeout)
		for time.Now().Before(dd) {
			rm, qe := r.queryReceiverMetrics(metricsPort, 10*time.Second)
			if qe == nil {
				finalCount = rm.LinesReceived
				fmt.Printf("    received: %s\n", formatCount(finalCount))
				if rm.LinesReceived >= target {
					break
				}
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if finalCount < target {
			errs = append(errs, fmt.Sprintf(
				"delivery did not start after the pushed config change — %s received (expected >= %s = baseline %s + %s); the fleet-delivered VMF change did not reconcile onto the live data path",
				formatCount(finalCount), formatCount(target), formatCount(rmB.LinesReceived), formatCount(minRecv),
			))
		} else {
			fmt.Printf("  delivery started after the VMF config change (%s received, baseline %s) ✓\n", formatCount(finalCount), formatCount(rmB.LinesReceived))
		}

	case "live_data", "console_log":
		cmd := "live_data"
		params := map[string]any{
			"capture_time": 15,
			"capture_line": 100,
			"where":        fleetStr(fc.LiveWhere, "before-pre-process"),
			"source_type":  fleetStr(fc.LiveSource, "director"),
			"source_id":    fc.LiveSourceID,
		}
		if fc.Scenario == "console_log" {
			cmd = "console_log"
			params = map[string]any{"capture_time": 15, "capture_line": 100}
		}
		fmt.Printf("  starting %s capture session…\n", cmd)
		if _, e := fleetSimSend(simContainer, dirID, cmd, params); e != nil {
			errs = append(errs, "failed to start "+cmd+": "+e.Error())
		}
		// The capture streams results back on a "<cmd>_reply" subject (action req),
		// e.g. vmetric.fleet.req.platform.director.<id>.<reqID>.live_data_reply.
		// Generator traffic (if the case ships one) flows through the director so
		// records get captured.
		key := "req." + cmd + "_reply"
		if c, ok := fleetWaitCount(r.ctx, simContainer, dirID, key, 1, scenarioDeadline()); !ok {
			errs = append(errs, fmt.Sprintf("no %s capture data streamed back (got %d frames)", cmd, c))
		} else {
			finalCount = int64(c)
			fmt.Printf("  %s streamed %d frame(s) ✓\n", cmd, c)

			// Discriminating check: a capture that returns only lifecycle markers
			// ("Capture Started/Completed", ~40 bytes) still produces frames, so a
			// bare count >= 1 can pass even when NO real data was captured (e.g.
			// mis-framed input that a normal where never sees). live_min_frame_bytes
			// asserts at least one frame carried real captured data. Used by the
			// where:raw mis-frame case.
			if fc.LiveMinFrameBytes > 0 {
				if maxLen, ok := fleetWaitMaxLen(r.ctx, simContainer, dirID, key, fc.LiveMinFrameBytes, scenarioDeadline()); !ok {
					errs = append(errs, fmt.Sprintf("%s returned only small frames (max %d bytes < live_min_frame_bytes %d) — capture saw lifecycle markers, no real data", cmd, maxLen, fc.LiveMinFrameBytes))
				} else {
					fmt.Printf("  %s largest frame %d bytes (>= %d) — real data captured ✓\n", cmd, maxLen, fc.LiveMinFrameBytes)
				}
			}
		}

	case "stats":
		// The director forwards stats/metrics partitions as traffic flows. The case
		// ships a generator → director pipeline; assert metrics frames arrive.
		fmt.Println("  waiting for stats/metrics frames…")
		c1, ok1 := fleetWaitCount(r.ctx, simContainer, dirID, "req.metricsvmf", 1, scenarioDeadline())
		c2 := 0
		if !ok1 {
			c2, _ = fleetWaitCount(r.ctx, simContainer, dirID, "req.metrics", 1, scenarioDeadline())
		}
		finalCount = int64(c1 + c2)
		if c1 < 1 && c2 < 1 {
			errs = append(errs, "director did not forward any stats/metrics frames")
		} else {
			fmt.Printf("  stats frames: metricsvmf=%d metrics=%d ✓\n", c1, c2)
		}

		// Deep validation: assert on the stats the simulator DECODED from the
		// forwarded VMF (drop/error/in/out counters), not merely that frames
		// arrived. This is what proves the director's pipeline-error / dropped
		// counters increment correctly and surface on the stats path.
		if len(fc.ExpectStats) > 0 {
			if serr := fleetWaitStats(r.ctx, simContainer, dirID, fc.ExpectStats, scenarioDeadline()); serr != nil {
				errs = append(errs, "decoded stats mismatch: "+serr.Error())
			} else {
				fmt.Println("  decoded stats match expectations ✓")
				if st, e := fleetSimStatus(simContainer); e == nil {
					if d, ok := st.Directors[dirID]; ok {
						fmt.Printf("  decoded %d stat records in %d frames\n", d.StatsRecords, d.StatsFrames)
					}
				}
			}
		}

		// Same idea for the DeviceResource rows: assert the subject reported its
		// OWN ceilings, not the host's. Without this a containerized director
		// reporting the host's 32 cores and 32 GB looks identical to one
		// reporting its 2-core / 512 MB share.
		if len(fc.ExpectResources) > 0 {
			if rerr := fleetWaitResources(r.ctx, simContainer, dirID, fc.ExpectResources, scenarioDeadline()); rerr != nil {
				errs = append(errs, "resource rows mismatch: "+rerr.Error())
			} else {
				fmt.Println("  decoded resource rows match expectations ✓")
			}
		}

	case "reconnect":
		st0, _ := fleetSimStatus(simContainer)
		before := 0
		if st0 != nil {
			before = st0.connects(dirID)
		}
		fmt.Printf("  restarting the fleet simulator (connects=%d)…\n", before)
		_ = exec.Command("docker", "restart", "-t", "5", simContainer).Run()
		// After the sim restarts, the director must redial and re-register.
		fmt.Println("  waiting for the director to reconnect…")
		reconnected := false
		rd := scenarioDeadline()
		for time.Now().Before(rd) {
			if st, e := fleetSimStatus(simContainer); e == nil && st.connected(dirID) && st.connects(dirID) >= 1 {
				reconnected = true
				break
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if !reconnected {
			errs = append(errs, "director did not reconnect after the simulator restarted")
		} else {
			// And resume publishing health on the fresh connection.
			if hc, ok := fleetWaitCount(r.ctx, simContainer, dirID, "req.health", 1, scenarioDeadline()); ok {
				finalCount = int64(hc)
				fmt.Printf("  director reconnected and resumed health (%d) ✓\n", hc)
			} else {
				errs = append(errs, "director reconnected but did not resume health publishing")
			}
		}

	case "self_managed":
		// A self-managed director still publishes health but must IGNORE platform
		// commands (ListenRequests is not started). Send a remote_check and assert
		// NO reply, while health keeps flowing.
		if hc, ok := fleetWaitCount(r.ctx, simContainer, dirID, "req.health", 1, scenarioDeadline()); ok {
			fmt.Printf("  self-managed director still publishes health (%d) ✓\n", hc)
			finalCount = int64(hc)
		} else {
			errs = append(errs, "self-managed director did not publish health")
		}
		fmt.Println("  sending remote_check; it must be IGNORED…")
		if _, e := fleetSimSend(simContainer, dirID, "remote_check_ssh",
			map[string]any{"address": "10.255.255.1", "port": 22, "timeout": 5}); e != nil {
			errs = append(errs, "failed to send remote_check: "+e.Error())
		}
		// Give the director a chance to (wrongly) reply, but never sleep past the
		// overall run deadline the other waits respect.
		if d := time.Until(runDeadline); d > 0 {
			if d > settle {
				d = settle
			}
			if err := sleepCtx(r.ctx, d); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if st, e := fleetSimStatus(simContainer); e != nil {
			errs = append(errs, "could not read simulator status to confirm the command was ignored: "+e.Error())
		} else if st.count(dirID, "rep.remote_check") > 0 {
			errs = append(errs, "self-managed director replied to a platform command (should ignore it)")
		} else {
			fmt.Println("  self-managed director ignored the platform command ✓")
		}

	case "enrollment":
		// Agent → platform connectivity. An agent (an agent: container in enrollment
		// mode — config hash device_id 0, enrollment_id != 0) connects to the
		// director and sends a check_enrollment request; the director (as JetStream
		// leader of its own node) forwards it to the platform over the fleet link.
		// The simulator auto-approves (FLEETSIM_AUTOENROLL=1) and the director relays
		// the approval to the agent. Verdict: the simulator observes the forwarded
		// enrollment (rep.check_enrollment), proving the agent→director→platform path.
		fmt.Println("  waiting for the agent's enrollment to be forwarded to the platform…")
		if c, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.check_enrollment", 1, scenarioDeadline()); !ok {
			errs = append(errs, fmt.Sprintf("director did not forward agent enrollment to the platform (got %d frames)", c))
		} else {
			finalCount = int64(c)
			fmt.Printf("  agent enrollment forwarded to platform (%d) ✓\n", c)
		}

	case "pipeline_data":
		// Delivered-pipeline / library content correctness. deliver_config pushed
		// an operational config carrying a real pipeline (and any library assets it
		// references — lookup CSV, grok pattern, schema) over the fleet VMF; the
		// generator floods the director's device. Two-part verdict:
		//   1. transformed records actually reach the receiver (count >= min), and
		//   2. they PASS the receiver's content check (required_substring / dedup /
		//      JSON) — which is what proves the pipeline + library were applied
		//      (e.g. a lookup added the enriched value to every record), not merely
		//      that bytes flowed through.
		// The fleet path otherwise ignores the receiver's content verdict; this is
		// the only scenario that folds it in.
		metricsPort, stopPortFwd, mErr := orch.ReceiverMetricsPort()
		if mErr != nil {
			errs = append(errs, "pipeline_data: receiver metrics unavailable: "+mErr.Error())
			break
		}
		defer stopPortFwd()
		minRecv := tc.Correctness.MinReceived
		if minRecv <= 0 {
			minRecv = 1
		}
		drainTimeout := time.Duration(tc.Correctness.DrainSeconds) * time.Second
		if drainTimeout <= 0 {
			drainTimeout = 2 * time.Minute
		}
		dd := time.Now().Add(drainTimeout)
		if dd.After(runDeadline) {
			dd = runDeadline
		}
		fmt.Printf("  waiting for transformed records through the delivered pipeline (receiver >= %s, up to %s)…\n",
			formatCount(minRecv), drainTimeout)
		for time.Now().Before(dd) {
			cur, qe := r.queryReceiverMetrics(metricsPort, 10*time.Second)
			if qe == nil {
				finalCount = cur.LinesReceived
				if cur.LinesReceived >= minRecv {
					break
				}
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		// One final read so the content verdict reflects the settled receiver
		// state.
		cur, qe := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if n, read := judgePipelineData(cur, qe, minRecv, tc.Correctness.RequiredSubstring, &errs); read {
			finalCount = n
		}

	case "pipeline_verify":
		// Delivered-target / library-schema correctness. deliver_config pushed an
		// operational config whose target writes columnar objects (parquet/avro) to
		// the object store using a delivered library schema; the generator floods the
		// director's device. The verdict reuses the generic DuckDB verifier
		// (runVerifier): it drains the bucket on its quiet-window and asserts no
		// duplicates + non-NULL columns. A column defined ONLY by the delivered
		// library schema surviving the columnar round-trip proves the schema was
		// delivered over the fleet link and applied by the target. The fleet path
		// otherwise never runs the verifier; this is the only scenario that does.
		fmt.Println("  running the DuckDB verifier against the delivered target's objects…")
		m, verr := r.runVerifier(orch, tc, tmpDir, runDeadline)
		if verr != nil {
			errs = append(errs, "verifier failed: "+verr.Error())
			break
		}
		finalCount = m.LinesReceived
		switch {
		case m.LinesReceived <= 0:
			errs = append(errs, "verifier found no rows in the object store — the delivered target/library schema did not produce output")
		case m.Passed == nil:
			errs = append(errs, "verifier returned no verdict")
		case !*m.Passed:
			if len(m.Errors) > 0 {
				errs = append(errs, "verifier verdict failed (delivered library schema not applied): "+strings.Join(m.Errors, "; "))
			} else {
				errs = append(errs, "verifier verdict failed (delivered library schema not applied)")
			}
		default:
			fmt.Printf("  verifier passed: %d rows, library-schema columns intact ✓\n", m.LinesReceived)
		}

	case "pipeline_verify_change":
		// Live UPDATE of a target/library schema, verified via the object store.
		// deliver_config (config A) was already delivered above and writes nothing
		// (its target's library schema is absent). Push config B (configs/update.vmf),
		// which adds the schema so the target starts writing, then run the DuckDB
		// verifier: rows with the library-defined columns appear only because the
		// pushed schema took effect live. A and B differ only in the schema file.
		changePath := filepath.Join(caseDir, "configs", "update.vmf")
		if _, statErr := os.Stat(changePath); statErr != nil {
			errs = append(errs, "pipeline_verify_change requires configs/update.vmf (config B with the added schema): "+statErr.Error())
			break
		}
		raw, e := os.ReadFile(changePath)
		if e != nil {
			errs = append(errs, "cannot read configs/update.vmf: "+e.Error())
			break
		}
		before := 0
		if st, se := fleetSimStatus(simContainer); se == nil {
			before = st.count(dirID, "rep.config")
		}
		fmt.Printf("  pushing changed VMF config (configs/update.vmf, %d bytes) — adds the target's library schema…\n", len(raw))
		if _, se := fleetSimSend(simContainer, dirID, "config",
			map[string]any{"data_b64": base64.StdEncoding.EncodeToString(raw)}); se != nil {
			errs = append(errs, "failed to push changed config: "+se.Error())
			break
		}
		if _, ok := fleetWaitCount(r.ctx, simContainer, dirID, "rep.config", before+1, scenarioDeadline()); !ok {
			errs = append(errs, "no config reply from director after the change push")
		}
		// Let the director reload + the target write under config B before verifying.
		if d := min(settle, time.Until(runDeadline)); d > 0 {
			if err := sleepCtx(r.ctx, d); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		fmt.Println("  running the DuckDB verifier against the post-update target objects…")
		m, verr := r.runVerifier(orch, tc, tmpDir, runDeadline)
		if verr != nil {
			errs = append(errs, "verifier failed: "+verr.Error())
			break
		}
		finalCount = m.LinesReceived
		switch {
		case m.LinesReceived <= 0:
			errs = append(errs, "verifier found no rows after the schema update — the pushed library schema did not take effect on the target")
		case m.Passed == nil:
			errs = append(errs, "verifier returned no verdict")
		case !*m.Passed:
			if len(m.Errors) > 0 {
				errs = append(errs, "verifier verdict failed after the schema update: "+strings.Join(m.Errors, "; "))
			} else {
				errs = append(errs, "verifier verdict failed after the schema update")
			}
		default:
			fmt.Printf("  delivery + verify after the live schema update: %d rows, columns intact ✓\n", m.LinesReceived)
		}
	}

	passed = len(errs) == 0
	return r.saveFleetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, simContainer, subjectContainer)
}

// saveFleetResult records the verdict and, on failure, dumps short log tails of
// the simulator and director to aid diagnosis.
func (r *Runner) saveFleetResult(tc *config.TestCase, subject config.Subject, configName string,
	orch orchestrator.Orchestrator, tmpDir string,
	startTime time.Time, finalCount int64, passed bool, errs []string, simContainer, subjectContainer string,
) (results.RunResult, error) {
	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()
	elapsed := time.Since(startTime).Seconds()
	label := tc.Fleet.Scenario
	if passed {
		fmt.Printf("  fleet automation (%s): PASSED ✓\n", label)
	} else {
		fmt.Printf("  fleet automation (%s): FAILED ✗\n", label)
		for _, c := range []string{simContainer, subjectContainer} {
			out, _ := exec.Command("docker", "logs", "--tail", "20", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		LinesOut:        finalCount,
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
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}
	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// ── CCF (Sentinel RestApiPoller) poller correctness ──────────────────────────

// ccfStats reads the mock CCF API's control-plane stats via `docker exec wget`
// (busybox wget ships in the bench-ccfapi alpine base; the control API is not
// host-published, it is reached inside the bench network).
func ccfStats(apiContainer string, ctrlPort int) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	url := fmt.Sprintf("http://127.0.0.1:%d/admin/stats", ctrlPort)
	out, err := exec.CommandContext(ctx, "docker", "exec", apiContainer,
		"wget", "-q", "-O", "-", url).Output()
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		return nil, fmt.Errorf("decode ccf stats: %w (raw: %.200s)", err, string(out))
	}
	return m, nil
}

// ccfSeed loads events into the mock: path "/admin/seed" replaces the store,
// "/admin/add" appends newer events (used by the time_window scenario).
func ccfSeed(apiContainer string, ctrlPort int, path string, count int) error {
	body, _ := json.Marshal(map[string]any{"count": count})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	url := fmt.Sprintf("http://127.0.0.1:%d%s", ctrlPort, path)
	out, err := exec.CommandContext(ctx, "docker", "exec", apiContainer,
		"wget", "-q", "-O", "-", "--post-data="+string(body), url).CombinedOutput()
	if err != nil {
		return fmt.Errorf("ccf seed %s: %w (out: %.200s)", path, err, string(out))
	}
	return nil
}

// ccfWaitLines polls the receiver until LinesReceived >= target or the deadline.
// Returns the last observed count and whether the target was reached.
func (r *Runner) ccfWaitLines(metricsPort int, target int64, deadline time.Time) (int64, bool) {
	var last int64
	for time.Now().Before(deadline) {
		if rm, err := r.queryReceiverMetrics(metricsPort, 5*time.Second); err == nil {
			last = rm.LinesReceived
			if last >= target {
				return last, true
			}
		}
		if sleepCtx(r.ctx, 3*time.Second) != nil {
			break
		}
	}
	return last, false
}

// ccfWaitStable polls the receiver until LinesReceived stops growing for two
// consecutive reads (or the deadline). Used to let over-delivery surface before
// asserting an exact count.
//
// The error is set when the deadline came and the last read had failed, or no
// read succeeded at all. The count is then out of date, or 0, and the caller
// must not judge it. Before, it was judged: a receiver that could not be read
// passed a check that nothing arrived.
func (r *Runner) ccfWaitStable(metricsPort int, deadline time.Time) (int64, error) {
	var last int64 = -1
	stable := 0
	var lastErr error
	for time.Now().Before(deadline) {
		rm, err := r.queryReceiverMetrics(metricsPort, 5*time.Second)
		lastErr = err
		if err == nil {
			if rm.LinesReceived == last {
				stable++
				if stable >= 2 && last >= 0 {
					return last, nil
				}
			} else {
				stable = 0
				last = rm.LinesReceived
			}
		}
		if sleepCtx(r.ctx, 3*time.Second) != nil {
			break
		}
	}
	switch {
	case lastErr != nil:
		return max(last, 0), lastErr
	case last < 0:
		return 0, errors.New("no read was made before the deadline")
	}
	return last, nil
}

// unreadFinalCount is why a check fails when ccfWaitStable could not read the
// receiver's final count. check says what is then not known, starting with
// "whether".
func unreadFinalCount(check string, err error) string {
	return fmt.Sprintf("could not read the receiver's final count, so it is not known %s: %v", check, err)
}

// runCCFCorrectness drives the director's `ccf` poller device against the bench
// mock CCF API. The director polls the mock with a real Sentinel RestApiPoller
// connector and forwards events to a TCP target the receiver collects. The driver
// seeds the mock, then asserts the scenario: pagination completeness (every seeded
// event delivered exactly once across pages), time-cursor incrementality (a second
// batch is delivered without re-delivering the first), auth, response format, or a
// negative bad-auth rejection.
func (r *Runner) runCCFCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	cc := tc.CCF

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  (ccf scenario=%q)\n",
		tc.Name, subject.Name, subject.Version, cc.Scenario)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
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

	runCfg := orchestrator.RunConfig{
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
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	apiContainer := cc.APIContainerOrDefault()
	ctrlPort := cc.CtrlPortOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	cleanup := []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, apiContainer}
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(cc.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(20 * time.Second)
	expected := int64(cc.ExpectRecordsOrDefault())

	// Start the mock CCF API + receiver FIRST and seed the mock BEFORE the director
	// begins polling. If the director came up alongside an empty mock, its first
	// poll could consume an empty page and advance its time cursor past the events
	// we then seed — so bring up the API + receiver, wait for the control plane,
	// seed, and only THEN start the director.
	apiService := strings.TrimPrefix(apiContainer, "bench-")
	fmt.Println("  starting mock CCF API + receiver…")
	if err := orch.UpServices(apiService, "receiver"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting ccf api + receiver: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("receiver metrics port: %w", err)
	}
	defer stopPortFwd()

	var passed bool
	var errs []string
	var finalCount int64

	// Wait for the mock CCF API control plane to answer (container booted).
	apiDeadline := time.Now().Add(warmup + 30*time.Second)
	apiReady := false
	for time.Now().Before(apiDeadline) {
		if _, e := ccfStats(apiContainer, ctrlPort); e == nil {
			apiReady = true
			break
		}
		if err := sleepCtx(r.ctx, 2*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if !apiReady {
		errs = append(errs, "mock CCF API never became reachable")
		return r.saveCCFResult(tc, subject, configName, startTime, finalCount, false, errs, apiContainer, subjectContainer)
	}

	// Seed the mock BEFORE the director's first poll fetches data.
	if cc.Scenario != "bad_auth" {
		fmt.Printf("  seeding mock CCF API with %d events…\n", cc.SeedCount)
		if e := ccfSeed(apiContainer, ctrlPort, "/admin/seed", cc.SeedCount); e != nil {
			errs = append(errs, "seed failed: "+e.Error())
			return r.saveCCFResult(tc, subject, configName, startTime, finalCount, false, errs, apiContainer, subjectContainer)
		}
	} else {
		// bad_auth: still seed so that, if auth were NOT enforced, events WOULD
		// flow — making the negative test meaningful.
		_ = ccfSeed(apiContainer, ctrlPort, "/admin/seed", 50)
	}

	// Now start the director (+ metrics collector); it polls the already-seeded mock.
	fmt.Println("  starting director…")
	if err := orch.UpServices("subject", "collector"); err != nil {
		return results.RunResult{}, fmt.Errorf("starting director: %w", err)
	}

	deliverDeadline := time.Now().Add(warmup + settle)
	if deliverDeadline.After(runDeadline) {
		deliverDeadline = runDeadline
	}

	switch cc.Scenario {
	case "bad_auth":
		// Negative: the device credential mismatches the mock. First wait until the
		// mock records an auth failure — proof the director actually polled and was
		// rejected (401), not that it simply hadn't started polling yet. (Don't use
		// the receiver-stable wait here: a receiver pinned at 0 looks "stable"
		// within seconds, long before the director's first poll.) Then assert
		// nothing was delivered.
		fmt.Printf("  waiting for the director to poll + be rejected (up to %s)…\n", time.Until(deliverDeadline).Round(time.Second))
		rejected := false
		for time.Now().Before(deliverDeadline) {
			if st, e := ccfStats(apiContainer, ctrlPort); e == nil {
				if af, _ := st["auth_failures"].(float64); af > 0 {
					rejected = true
					fmt.Printf("  mock rejected the bad credential with 401 (auth_failures=%d) ✓\n", int(af))
					break
				}
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		if !rejected {
			errs = append(errs, "mock recorded no auth failures within the window — the director never polled")
		}
		// Give any (erroneous) delivery a moment to surface, then assert zero.
		got, serr := r.ccfWaitStable(metricsPort, time.Now().Add(12*time.Second))
		finalCount = got
		switch {
		case serr != nil:
			errs = append(errs, unreadFinalCount("whether a bad credential delivered nothing", serr))
		case got > 0:
			errs = append(errs, fmt.Sprintf("delivered %d records despite a bad credential (auth not enforced)", got))
		default:
			fmt.Println("  no events delivered with a bad credential ✓")
		}

	case "time_window":
		// Phase 1: the first poll delivers the seeded batch.
		fmt.Printf("  waiting for the first batch (%d) to be delivered…\n", cc.SeedCount)
		c1, ok1 := r.ccfWaitLines(metricsPort, int64(cc.SeedCount), deliverDeadline)
		if !ok1 {
			errs = append(errs, fmt.Sprintf("first batch incomplete: got %d of %d", c1, cc.SeedCount))
			finalCount = c1
			return r.saveCCFResult(tc, subject, configName, startTime, finalCount, false, errs, apiContainer, subjectContainer)
		}
		fmt.Printf("  first batch delivered: %d ✓\n", c1)

		// Add a newer batch; only these (ts > cursor) must arrive next poll.
		fmt.Printf("  adding %d newer events (after the cursor)…\n", cc.AddCount)
		if e := ccfSeed(apiContainer, ctrlPort, "/admin/add", cc.AddCount); e != nil {
			errs = append(errs, "add failed: "+e.Error())
			finalCount = c1
			return r.saveCCFResult(tc, subject, configName, startTime, finalCount, false, errs, apiContainer, subjectContainer)
		}
		incDeadline := time.Now().Add(settle + 30*time.Second)
		if incDeadline.After(runDeadline) {
			incDeadline = runDeadline
		}
		_, ok2 := r.ccfWaitLines(metricsPort, expected, incDeadline)
		// The waited count is superseded — let any erroneous re-delivery settle and
		// take the stabilized count as the value to judge.
		c2, serr := r.ccfWaitStable(metricsPort, time.Now().Add(15*time.Second))
		finalCount = c2
		if serr != nil {
			errs = append(errs, unreadFinalCount("whether the incremental batch arrived exactly once", serr))
		} else if !ok2 && c2 < expected {
			errs = append(errs, fmt.Sprintf("incremental batch incomplete: got %d of %d (cursor may not advance)", c2, expected))
		} else if c2 > expected {
			errs = append(errs, fmt.Sprintf("over-delivery: got %d, expected %d (cursor re-delivered prior events)", c2, expected))
		} else {
			fmt.Printf("  incremental delivery exact: %d (= %d seeded + %d new), no re-delivery ✓\n", c2, cc.SeedCount, cc.AddCount)
		}

	default: // pagination, auth, format
		fmt.Printf("  waiting for all %d events to be delivered across pages (up to %s)…\n", expected, time.Until(deliverDeadline).Round(time.Second))
		_, ok := r.ccfWaitLines(metricsPort, expected, deliverDeadline)
		// The waited count is superseded — allow a couple extra reads so duplicate
		// pages (over-delivery) surface, and take the stabilized count.
		got, serr := r.ccfWaitStable(metricsPort, time.Now().Add(15*time.Second))
		finalCount = got
		if serr != nil {
			errs = append(errs, unreadFinalCount("whether every page arrived exactly once", serr))
		} else if !ok && got < expected {
			errs = append(errs, fmt.Sprintf("under-delivery: got %d of %d (a page may have been dropped)", got, expected))
		} else if got > expected {
			errs = append(errs, fmt.Sprintf("over-delivery: got %d, expected %d (a page may have been re-fetched)", got, expected))
		} else {
			fmt.Printf("  delivered exactly %d events across pages ✓\n", got)
		}
	}

	// Secondary check: the receiver's own content validation (required substring +
	// JSON), if the case enabled it. A failed receiver verdict means records were
	// delivered but malformed / missing the marker.
	if rm, e := r.queryReceiverMetrics(metricsPort, 5*time.Second); e == nil && rm.Passed != nil && !*rm.Passed && len(rm.Errors) > 0 && cc.Scenario != "bad_auth" {
		errs = append(errs, "receiver content validation failed: "+strings.Join(rm.Errors, ", "))
	}

	passed = len(errs) == 0
	return r.saveCCFResult(tc, subject, configName, startTime, finalCount, passed, errs, apiContainer, subjectContainer)
}

// saveCCFResult records the CCF verdict and, on failure, dumps short log tails of
// the mock API and director to aid diagnosis.
func (r *Runner) saveCCFResult(tc *config.TestCase, subject config.Subject, configName string,
	startTime time.Time, finalCount int64, passed bool, errs []string, apiContainer, subjectContainer string,
) (results.RunResult, error) {
	elapsed := time.Since(startTime).Seconds()
	label := tc.CCF.Scenario
	if passed {
		fmt.Printf("  ccf poller (%s): PASSED ✓\n", label)
	} else {
		fmt.Printf("  ccf poller (%s): FAILED ✗\n", label)
		for _, c := range []string{apiContainer, subjectContainer} {
			out, _ := exec.Command("docker", "logs", "--tail", "30", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}

	result := results.RunResult{
		TestName:    tc.Name,
		Config:      configName,
		Subject:     subject.Name,
		Version:     subject.Version,
		Hardware:    hardwareID(),
		Timestamp:   startTime,
		DurationSec: elapsed,
		LinesOut:    finalCount,
		Passed:      &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}
	dir, err := r.saveResult(result, "")
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// ── HTTP / Splunk-HEC source correctness ─────────────────────────────────────

// httpSenderStats reads the bench-httpsender's /stats over the bench network.
func httpSenderStats(senderContainer string, ctrlPort int) (sent, accepted, rejected int64, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	url := fmt.Sprintf("http://127.0.0.1:%d/stats", ctrlPort)
	out, e := exec.CommandContext(ctx, "docker", "exec", senderContainer,
		"wget", "-q", "-O", "-", url).Output()
	if e != nil {
		return 0, 0, 0, e
	}
	var m map[string]int64
	if e := json.Unmarshal(out, &m); e != nil {
		return 0, 0, 0, fmt.Errorf("decode sender stats: %w (raw: %.200s)", e, string(out))
	}
	return m["sent"], m["accepted"], m["rejected"], nil
}

// runHTTPSourceCorrectness drives the director's HTTP / Splunk-HEC SOURCE listener
// with the bench-httpsender: the sender POSTs one event per request (HMAC/basic/
// header/HEC-token auth, optional gzip/TLS) and the director forwards each to the
// receiver. For "deliver" the driver asserts every event arrives; for "reject" it
// asserts nothing arrives AND the sender saw the requests rejected (4xx); for
// "drop" it asserts nothing arrives BUT the sender was accepted (200) — an
// accept-then-drop path such as a tenant-gate route pipeline.
func (r *Runner) runHTTPSourceCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	hs := tc.HTTPSource

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  (http_source scenario=%q)\n",
		tc.Name, subject.Name, subject.Version, hs.Scenario)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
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

	runCfg := orchestrator.RunConfig{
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
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	senderContainer := hs.SenderContainerOrDefault()
	ctrlPort := hs.SenderCtrlPortOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	cleanup := []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, senderContainer}
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(hs.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(20 * time.Second)
	expected := int64(hs.Count)

	fmt.Println("  starting director + http sender + receiver…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting http_source topology: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("receiver metrics port: %w", err)
	}
	defer stopPortFwd()

	var passed bool
	var errs []string
	var finalCount int64

	deadline := time.Now().Add(warmup + settle)
	if deadline.After(runDeadline) {
		deadline = runDeadline
	}

	if hs.Scenario == "reject" {
		// Wait until the sender finished POSTing (all rejected), then assert nothing
		// was delivered. Poll the sender's /stats for sent>=count.
		fmt.Printf("  asserting the source REJECTS every request (up to %s)…\n", time.Until(deadline).Round(time.Second))
		for time.Now().Before(deadline) {
			if s, _, _, e := httpSenderStats(senderContainer, ctrlPort); e == nil && s >= expected {
				break
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		got, serr := r.ccfWaitStable(metricsPort, time.Now().Add(12*time.Second))
		finalCount = got
		_, accepted, rejected, e := httpSenderStats(senderContainer, ctrlPort)
		switch {
		case serr != nil:
			errs = append(errs, unreadFinalCount("whether a bad credential delivered nothing", serr))
		case got > 0:
			errs = append(errs, fmt.Sprintf("delivered %d records despite a bad credential (auth not enforced)", got))
		default:
			fmt.Println("  no events delivered with a bad credential ✓")
		}
		// The reject verdict must rest on positive sender-side evidence: if /stats
		// is unavailable we can't confirm the requests were actually sent + rejected,
		// so fail rather than pass on "nothing delivered" alone.
		if e != nil {
			errs = append(errs, "could not read sender /stats to confirm rejections: "+e.Error())
		} else if rejected < expected {
			errs = append(errs, fmt.Sprintf("sender saw only %d/%d rejections (accepted=%d) — source may not be enforcing auth", rejected, expected, accepted))
		} else {
			fmt.Printf("  source rejected all %d requests ✓\n", rejected)
		}
	} else if hs.Scenario == "drop" {
		// The source ACCEPTS every request (valid credential) but a downstream
		// pipeline DROPS the records — e.g. a tenant-gate route pipeline that
		// drops records whose _vmetric.event.tenant_id doesn't match. Nothing
		// reaches the receiver. Unlike "reject", the verdict rests on the sender
		// being ACCEPTED (not 4xx) AND the receiver getting nothing — that is what
		// distinguishes a pipeline drop from an auth rejection.
		fmt.Printf("  asserting the source ACCEPTS every request but the pipeline DROPS them (up to %s)…\n", time.Until(deadline).Round(time.Second))
		for time.Now().Before(deadline) {
			if s, _, _, e := httpSenderStats(senderContainer, ctrlPort); e == nil && s >= expected {
				break
			}
			if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		got, serr := r.ccfWaitStable(metricsPort, time.Now().Add(12*time.Second))
		finalCount = got
		_, accepted, rejected, e := httpSenderStats(senderContainer, ctrlPort)
		switch {
		case serr != nil:
			errs = append(errs, unreadFinalCount("whether the pipeline dropped every record", serr))
		case got > 0:
			errs = append(errs, fmt.Sprintf("delivered %d records; expected the pipeline to drop all of them", got))
		default:
			fmt.Println("  no events delivered (accepted, then dropped by the pipeline) ✓")
		}
		// Positive sender-side evidence: the requests must have been ACCEPTED
		// (a pipeline drop, not an auth reject). If /stats is unavailable or the
		// sender saw rejections, this isn't the accept-then-drop path we intend.
		if e != nil {
			errs = append(errs, "could not read sender /stats to confirm acceptance: "+e.Error())
		} else if accepted < expected {
			errs = append(errs, fmt.Sprintf("sender saw only %d/%d accepted (rejected=%d) — requests were not accepted at the source; expected accept-then-drop, not an auth reject", accepted, expected, rejected))
		} else {
			fmt.Printf("  source accepted all %d requests; pipeline dropped them ✓\n", accepted)
		}
	} else {
		// deliver: every posted event must reach the receiver.
		fmt.Printf("  waiting for all %d events to be delivered (up to %s)…\n", expected, time.Until(deadline).Round(time.Second))
		got, ok := r.ccfWaitLines(metricsPort, expected, deadline)
		// Keep the reached count; only let a higher stabilized read (over-delivery)
		// replace it, so the exact-count checks below stay meaningful.
		stable, serr := r.ccfWaitStable(metricsPort, time.Now().Add(12*time.Second))
		if serr == nil && stable > got {
			got = stable
		}
		finalCount = got
		_, accepted, rejected, _ := httpSenderStats(senderContainer, ctrlPort)
		if serr != nil {
			errs = append(errs, unreadFinalCount("whether every event arrived exactly once", serr))
		} else if !ok && got < expected {
			errs = append(errs, fmt.Sprintf("under-delivery: got %d of %d (sender accepted=%d rejected=%d)", got, expected, accepted, rejected))
		} else if got > expected {
			errs = append(errs, fmt.Sprintf("over-delivery: got %d, expected %d", got, expected))
		} else {
			fmt.Printf("  delivered exactly %d events (sender accepted=%d) ✓\n", got, accepted)
		}
		if rm, e := r.queryReceiverMetrics(metricsPort, 5*time.Second); e == nil && rm.Passed != nil && !*rm.Passed && len(rm.Errors) > 0 {
			errs = append(errs, "receiver content validation failed: "+strings.Join(rm.Errors, ", "))
		}
	}

	passed = len(errs) == 0
	return r.saveHTTPSourceResult(tc, subject, configName, startTime, finalCount, passed, errs, senderContainer, subjectContainer)
}

func (r *Runner) saveHTTPSourceResult(tc *config.TestCase, subject config.Subject, configName string,
	startTime time.Time, finalCount int64, passed bool, errs []string, senderContainer, subjectContainer string,
) (results.RunResult, error) {
	elapsed := time.Since(startTime).Seconds()
	if passed {
		fmt.Printf("  http source (%s): PASSED ✓\n", tc.HTTPSource.Scenario)
	} else {
		fmt.Printf("  http source (%s): FAILED ✗\n", tc.HTTPSource.Scenario)
		for _, c := range []string{senderContainer, subjectContainer} {
			out, _ := exec.Command("docker", "logs", "--tail", "30", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}
	result := results.RunResult{
		TestName: tc.Name, Config: configName, Subject: subject.Name, Version: subject.Version,
		Hardware: hardwareID(), Timestamp: startTime, DurationSec: elapsed, LinesOut: finalCount, Passed: &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}
	dir, err := r.saveResult(result, "")
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// ── ClickHouse target correctness (real clickhouse-server + SQL verify) ───────

// chExec runs a clickhouse-client query inside the clickhouse-server container.
func chExec(chContainer, query string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", chContainer,
		"clickhouse-client", "--query", query).CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("clickhouse-client: %w (out: %.300s)", err, string(out))
	}
	return strings.TrimSpace(string(out)), nil
}

// chRowsAndDistinct returns the row count of table, and how many different
// values its message column holds. One statement reads both, so both describe
// the same rows. Read apart, a row that arrives between the two reads could
// hide a copy: the row count would be from before it, and the count of
// different messages from after. It asks up to three times, because one failed
// query should not fail a run that took minutes.
func (r *Runner) chRowsAndDistinct(chContainer, table string) (rows, distinct int64, err error) {
	for try := 1; try <= 3; try++ {
		if try > 1 {
			// A run that is interrupted here stops in the caller, which
			// looks at the context
			if serr := sleepCtx(r.ctx, 2*time.Second); serr != nil {
				return 0, 0, serr
			}
		}
		var out string
		if out, err = chExec(chContainer, "SELECT count(), uniqExact(message) FROM "+table); err != nil {
			continue
		}
		if rows, distinct, err = parseClickHouseCounts(out); err == nil {
			return rows, distinct, nil
		}
	}
	return 0, 0, err
}

// runClickHouseTargetCorrectness drives TCP into a director whose clickhouse target
// ingests (HTTP JSONEachRow) into a real clickhouse-server, then verifies the row
// count by SQL — proving the high-throughput log-ingest path end to end. For a
// case that tracks unique lines it also verifies the number of different
// messages, so that rows lost and others stored twice cannot cancel out.
func (r *Runner) runClickHouseTargetCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	ch := tc.ClickHouseTarget

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  (clickhouse target verify)\n", tc.Name, subject.Name, subject.Version)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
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
	runCfg := orchestrator.RunConfig{
		TestCase: tc, Subject: subject, ConfigName: configName, ConfigSrcPath: srcCfg, CaseDir: caseDir, TmpDir: tmpDir,
		GeneratorImage: r.opts.GeneratorImage, ReceiverImage: r.opts.ReceiverImage, CollectorImage: r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort, ExtraSubjectEnv: extraEnv, CPULimit: r.runCPULimit, MemLimit: r.runMemLimit,
	}
	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	chContainer := ch.CHContainerOrDefault()
	db, table := ch.DatabaseOrDefault(), ch.TableOrDefault()
	fqTable := db + "." + table
	subjectContainer := "bench-subject-" + subject.Name
	cleanup := []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, chContainer}
	for _, c := range cleanup {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(ch.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(30 * time.Second)
	expected := int64(ch.ExpectRecords)

	fmt.Println("  starting director + clickhouse-server + generator…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting clickhouse topology: %w", err)
	}

	var passed bool
	var errs []string
	var finalCount int64

	// Wait for ClickHouse to accept queries, then create the DB + table BEFORE the
	// generator's data reaches the director's clickhouse target (held by warmup).
	chDeadline := time.Now().Add(warmup + 30*time.Second)
	ready := false
	for time.Now().Before(chDeadline) {
		if _, e := chExec(chContainer, "SELECT 1"); e == nil {
			ready = true
			break
		}
		if err := sleepCtx(r.ctx, 2*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if !ready {
		errs = append(errs, "clickhouse-server never became reachable")
		return r.saveClickHouseTargetResult(tc, subject, configName, orch, tmpDir, startTime, 0, false, errs, chContainer, subjectContainer)
	}
	if _, e := chExec(chContainer, "CREATE DATABASE IF NOT EXISTS "+db); e != nil {
		errs = append(errs, "create database: "+e.Error())
		return r.saveClickHouseTargetResult(tc, subject, configName, orch, tmpDir, startTime, 0, false, errs, chContainer, subjectContainer)
	}
	// Flexible log table: the director sends {"message": "...", "@timestamp": "..."}
	// (raw) or normalized JSON; skip_unknown_fields tolerates extra keys, so a
	// minimal message+timestamp table captures every event for the count check.
	// A case may override the DDL (custom_table cases) via create_table_sql with a
	// {{TABLE}} placeholder. The default table also serves the raw-message formats
	// (tabseparatedraw/parquet/native write only `message`; the rest DEFAULT).
	createTable := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (message String, `@timestamp` String DEFAULT '', ts DateTime DEFAULT now()) ENGINE = MergeTree ORDER BY ts",
		fqTable,
	)
	if ch.CreateTableSQL != "" {
		createTable = strings.ReplaceAll(ch.CreateTableSQL, "{{TABLE}}", fqTable)
	}
	if _, e := chExec(chContainer, createTable); e != nil {
		errs = append(errs, "create table: "+e.Error())
		return r.saveClickHouseTargetResult(tc, subject, configName, orch, tmpDir, startTime, 0, false, errs, chContainer, subjectContainer)
	}
	fmt.Printf("  clickhouse ready; table %s created ✓\n", fqTable)

	// Resilience: restart the clickhouse-server mid-run once some rows have landed.
	// The director's CH target must reconnect and retry the batches that failed
	// during the downtime so the final count still reaches ExpectRecords.
	if ch.RestartMidRun {
		// Bound the resilience goroutine to THIS run: `stop` is closed when the run
		// returns and we then wait on `done`, so it can never restart the
		// fixed-name (shared) clickhouse container into a later run or during teardown.
		stop := make(chan struct{})
		done := make(chan struct{})
		defer func() { close(stop); <-done }()
		go func() {
			defer close(done)
			for i := 0; i < 40; i++ {
				if out, e := chExec(chContainer, "SELECT count() FROM "+fqTable); e == nil {
					if n, perr := strconv.ParseInt(strings.TrimSpace(out), 10, 64); perr == nil && n > 0 {
						break
					}
				}
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
				}
			}
			// Don't restart if the run already ended (no bleed into teardown/next run).
			select {
			case <-stop:
				return
			default:
			}
			fmt.Println("  restart_mid_run: restarting clickhouse-server…")
			_ = exec.Command("docker", "restart", "-t", "2", chContainer).Run()
			fmt.Println("  restart_mid_run: clickhouse-server restarted; target must reconnect + retry")
		}()
	}

	// Poll the row count until it reaches the expected total (or the deadline).
	countDeadline := time.Now().Add(warmup + settle)
	if countDeadline.After(runDeadline) {
		countDeadline = runDeadline
	}
	fmt.Printf("  waiting for %d rows in %s (up to %s)…\n", expected, fqTable, time.Until(countDeadline).Round(time.Second))
	for time.Now().Before(countDeadline) {
		out, e := chExec(chContainer, "SELECT count() FROM "+fqTable)
		if e == nil {
			if n, perr := strconv.ParseInt(strings.TrimSpace(out), 10, 64); perr == nil {
				finalCount = n
				if n >= expected {
					break
				}
			}
		}
		if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	// Let any late/duplicate inserts settle, then re-read for an exact check.
	if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}
	if out, e := chExec(chContainer, "SELECT count() FROM "+fqTable); e == nil {
		if n, perr := strconv.ParseInt(strings.TrimSpace(out), 10, 64); perr == nil {
			finalCount = n
		}
	}

	// A case that tracks unique lines is also judged by how many different
	// messages the table holds: a run that lost rows and stored as many others
	// twice has the expected row count too (judgeClickHouseTarget). Both counts
	// come from one statement, and that row count replaces the one read above,
	// so the verdict judges one state of the table.
	counts := clickHouseCounts{Rows: finalCount}
	unique := tc.TracksUniqueLines()
	if unique {
		rows, distinct, cerr := r.chRowsAndDistinct(chContainer, fqTable)
		if err := r.ctx.Err(); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		if cerr != nil {
			counts.DistinctErr = cerr
		} else {
			finalCount = rows
			counts = clickHouseCounts{Rows: rows, Distinct: distinct}
		}
	}
	reasons := judgeClickHouseTarget(expected, unique, counts)
	errs = append(errs, reasons...)
	if len(reasons) == 0 {
		if unique {
			fmt.Printf("  clickhouse ingested exactly %d rows, each with a different message ✓\n", finalCount)
		} else {
			fmt.Printf("  clickhouse ingested exactly %d rows ✓\n", finalCount)
		}
	}

	passed = len(errs) == 0
	return r.saveClickHouseTargetResult(tc, subject, configName, orch, tmpDir, startTime, finalCount, passed, errs, chContainer, subjectContainer)
}

func (r *Runner) saveClickHouseTargetResult(tc *config.TestCase, subject config.Subject, configName string,
	orch orchestrator.Orchestrator, tmpDir string,
	startTime time.Time, finalCount int64, passed bool, errs []string, chContainer, subjectContainer string,
) (results.RunResult, error) {
	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()
	elapsed := time.Since(startTime).Seconds()
	if passed {
		fmt.Println("  clickhouse target: PASSED ✓")
	} else {
		fmt.Println("  clickhouse target: FAILED ✗")
		for _, c := range []string{chContainer, subjectContainer} {
			out, _ := exec.Command("docker", "logs", "--tail", "30", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	result := results.RunResult{
		TestName: tc.Name, Config: configName, Subject: subject.Name, Version: subject.Version,
		Hardware: hardwareID(), Timestamp: startTime, DurationSec: elapsed, LinesOut: finalCount, Passed: &passed,
		AvgCPUPercent: metrics.CPUAvg, MaxCPUPercent: metrics.CPUMax,
		AvgMemMB: metrics.MemAvgMB, MaxMemMB: metrics.MemMaxMB,
		DiskReadBytes: metrics.DiskRead, DiskWriteBytes: metrics.DiskWrite,
		NetRecvBytes: metrics.NetRecv, NetSendBytes: metrics.NetSend,
		IOThroughputAvg: metrics.IOThroughputAvg,
		LoadAvg1:        metrics.LoadAvg1, LoadAvg5: metrics.LoadAvg5, LoadAvg15: metrics.LoadAvg15,
		SystemCPUs: sysCPUs, SystemMemMB: sysMemMB,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}
	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// ── MQTT target correctness (mosquitto + mosquitto_sub counter) ───────────────

// mqttSubLineCount counts the lines mosquitto_sub has appended to its recv file.
// `file` comes from the case YAML, so it is passed as a separate argument (no
// `sh -c` interpolation) to avoid shell injection; a missing file makes `wc`
// exit non-zero, which we treat as 0.
func mqttSubLineCount(subContainer, file string) int64 {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", subContainer, "wc", "-l", file).Output()
	if err != nil {
		return 0
	}
	// `wc -l <file>` prints "<count> <file>"; take the leading count.
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return 0
	}
	n, _ := strconv.ParseInt(fields[0], 10, 64)
	return n
}

// runMQTTTargetCorrectness drives TCP into a director whose mqtt target publishes
// to a mosquitto broker; a mosquitto_sub sidecar records every message and the
// driver verifies the count.
func (r *Runner) runMQTTTargetCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	mc := tc.MQTTTarget

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	orch, caseDir, tmpDir, err := r.setupAuxRun(tc, subject, configName)
	if err != nil {
		return results.RunResult{}, err
	}
	_ = caseDir
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	fmt.Printf("→ test=%s  subject=%s  version=%s  (mqtt target verify)\n", tc.Name, subject.Name, subject.Version)

	subContainer := mc.SubContainerOrDefault()
	recvFile := mc.RecvFileOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	for _, c := range []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, subContainer} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(mc.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(25 * time.Second)
	expected := int64(mc.ExpectRecords)

	fmt.Println("  starting director + mosquitto + subscriber + generator…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting mqtt topology: %w", err)
	}

	var errs []string
	var finalCount int64
	deadline := time.Now().Add(warmup + settle)
	if deadline.After(runDeadline) {
		deadline = runDeadline
	}
	fmt.Printf("  waiting for %d messages at the mqtt subscriber (up to %s)…\n", expected, time.Until(deadline).Round(time.Second))
	for time.Now().Before(deadline) {
		finalCount = mqttSubLineCount(subContainer, recvFile)
		if finalCount >= expected {
			break
		}
		if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}
	finalCount = mqttSubLineCount(subContainer, recvFile)
	if finalCount < expected {
		errs = append(errs, fmt.Sprintf("under-delivery: %d of %d messages received by the subscriber", finalCount, expected))
	} else if finalCount > expected {
		errs = append(errs, fmt.Sprintf("over-delivery: %d messages, expected %d", finalCount, expected))
	} else {
		fmt.Printf("  mqtt subscriber received exactly %d messages ✓\n", finalCount)
	}

	passed := len(errs) == 0
	return r.saveAuxResult(tc, subject, configName, "mqtt target", startTime, finalCount, passed, errs, subContainer, subjectContainer)
}

// ── Redis source correctness (publisher sidecar → receiver) ───────────────────

// runRedisSourceCorrectness has a publisher sidecar PUBLISH to a redis channel;
// the director's redis source consumes and forwards to the receiver, which the
// driver counts.
func (r *Runner) runRedisSourceCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	rc := tc.RedisSource

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	orch, _, tmpDir, err := r.setupAuxRun(tc, subject, configName)
	if err != nil {
		return results.RunResult{}, err
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	fmt.Printf("→ test=%s  subject=%s  version=%s  (redis source verify)\n", tc.Name, subject.Name, subject.Version)

	pubContainer := rc.PubContainerOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	for _, c := range []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, pubContainer} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(rc.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(25 * time.Second)
	expected := int64(rc.ExpectRecords)

	fmt.Println("  starting director + redis + publisher + receiver…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting redis topology: %w", err)
	}
	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("receiver metrics port: %w", err)
	}
	defer stopPortFwd()

	var errs []string

	// Reject (negative): the source must NOT subscribe (e.g. wrong auth). Wait the
	// settle window, then assert the receiver count stays <= ExpectMax.
	if rc.Reject {
		settleDeadline := time.Now().Add(warmup + settle)
		if settleDeadline.After(runDeadline) {
			settleDeadline = runDeadline
		}
		for time.Now().Before(settleDeadline) {
			if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		got, serr := r.ccfWaitStable(metricsPort, time.Now().Add(10*time.Second))
		if serr != nil {
			errs = append(errs, unreadFinalCount("whether the redis source rejected its input", serr))
		} else if got > int64(rc.ExpectMax) {
			errs = append(errs, fmt.Sprintf("reject failed: %d records reached the receiver (expected <= %d) — the redis source accepted input it should have rejected", got, rc.ExpectMax))
		} else {
			fmt.Printf("  redis source correctly rejected (no subscribe): %d <= %d ✓\n", got, rc.ExpectMax)
		}
		passed := len(errs) == 0
		return r.saveAuxResult(tc, subject, configName, "redis source (reject)", startTime, got, passed, errs, pubContainer, subjectContainer)
	}

	deadline := time.Now().Add(warmup + settle)
	if deadline.After(runDeadline) {
		deadline = runDeadline
	}
	fmt.Printf("  waiting for %d records delivered from the redis source (up to %s)…\n", expected, time.Until(deadline).Round(time.Second))
	got, _ := r.ccfWaitLines(metricsPort, expected, deadline)
	// Keep the reached count; only a higher stabilized read (over-delivery) replaces it.
	stable, serr := r.ccfWaitStable(metricsPort, time.Now().Add(12*time.Second))
	if serr == nil && stable > got {
		got = stable
	}
	finalCount := got
	if serr != nil {
		errs = append(errs, unreadFinalCount("whether every record from the redis source arrived exactly once", serr))
	} else if got < expected {
		errs = append(errs, fmt.Sprintf("under-delivery: %d of %d records from the redis source", got, expected))
	} else if got > expected {
		errs = append(errs, fmt.Sprintf("over-delivery: %d records, expected %d", got, expected))
	} else {
		fmt.Printf("  redis source delivered exactly %d records ✓\n", got)
	}

	passed := len(errs) == 0
	return r.saveAuxResult(tc, subject, configName, "redis source", startTime, finalCount, passed, errs, pubContainer, subjectContainer)
}

// endpointSourceCeilingQuietPeriod is how long a case that states an
// endpoint_source.expect_max keeps watching after its floor is met, before the
// ceiling is judged. Short on purpose: excess records arrive in a burst, so this
// only has to outlast one, and a longer wait would tax every ceiling case.
const endpointSourceCeilingQuietPeriod = 30 * time.Second

// earliest returns whichever instant comes first — used to keep a step's own
// deadline inside the run budget.
func earliest(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}

	return b
}

// budgetedTimeout clamps a step's timeout to the budget left before deadline, never
// returning a non-positive value: a zero timeout would read as "no deadline" to the
// callers here, which is the opposite of what a spent budget means.
func budgetedTimeout(deadline time.Time, want time.Duration) time.Duration {
	if remaining := time.Until(deadline); remaining < want {
		if remaining < time.Second {
			return time.Second
		}

		return remaining
	}

	return want
}

// runEndpointSourceCorrectness drives a director source the bench generator can't
// feed (snmptrap, tftp, smtp, …) via a generic CLI-sender endpoint and counts at
// the receiver. The sender is an `endpoints:` container in the case; the driver
// just waits for the receiver to reach endpoint_source.expect_min. Tolerant of the
// best-effort loss of UDP senders (expect_min, not exact) unless the case also
// states an expect_max, which makes the count a window — see the ceiling below.
func (r *Runner) runEndpointSourceCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	es := tc.EndpointSource

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	orch, _, tmpDir, err := r.setupAuxRun(tc, subject, configName)
	if err != nil {
		return results.RunResult{}, err
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	fmt.Printf("→ test=%s  subject=%s  version=%s  (endpoint source verify)\n", tc.Name, subject.Name, subject.Version)

	senderContainer := es.SenderContainerOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	for _, c := range []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, senderContainer} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(es.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(30 * time.Second)
	expectMin := int64(es.ExpectMin)

	fmt.Println("  starting director + CLI sender + receiver…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting endpoint-source topology: %w", err)
	}
	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("receiver metrics port: %w", err)
	}
	defer stopPortFwd()

	var errs []string

	// Reject (negative): the source must NOT deliver. Wait the settle window for
	// the sender to finish, then assert the receiver count stays <= expect_max.
	if es.Reject {
		settleDeadline := time.Now().Add(warmup + settle)
		if settleDeadline.After(runDeadline) {
			settleDeadline = runDeadline
		}
		fmt.Printf("  reject case: waiting %s then asserting ≤ %d records reached the receiver…\n", time.Until(settleDeadline).Round(time.Second), es.ExpectMax)
		for time.Now().Before(settleDeadline) {
			if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
				return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
			}
		}
		got, serr := r.ccfWaitStable(metricsPort, time.Now().Add(10*time.Second))
		if serr != nil {
			errs = append(errs, unreadFinalCount("whether the source rejected its input", serr))
		} else if got > int64(es.ExpectMax) {
			errs = append(errs, fmt.Sprintf("reject failed: %d records reached the receiver (expected ≤ %d) — the source accepted input it should have rejected", got, es.ExpectMax))
		} else {
			fmt.Printf("  source correctly rejected input: %d ≤ %d ✓\n", got, es.ExpectMax)
		}
		passed := len(errs) == 0
		return r.saveAuxResult(tc, subject, configName, "endpoint source (reject)", startTime, got, passed, errs, senderContainer, subjectContainer)
	}

	deadline := time.Now().Add(warmup + settle)
	if deadline.After(runDeadline) {
		deadline = runDeadline
	}
	fmt.Printf("  waiting for ≥ %d records delivered from the source (up to %s)…\n", expectMin, time.Until(deadline).Round(time.Second))
	got, reached := r.ccfWaitLines(metricsPort, expectMin, deadline)
	// Let it settle a little past the threshold to surface the final count. The
	// floor was judged on a count that was read, so a settle that ends on a
	// failed read keeps that count, and the ceiling below reads a fresh one.
	if stable, serr := r.ccfWaitStable(metricsPort, time.Now().Add(10*time.Second)); serr != nil {
		fmt.Printf("  (could not read the receiver's count after it settled: %v)\n", serr)
	} else if stable > got {
		got = stable
	}
	finalCount := got
	if !reached {
		errs = append(errs, fmt.Sprintf("under-delivery: %d of ≥%d records from the source", got, expectMin))
	} else {
		fmt.Printf("  source delivered %d records (≥ %d) ✓\n", got, expectMin)
	}

	// Ceiling, when the case states one. A floor alone cannot fail a case whose
	// records ARE its assertion: a subject that forwards more than it was asked to
	// (a filter that silently stopped matching, a duplicated route, an evidence line
	// the case did not intend) clears any expect_min. Cases that encode content in
	// the count set expect_max == expect_min and become exact.
	//
	// The extra wait is deliberately short rather than the full settle window: a
	// runaway forwarder delivers its excess within a second or two, and charging
	// every ceiling case the whole window would add minutes per case for nothing.
	if reached && es.ExpectMax > 0 {
		// Bounded by the run budget: the floor above is capped at runDeadline, and a
		// case that reached it late must not push the run past --timeout on the way
		// out. No budget left is a timeout, not a pass.
		quietUntil := time.Now().Add(endpointSourceCeilingQuietPeriod)
		if quietUntil.After(runDeadline) {
			quietUntil = runDeadline
		}

		remaining := time.Until(quietUntil)
		if remaining <= 0 {
			// No budget means the window was never watched, and an unwatched window is
			// not a pass — the same rule the metrics-outage branch below applies. A case
			// that reaches its floor in the last seconds of --timeout fails as
			// unverified, which is the honest outcome for a case that asked for a ceiling.
			errs = append(errs, fmt.Sprintf("ceiling not verified: the run budget (%s) ran out before the ≤ %d window could be observed", r.opts.Timeout, es.ExpectMax))
			passed := len(errs) == 0

			return r.saveAuxResult(tc, subject, configName, "endpoint source", startTime, finalCount, passed, errs, senderContainer, subjectContainer)
		}

		if err := sleepCtx(r.ctx, remaining); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}

		// The ceiling needs a FRESH count, and it must fail when it cannot get one:
		// ccfWaitStable can end on a read that failed, with the last value it saw or
		// 0, and treating that as "within the ceiling" would pass a case whose
		// delivery nobody measured.
		//
		// Both this settle and the authoritative sample below stay inside runDeadline:
		// the whole point of capping the quiet period is lost if the two steps after it
		// can push the run past --timeout on their own.
		if stable, serr := r.ccfWaitStable(metricsPort, earliest(time.Now().Add(10*time.Second), runDeadline)); serr == nil && stable > finalCount {
			finalCount = stable
		}

		rm, err := r.queryReceiverMetrics(metricsPort, budgetedTimeout(runDeadline, 5*time.Second))
		switch {
		case err != nil:
			errs = append(errs, fmt.Sprintf("ceiling not verified: the receiver metrics endpoint stopped answering (%v) — a ≤ %d assertion cannot be made on an unmeasured window", err, es.ExpectMax))
		case rm.LinesReceived > int64(es.ExpectMax):
			finalCount = rm.LinesReceived
			errs = append(errs, fmt.Sprintf("over-delivery: %d records from the source (expected ≤ %d) — more arrived than the case asserts", finalCount, es.ExpectMax))
		default:
			if rm.LinesReceived > finalCount {
				finalCount = rm.LinesReceived
			}
			fmt.Printf("  source stayed within the ceiling: %d ≤ %d ✓\n", finalCount, es.ExpectMax)
		}
	}

	passed := len(errs) == 0
	return r.saveAuxResult(tc, subject, configName, "endpoint source", startTime, finalCount, passed, errs, senderContainer, subjectContainer)
}

// setupAuxRun builds the orchestrator + temp/case dirs shared by the small
// aux-container correctness drivers (clickhouse/mqtt/redis style).
func (r *Runner) setupAuxRun(tc *config.TestCase, subject config.Subject, configName string) (*orchestrator.ComposeRunner, string, string, error) {
	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return nil, "", "", err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
		return nil, "", "", fmt.Errorf("resolving config path: %w", err)
	}
	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return nil, "", "", err
	}
	if err := os.Chmod(tmpDir, 0o1777); err != nil {
		return nil, "", "", fmt.Errorf("chmod tmpdir: %w", err)
	}
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return nil, "", tmpDir, fmt.Errorf("resolving case directory: %w", err)
	}
	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}
	runCfg := orchestrator.RunConfig{
		TestCase: tc, Subject: subject, ConfigName: configName, ConfigSrcPath: srcCfg, CaseDir: caseDir, TmpDir: tmpDir,
		GeneratorImage: r.opts.GeneratorImage, ReceiverImage: r.opts.ReceiverImage, CollectorImage: r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort, ExtraSubjectEnv: extraEnv, CPULimit: r.runCPULimit, MemLimit: r.runMemLimit,
	}
	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return nil, caseDir, tmpDir, fmt.Errorf("compose setup: %w", err)
	}
	return orch, caseDir, tmpDir, nil
}

// saveAuxResult records the verdict for the small aux-container drivers.
func (r *Runner) saveAuxResult(tc *config.TestCase, subject config.Subject, configName, label string,
	startTime time.Time, finalCount int64, passed bool, errs []string, auxContainer, subjectContainer string,
) (results.RunResult, error) {
	elapsed := time.Since(startTime).Seconds()
	if passed {
		fmt.Printf("  %s: PASSED ✓\n", label)
	} else {
		fmt.Printf("  %s: FAILED ✗\n", label)
		for _, c := range []string{auxContainer, subjectContainer} {
			out, _ := exec.Command("docker", "logs", "--tail", "30", c).CombinedOutput()
			fmt.Printf("  --- %s (tail) ---\n%s\n", c, string(out))
		}
	}
	result := results.RunResult{
		TestName: tc.Name, Config: configName, Subject: subject.Name, Version: subject.Version,
		Hardware: hardwareID(), Timestamp: startTime, DurationSec: elapsed, LinesOut: finalCount, Passed: &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errs, "; ")
	}
	dir, err := r.saveResult(result, "")
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)
	return result, nil
}

// ── HTTP source Vault cert-rotation correctness ───────────────────────────────

// httpSenderCertFP reads the SHA-256 of the server leaf cert the bench-httpsender
// last saw on a TLS response (its /certfp endpoint).
func httpSenderCertFP(senderContainer string, ctrlPort int) string {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", senderContainer,
		"wget", "-q", "-O", "-", fmt.Sprintf("http://127.0.0.1:%d/certfp", ctrlPort)).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// fpShort returns a short, log-friendly prefix of a cert fingerprint without
// panicking on a short/truncated /certfp response (fp[:12] would).
func fpShort(fp string) string {
	if len(fp) > 12 {
		return fp[:12]
	}
	return fp
}

// runHTTPVaultCertRotation verifies the http source hot-reloads its TLS cert from
// Vault: the source serves HTTPS from a Vault-sourced cert ($secret refs), the
// bench-httpsender posts continuously and records the served cert fingerprint, and
// mid-run the driver rotates the cert in Vault. The director must re-fetch + serve
// the new cert (the sender's observed fingerprint changes) while delivery continues.
func (r *Runner) runHTTPVaultCertRotation(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)
	vr := tc.HTTPVaultRotation

	for _, capName := range tc.Requires {
		if !subject.HasCapability(capName) {
			return results.RunResult{}, fmt.Errorf("subject %q does not declare capability %q required by case %q",
				subject.Name, capName, tc.Name)
		}
	}

	fmt.Printf("→ test=%s  subject=%s  version=%s  (http vault cert rotation)\n", tc.Name, subject.Name, subject.Version)

	srcCfg, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	srcCfg, err = filepath.Abs(srcCfg)
	if err != nil {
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

	// Generate the initial (trusted) cert set and seed it into the case's Vault
	// secret BEFORE building the compose project (vault-init seeds from it).
	hosts := []string{"subject", "localhost"}
	certsDir := filepath.Join(tmpDir, "certs")
	if _, err := orchestrator.GenerateTLSCerts(certsDir, hosts); err != nil {
		return results.RunResult{}, fmt.Errorf("generating initial TLS certs: %w", err)
	}
	certPEM, keyPEM, err := readServerCertAndKey(certsDir)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("reading initial certs: %w", err)
	}
	if tc.Vault == nil {
		return results.RunResult{}, fmt.Errorf("case %q requires a vault: block", tc.Name)
	}
	if tc.Vault.Secrets == nil {
		tc.Vault.Secrets = make(map[string]map[string]string)
	}
	secretPath := vr.SecretPathOrDefault()
	tc.Vault.Secrets[secretPath] = map[string]string{"cert": certPEM, "key": keyPEM}

	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}
	runCfg := orchestrator.RunConfig{
		TestCase: tc, Subject: subject, ConfigName: configName, ConfigSrcPath: srcCfg, CaseDir: caseDir, TmpDir: tmpDir,
		GeneratorImage: r.opts.GeneratorImage, ReceiverImage: r.opts.ReceiverImage, CollectorImage: r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort, ExtraSubjectEnv: extraEnv, CPULimit: r.runCPULimit, MemLimit: r.runMemLimit,
	}
	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	senderContainer := vr.SenderContainerOrDefault()
	ctrlPort := vr.CtrlPortOrDefault()
	subjectContainer := "bench-subject-" + subject.Name
	for _, c := range []string{"bench-receiver", "bench-collector", "bench-generator", subjectContainer, senderContainer, "bench-vault", "bench-vault-init"} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	startTime := time.Now()
	runDeadline := startTime.Add(r.opts.Timeout)
	settle := time.Duration(vr.SettleOrDefault()) * time.Second
	warmup := tc.WarmupOrDefault(30 * time.Second)
	mount := tc.Vault.Mount
	if mount == "" {
		mount = "secret"
	}
	token := tc.Vault.Token
	if token == "" {
		token = "pipebench-dev-root"
	}

	fmt.Println("  starting director + vault + http sender + receiver…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting http-vault topology: %w", err)
	}
	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("receiver metrics port: %w", err)
	}
	defer stopPortFwd()

	var errs []string
	var finalCount int64

	// Phase 0: wait for the https source to serve traffic (delivery climbing) and
	// capture the initial served cert fingerprint.
	initDeadline := time.Now().Add(warmup + settle + 30*time.Second)
	if initDeadline.After(runDeadline) {
		initDeadline = runDeadline
	}
	var fp1 string
	for time.Now().Before(initDeadline) {
		if rm, e := r.queryReceiverMetrics(metricsPort, 5*time.Second); e == nil && rm.LinesReceived >= 10 {
			if fp := httpSenderCertFP(senderContainer, ctrlPort); fp != "" {
				fp1 = fp
				break
			}
		}
		if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if fp1 == "" {
		errs = append(errs, "never observed initial HTTPS delivery + server cert (vault-sourced cert may have failed to load)")
		return r.saveAuxResult(tc, subject, configName, "http vault cert rotation", startTime, 0, false, errs, senderContainer, subjectContainer)
	}
	fmt.Printf("  initial HTTPS delivery up; served cert fp=%s… ✓\n", fpShort(fp1))

	// Phase 1: rotate the cert in Vault (new leaf).
	if err := orchestrator.RotateServerCert(certsDir, hosts); err != nil {
		errs = append(errs, "rotate server cert: "+err.Error())
		return r.saveAuxResult(tc, subject, configName, "http vault cert rotation", startTime, 0, false, errs, senderContainer, subjectContainer)
	}
	certPEM, keyPEM, err = readServerCertAndKey(certsDir)
	if err != nil {
		errs = append(errs, "read rotated cert: "+err.Error())
		return r.saveAuxResult(tc, subject, configName, "http vault cert rotation", startTime, 0, false, errs, senderContainer, subjectContainer)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	reErr := orchestrator.ReseedVaultSecret(ctx, "bench-vault", mount, token, secretPath, map[string]string{"cert": certPEM, "key": keyPEM})
	cancel()
	if reErr != nil {
		errs = append(errs, "reseed vault with rotated cert: "+reErr.Error())
		return r.saveAuxResult(tc, subject, configName, "http vault cert rotation", startTime, 0, false, errs, senderContainer, subjectContainer)
	}
	fmt.Println("  rotated cert seeded in Vault — waiting for the director to hot-reload it…")

	// Phase 2: the served cert fingerprint must change (director re-fetched from Vault).
	rotDeadline := time.Now().Add(settle + 60*time.Second)
	if rotDeadline.After(runDeadline) {
		rotDeadline = runDeadline
	}
	var fp2 string
	rotated := false
	for time.Now().Before(rotDeadline) {
		fp2 = httpSenderCertFP(senderContainer, ctrlPort)
		if fp2 != "" && fp2 != fp1 {
			rotated = true
			break
		}
		if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if rotated {
		fmt.Printf("  director hot-reloaded the rotated cert (fp %s… → %s…) ✓\n", fpShort(fp1), fpShort(fp2))
	} else {
		errs = append(errs, "server cert fingerprint did not change after Vault rotation — the director did not hot-reload the cert")
	}

	// Phase 3: delivery survives the rotation. The bench-httpsender posts
	// continuously (HTTPSENDER_INTERVAL_MS), so after the brief listener bounce
	// the receiver count must keep climbing to expect_min — wait for it rather
	// than sampling once (the rotation completes well before all posts are sent).
	deliveryDeadline := time.Now().Add(settle + 90*time.Second)
	if deliveryDeadline.After(runDeadline) {
		deliveryDeadline = runDeadline
	}
	var reached bool
	finalCount, reached = r.ccfWaitLines(metricsPort, int64(vr.ExpectMin), deliveryDeadline)
	if !reached {
		errs = append(errs, fmt.Sprintf("delivery did not survive rotation: %d < expect_min %d", finalCount, vr.ExpectMin))
	} else {
		fmt.Printf("  delivery survived rotation: %d records (≥ %d) ✓\n", finalCount, vr.ExpectMin)
	}

	passed := len(errs) == 0
	return r.saveAuxResult(tc, subject, configName, "http vault cert rotation", startTime, finalCount, passed, errs, senderContainer, subjectContainer)
}

// runKafkaOffsetCommitRestart verifies that delivery-bound source
// acknowledgments actually persist: every produced record is delivered to a
// LIVE receiver, the subject is then restarted GRACEFULLY, and the restarted
// consumer must resume from the committed offsets instead of re-consuming
// the topic.
//
// This is the inverse of runKafkaInflightCrash: that case kills mid-delivery
// and tolerates unlimited duplicates (at-least-once permits them), which
// makes it structurally blind to "offsets are never committed at all" — a
// bug that produces zero loss and 100% over-delivery. This case closes that
// gap with a hard over-delivery ceiling (correctness.max_overdelivery_pct,
// zero = strict).
//
// Verdict: no loss (loss <= expected_loss_pct) AND over-delivery <=
// max_overdelivery_pct.
func (r *Runner) runKafkaOffsetCommitRestart(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	if err := os.Chmod(tmpDir, 0o777); err != nil {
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

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	orch, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}

	for _, c := range []string{"bench-generator", "bench-receiver", "bench-collector", "bench-subject-" + subject.Name} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	defer func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}()

	n := tc.Generator.TotalLines
	if n <= 0 {
		return results.RunResult{}, fmt.Errorf("kafka_offset_commit_restart requires generator.total_lines > 0")
	}

	// Everything up, receiver INCLUDED — the whole stream must deliver
	// cleanly before the restart.
	fmt.Println("  starting all services (receiver UP throughout)…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting services: %w", err)
	}

	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	// Let the generator finish producing, then collect its final count.
	duration := tc.DurationOrDefault(60 * time.Second)
	warmup := tc.WarmupOrDefault(30 * time.Second)
	genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)
	if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
		if errors.Is(err, context.Canceled) {
			// A user interrupt is not a tolerable generator hiccup — abort.
			return results.RunResult{}, err
		}
		fmt.Printf("  (generator wait: %v)\n", err)
	}
	genStats := r.parseGeneratorStats(orch.GeneratorStdout())
	fmt.Printf("  generator sent %s lines\n", formatCount(genStats.LinesSent))
	sent := genStats.LinesSent
	if sent <= 0 {
		sent = int64(n)
	}

	// Wait for FULL delivery — the restart must land after every record
	// reached the target, so any post-restart arrival is re-consumption.
	fmt.Printf("  waiting for full delivery (receiver >= %s)…\n", formatCount(sent))
	delivered := false
	deliverDeadline := time.Now().Add(r.opts.Timeout)
	for time.Now().Before(deliverDeadline) {
		rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr == nil {
			fmt.Printf("    received: %s\n", formatCount(rm.LinesReceived))
			if rm.LinesReceived >= sent {
				delivered = true
				break
			}
		}
		if err := sleepCtx(r.ctx, 2*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
	}
	if !delivered {
		return results.RunResult{}, fmt.Errorf("receiver never reached full delivery (%s) before timeout", formatCount(sent))
	}

	// Settle so the delivery-bound offset commits land at the broker; the
	// graceful stop below additionally drains pending commits on shutdown.
	fmt.Println("  full delivery reached — settling 5s, then graceful restart…")
	if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}

	if err := orch.StopServices(30*time.Second, "subject"); err != nil {
		return results.RunResult{}, fmt.Errorf("stopping subject: %w", err)
	}
	if err := sleepCtx(r.ctx, 3*time.Second); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}
	fmt.Println("  restarting subject (must resume from committed offsets)…")
	if err := orch.UpServices("subject"); err != nil {
		return results.RunResult{}, fmt.Errorf("restarting subject: %w", err)
	}

	// Observation window: watch for re-consumption. The receiver count is
	// already at `sent`; anything beyond it is over-delivery. Stable rounds
	// mirror the in-flight case's drain.
	fmt.Println("  observing for re-consumption…")
	var lastCount int64
	stableRounds := 0
	observeDeadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(observeDeadline) {
		if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		rm, qerr := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if qerr != nil {
			continue
		}
		fmt.Printf("    received: %s / %s sent\n", formatCount(rm.LinesReceived), formatCount(sent))
		if rm.LinesReceived == lastCount && rm.LinesReceived > 0 {
			stableRounds++
			if stableRounds >= 4 {
				fmt.Println("    receiver stable")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = rm.LinesReceived
	}

	recvMetrics, err := r.queryReceiverMetrics(metricsPort, 30*time.Second)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("querying receiver metrics: %w", err)
	}

	elapsed := time.Since(startTime).Seconds()
	lossPct := 0.0
	if sent > 0 {
		lossPct = 100.0 * (1.0 - float64(recvMetrics.LinesReceived)/float64(sent))
		if lossPct < 0 {
			lossPct = 0
		}
	}
	overPct := 0.0
	var extra int64
	if recvMetrics.LinesReceived > sent && sent > 0 {
		extra = recvMetrics.LinesReceived - sent
		overPct = 100.0 * float64(extra) / float64(sent)
	}

	var errors []string
	if lossPct > tc.Correctness.ExpectedLossPct {
		errors = append(errors, fmt.Sprintf("expected loss <= %.2f%%, got %.2f%% (%s of %s lines lost)",
			tc.Correctness.ExpectedLossPct, lossPct,
			formatCount(sent-recvMetrics.LinesReceived), formatCount(sent)))
	}
	if overPct > tc.Correctness.MaxOverDeliveryPct {
		errors = append(errors, fmt.Sprintf(
			"expected over-delivery <= %.2f%%, got %.2f%% (%s duplicate lines) — restart re-consumed records whose offsets should have been committed",
			tc.Correctness.MaxOverDeliveryPct, overPct, formatCount(extra),
		))
	}
	passed := len(errors) == 0

	fmt.Printf("  lines sent: %s  lines received: %s  loss: %.2f%%  over-delivery: %.2f%%",
		formatCount(sent), formatCount(recvMetrics.LinesReceived), lossPct, overPct)
	if recvMetrics.Duplicates > 0 {
		fmt.Printf("  (receiver dedup counted %s duplicates)", formatCount(recvMetrics.Duplicates))
	}
	fmt.Println()
	if passed {
		fmt.Println("  kafka offset-commit restart correctness: PASSED ✓")
	} else {
		fmt.Println("  kafka offset-commit restart correctness: FAILED ✗")
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         sent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LossPercent:     lossPct,
		Passed:          &passed,
	}
	if !passed {
		result.FailReason = strings.Join(errors, "; ")
	}

	dir, err := r.saveResult(result, "")
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}
	fmt.Printf("  done. results → %s\n", dir)

	return result, nil
}

// runPersistenceFileRestartCorrectness verifies that a file-tail subject
// recovers correctly when it's offline across a file rotation.
//
//  1. Start subject + receiver + collector + generator together. Subject
//     tails the input file and forwards to the receiver in real time.
//  2. Generator does a `create`-mode rotation at FileRotation.At — rename
//     /data/input.log → /data/input.log.1 and create a fresh /data/input.log.
//  3. Shortly after the rotation fires, SIGTERM the subject (its file-tail
//     position and any pending forwards must persist to disk so a re-read
//     can resume in the right place).
//  4. Generator continues writing post-rotation events to the new
//     /data/input.log while the subject is offline.
//  5. Generator finishes.
//  6. Restart subject. To pass, it must:
//     - read the un-read tail of input.log.1 (events written between its
//     last forwarded byte and the rotation point)
//     - read the new input.log from offset 0 (post-rotation events)
//     - NOT re-forward anything already sent before SIGTERM
//
// This catches subjects whose file source watches a single path with no
// persistent state — they can't see input.log.1 after restart, so all
// un-read pre-rotation events are lost.
func (r *Runner) runPersistenceFileRestartCorrectness(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	configName := r.opts.ConfigName
	subject = r.applySubjectOverrides(subject)

	fmt.Printf("→ test=%s  subject=%s  version=%s  config=%s\n",
		tc.Name, subject.Name, subject.Version, configName)

	configSrc, err := tc.ConfigFilePath(r.opts.CasesDir, configName, subject)
	if err != nil {
		return results.RunResult{}, err
	}
	configSrc, err = filepath.Abs(configSrc)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving config path: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "bench-"+tc.Name+"-")
	if err != nil {
		return results.RunResult{}, err
	}
	if err := os.Chmod(tmpDir, 0o777); err != nil {
		return results.RunResult{}, fmt.Errorf("chmod tmpdir: %w", err)
	}
	defer func() {
		if !r.opts.NoCleanup {
			os.RemoveAll(tmpDir)
		}
	}()

	extraEnv := map[string]string{}
	if cfg, ok := tc.Configurations[configName]; ok {
		maps.Copy(extraEnv, cfg.Env)
	}

	// CaseDir must be absolute: the orchestrator turns it into a host bind
	// mount for sample_file replay, and Docker resolves relative bind paths
	// against the compose file's directory (the temp dir), not our cwd.
	caseDir, err := filepath.Abs(filepath.Join(r.opts.CasesDir, tc.Name))
	if err != nil {
		return results.RunResult{}, fmt.Errorf("resolving case directory: %w", err)
	}

	runCfg := orchestrator.RunConfig{
		TestCase:         tc,
		Subject:          subject,
		ConfigName:       configName,
		ConfigSrcPath:    configSrc,
		CaseDir:          caseDir,
		TmpDir:           tmpDir,
		GeneratorImage:   r.opts.GeneratorImage,
		ReceiverImage:    r.opts.ReceiverImage,
		CollectorImage:   r.opts.CollectorImage,
		ReceiverHostPort: r.opts.ReceiverHostPort,
		ExtraSubjectEnv:  extraEnv,
		CPULimit:         r.runCPULimit,
		MemLimit:         r.runMemLimit,
	}

	cr, err := orchestrator.NewComposeRunner(r.ctx, runCfg)
	if err != nil {
		return results.RunResult{}, fmt.Errorf("compose setup: %w", err)
	}
	orch := cr

	for _, c := range []string{"bench-generator", "bench-receiver", "bench-collector", "bench-subject-" + subject.Name} {
		_ = exec.Command("docker", "rm", "-f", c).Run()
	}
	_ = orch.Down()

	startTime := time.Now()
	cleanup := func() {
		if !r.opts.NoCleanup {
			fmt.Println("  tearing down…")
			_ = orch.Down()
		}
	}
	defer cleanup()

	// PHASE 1: start every service together — subject tails file, receiver
	// records, generator writes.
	fmt.Println("  phase 1: starting all services (subject tails + forwards in real time)…")
	if err := orch.Up(); err != nil {
		return results.RunResult{}, fmt.Errorf("starting services: %w", err)
	}

	// PHASE 2: wait until just after the rotation event has fired.
	rotateAt := 30 * time.Second
	if s := tc.Generator.FileRotation.At; s != "" {
		if d, err := time.ParseDuration(s); err == nil {
			rotateAt = d
		}
	}
	warmup := tc.WarmupOrDefault(10 * time.Second)
	stopAfter := warmup + rotateAt + 5*time.Second
	fmt.Printf("  phase 2: waiting %s (rotation fires at warmup+%s)…\n", stopAfter, rotateAt)
	if err := sleepCtx(r.ctx, stopAfter); err != nil {
		return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
	}

	// PHASE 3: SIGTERM subject. Its file-tail state must be flushed to disk
	// (persist file, position file, sincedb, …) so the restart can resume.
	fmt.Println("  phase 3: stopping subject (SIGTERM, must persist file-tail position)…")
	if err := orch.StopServices(30*time.Second, "subject"); err != nil {
		return results.RunResult{}, fmt.Errorf("stopping subject: %w", err)
	}

	// PHASE 4: generator continues writing the rest of the test budget to
	// the new file while the subject is offline.
	duration := tc.DurationOrDefault(60 * time.Second)
	genTimeout := min(duration+warmup+2*time.Minute, r.opts.Timeout)
	fmt.Printf("  phase 4: waiting for generator to finish writing (up to %s)…\n", genTimeout)
	if err := orch.WaitForGeneratorExit(genTimeout); err != nil {
		return results.RunResult{}, fmt.Errorf("waiting for generator: %w", err)
	}
	genStats := r.parseGeneratorStats(orch.GeneratorStdout())
	fmt.Printf("  generator sent %s lines\n", formatCount(genStats.LinesSent))

	// PHASE 5: restart subject — must catch up on un-read tail of input.log.1
	// AND the new input.log from offset 0.
	fmt.Println("  phase 5: restarting subject (must read .1 archive + new file)…")
	if err := orch.UpServices("subject"); err != nil {
		return results.RunResult{}, fmt.Errorf("restarting subject: %w", err)
	}

	// PHASE 6: drain wait.
	drainTimeout := 3 * time.Minute
	fmt.Printf("  phase 6: waiting for logs to drain (up to %s)…\n", drainTimeout)
	metricsPort, stopPortFwd, err := orch.ReceiverMetricsPort()
	if err != nil {
		return results.RunResult{}, fmt.Errorf("setting up receiver access: %w", err)
	}
	defer stopPortFwd()

	var lastCount int64
	stableRounds := 0
	drainDeadline := time.Now().Add(drainTimeout)
	var recvMetrics ReceiverMetrics
	for time.Now().Before(drainDeadline) {
		if err := sleepCtx(r.ctx, 5*time.Second); err != nil {
			return results.RunResult{}, fmt.Errorf("interrupted: %w", err)
		}
		rm, err := r.queryReceiverMetrics(metricsPort, 10*time.Second)
		if err != nil {
			continue
		}
		recvMetrics = rm
		fmt.Printf("    received: %s / %s lines\n", formatCount(rm.LinesReceived), formatCount(genStats.LinesSent))
		if rm.LinesReceived == lastCount && rm.LinesReceived > 0 {
			stableRounds++
			if stableRounds >= 12 {
				fmt.Println("    receiver stable — all logs drained")
				break
			}
		} else {
			stableRounds = 0
		}
		lastCount = rm.LinesReceived
	}

	metrics, metricsCSVSrc := r.harvestResourceMetrics(orch, tmpDir)
	sysCPUs, sysMemMB := getSystemInfo()

	// Evaluate.
	elapsed := time.Since(startTime).Seconds()
	lossPct := 0.0
	if genStats.LinesSent > 0 {
		lossPct = 100.0 * (1.0 - float64(recvMetrics.LinesReceived)/float64(genStats.LinesSent))
		if lossPct < 0 {
			lossPct = 0
		}
	}
	passed := true
	var perrs []string
	if recvMetrics.LinesReceived < genStats.LinesSent {
		loss := genStats.LinesSent - recvMetrics.LinesReceived
		perrs = append(perrs, fmt.Sprintf("loss: %s lines (%.2f%%)", formatCount(loss), lossPct))
		passed = false
	}
	if recvMetrics.LinesReceived > genStats.LinesSent {
		extra := recvMetrics.LinesReceived - genStats.LinesSent
		perrs = append(perrs, fmt.Sprintf("over-delivery: received %s, sent %s (%s extra/duplicate)",
			formatCount(recvMetrics.LinesReceived), formatCount(genStats.LinesSent), formatCount(extra)))
		passed = false
	}
	if tc.Correctness.ValidateDedup && recvMetrics.Duplicates > 0 {
		perrs = append(perrs, fmt.Sprintf("expected 0 duplicates, got %s", formatCount(recvMetrics.Duplicates)))
		passed = false
	}

	result := results.RunResult{
		TestName:        tc.Name,
		Config:          configName,
		Subject:         subject.Name,
		Version:         subject.Version,
		Hardware:        hardwareID(),
		Timestamp:       startTime,
		DurationSec:     elapsed,
		FirstSentNs:     genStats.FirstSentNs,
		LastSentNs:      genStats.LastSentNs,
		FirstReceivedNs: recvMetrics.FirstReceivedNs,
		LastReceivedNs:  recvMetrics.LastReceivedNs,
		LinesIn:         genStats.LinesSent,
		LinesOut:        recvMetrics.LinesReceived,
		CutLines:        recvMetrics.CutLines,
		BytesIn:         genStats.BytesSent,
		BytesOut:        recvMetrics.BytesReceived,
		LinesPerSec:     receiveWindowRate(recvMetrics),
		LossPercent:     lossPct,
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
	}
	if !passed {
		result.FailReason = strings.Join(perrs, "; ")
	}

	dir, err := r.saveResult(result, metricsCSVSrc)
	if err != nil {
		return result, fmt.Errorf("saving results: %w", err)
	}

	fmt.Printf("  done. results → %s\n", dir)
	fmt.Printf("  lines sent: %s  lines received: %s  loss: %.2f%%\n",
		formatCount(genStats.LinesSent), formatCount(recvMetrics.LinesReceived), lossPct)
	fmt.Printf("  cpu: avg %.1f%% max %.1f%%  mem: avg %.0f MB max %.0f MB\n",
		metrics.CPUAvg, metrics.CPUMax, metrics.MemAvgMB, metrics.MemMaxMB)
	if metrics.IOThroughputAvg > 0 {
		fmt.Printf("  io throughput: avg %.1f MB/s\n", metrics.IOThroughputAvg/(1024*1024))
	}
	if tc.Correctness.ValidateDedup {
		fmt.Printf("  unique lines: %s  duplicates: %s\n",
			formatCount(recvMetrics.UniqueLines), formatCount(recvMetrics.Duplicates))
	}
	fmt.Printf("  total time: %.1fs\n", elapsed)

	if passed {
		fmt.Println("  file-rotation restart correctness: PASSED ✓")
	} else {
		fmt.Println("  file-rotation restart correctness: FAILED ✗")
		for _, e := range perrs {
			fmt.Printf("    - %s\n", e)
		}
	}

	if recvMetrics.LinesReceived == 0 {
		fmt.Fprintln(os.Stderr, "\n  WARNING: 0 lines received. Container logs:")
		fmt.Fprintf(os.Stderr, "\n  --- generator ---\n%s", orch.Logs("generator", 30))
		fmt.Fprintf(os.Stderr, "\n  --- subject ---\n%s", orch.Logs("subject", 30))
		fmt.Fprintf(os.Stderr, "\n  --- receiver ---\n%s", orch.Logs("receiver", 30))
	}

	return result, nil
}

// saveResult persists a run result unless the run was interrupted — a verdict
// computed after cancellation reflects a half-finished run (waits bail out
// early on cancel) and must never land in the store.
//
// It is also where the subject's effective cgroup ceilings are stamped onto the
// record. RunResult is hand-built in fourteen places, and six of them never set
// these two fields, so those runs were filed as unrestricted while the container
// really ran under a ceiling — worse than unrecorded, because it looks recorded.
// Setting them at each constructor is how they drifted apart in the first place:
// every field common to all runs eventually gets retrofitted into fourteen
// literals and misses some. This function is the single choke point — it wraps
// the only store.Save call in the package — so stamping here cannot be forgotten
// by a new run path, and a future common field belongs here too.
//
// Safe to do centrally because no flow runs unconstrained: every
// orchestrator.RunConfig in this file carries CPULimit. When nothing is pinned
// the values are empty and `omitempty` keeps them out of the JSON, so an
// unconstrained run is still never recorded as constrained.
//
// The stamp lands on the local copy, so it reaches the STORE but not the
// RunResult returned up to cmd/harness. Nothing reads these fields off the
// returned value — the console summary ignores them, and the only consumer is
// results.Store.Save copying them into the persisted entry.
func (r *Runner) saveResult(result results.RunResult, metricsCSVSrc string) (string, error) {
	if err := r.ctx.Err(); err != nil {
		return "", fmt.Errorf("interrupted: %w", err)
	}

	result.SubjectCPULimit = r.runCPULimit
	result.SubjectMemLimit = r.runMemLimit
	if result.HardwareInfo == nil {
		result.HardwareInfo = readHardware(r.subjectDataHost)
	}

	return r.store.Save(result, metricsCSVSrc)
}

// sleepCtx sleeps for d or until ctx is cancelled; returns ctx.Err() on cancel.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// queryReceiverMetrics reads the receiver's /metrics on port, and tries again
// once a second until timeout has passed. One read may take receiverReadLimit,
// whatever the timeout: a receiver with many lines takes seconds to answer, and
// a read that answers counts as read. A receiver that takes the connection and
// never answers fails the read when that limit is up. An answer other than 200
// OK is a failed read, even with a JSON body, because its counts would read as
// 0. The error names the last failed read.
func (r *Runner) queryReceiverMetrics(port int, timeout time.Duration) (ReceiverMetrics, error) {
	url := fmt.Sprintf("http://localhost:%d/metrics", port)
	parent := r.ctx
	if parent == nil {
		parent = context.Background()
	}
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(parent, receiverReadLimit)
		m, err := getReceiverMetrics(ctx, url)
		cancel()
		if err == nil {
			return m, nil
		}
		if parent.Err() != nil {
			return ReceiverMetrics{}, fmt.Errorf("interrupted: %w", parent.Err())
		}
		if !time.Now().Before(deadline) {
			return ReceiverMetrics{}, fmt.Errorf("receiver metrics not available after %s: %w", timeout, err)
		}
		if sleepCtx(parent, min(time.Second, time.Until(deadline))) != nil {
			return ReceiverMetrics{}, fmt.Errorf("interrupted: %w", parent.Err())
		}
	}
}

// getReceiverMetrics makes one read of the receiver's /metrics at url.
func getReceiverMetrics(ctx context.Context, url string) (ReceiverMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return ReceiverMetrics{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ReceiverMetrics{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return ReceiverMetrics{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return ReceiverMetrics{}, fmt.Errorf("/metrics: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var m ReceiverMetrics
	if err := json.Unmarshal(body, &m); err != nil {
		return ReceiverMetrics{}, fmt.Errorf("/metrics: %w", err)
	}
	return m, nil
}

// runVerifier starts the one-shot DuckDB verifier (a profiled compose service,
// so the initial Up skipped it), waits for it to finish, and reads the verdict
// it wrote to the shared results volume. The verifier owns drain detection
// (poll-until-stable on the bucket), so the runner just waits for it to exit.
// The verdict uses the same JSON shape as the receiver's /metrics, so it maps
// through ReceiverMetrics into the RunResult unchanged. A failed verdict
// (passed=false) is a normal outcome read from the file, not an error here —
// only an infrastructure failure (verifier never finished, no verdict written)
// returns an error.
func (r *Runner) runVerifier(orch orchestrator.Orchestrator, tc *config.TestCase, tmpDir string, runDeadline time.Time) (ReceiverMetrics, error) {
	fmt.Println("  starting DuckDB verifier…")
	if err := orch.UpServices("verifier"); err != nil {
		return ReceiverMetrics{}, fmt.Errorf("starting verifier: %w", err)
	}

	// Give the verifier its own timeout plus a small buffer, capped by the run
	// deadline so a hung verifier can't overrun Options.Timeout.
	wait := tc.Verifier.TimeoutDuration() + 30*time.Second
	rem := time.Until(runDeadline)
	if rem <= 0 {
		return ReceiverMetrics{}, fmt.Errorf("run deadline (Options.Timeout) reached before the verifier could start")
	}
	if rem < wait {
		wait = rem
	}
	if err := orch.WaitForVerifierExit(wait); err != nil {
		return ReceiverMetrics{}, fmt.Errorf("%w\nverifier logs:\n%s", err, orch.Logs("verifier", 30))
	}

	verdictPath := filepath.Join(tmpDir, "verdict.json")
	data, err := os.ReadFile(verdictPath)
	if err != nil {
		return ReceiverMetrics{}, fmt.Errorf("reading verifier verdict %s: %w\nverifier logs:\n%s",
			verdictPath, err, orch.Logs("verifier", 30))
	}
	var m ReceiverMetrics
	if err := json.Unmarshal(data, &m); err != nil {
		return ReceiverMetrics{}, fmt.Errorf("parsing verifier verdict: %w", err)
	}
	passed := m.Passed != nil && *m.Passed
	fmt.Printf("  verifier: rows=%d unique=%d duplicates=%d passed=%v\n",
		m.LinesReceived, m.UniqueLines, m.Duplicates, passed)
	return m, nil
}

// parseGeneratorStats extracts the JSON result from the generator's stdout.
func (r *Runner) parseGeneratorStats(stdout string) GeneratorResult {
	// The generator prints JSON to stdout. Find the first '{' and last '}'.
	start := strings.Index(stdout, "{")
	end := strings.LastIndex(stdout, "}")
	if start < 0 || end < 0 || end <= start {
		return GeneratorResult{}
	}
	var g GeneratorResult
	if err := json.Unmarshal([]byte(stdout[start:end+1]), &g); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: could not parse generator output: %v\n", err)
		return GeneratorResult{}
	}
	return g
}

func benchmarkWindow(gen GeneratorResult, recv ReceiverMetrics, sendDuration float64) (startNs, endNs int64, durationSec float64) {
	startNs = gen.FirstSentNs
	endNs = gen.LastSentNs
	durationSec = sendDuration

	if startNs > 0 && endNs <= startNs && sendDuration > 0 {
		endNs = startNs + int64(sendDuration*1e9)
	}
	if startNs == 0 && endNs > 0 && sendDuration > 0 {
		startNs = endNs - int64(sendDuration*1e9)
	}

	if startNs == 0 && recv.FirstReceivedNs > 0 {
		startNs = recv.FirstReceivedNs
	}
	if recv.LastReceivedNs > endNs {
		endNs = recv.LastReceivedNs
	}

	if startNs > 0 && endNs > startNs {
		durationSec = float64(endNs-startNs) / 1e9
		return startNs, endNs, durationSec
	}

	if recv.FirstReceivedNs > 0 && recv.LastReceivedNs > recv.FirstReceivedNs {
		recvDuration := float64(recv.LastReceivedNs-recv.FirstReceivedNs) / 1e9
		if recvDuration > durationSec {
			durationSec = recvDuration
		}
	}
	return startNs, endNs, durationSec
}

// getSystemInfo returns the number of CPU cores and total memory in MB.
func getSystemInfo() (cpus int, memMB int64) {
	cpus = runtime.NumCPU()

	// Try to read total memory from /proc/meminfo (Linux)
	data, err := os.ReadFile("/proc/meminfo")
	if err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					kb, _ := strconv.ParseInt(fields[1], 10, 64)
					memMB = kb / 1024
					return
				}
			}
		}
	}

	// Fallback: not available (Windows, etc.)
	return cpus, 0
}

func defaultVal(val, def string) string {
	if val != "" {
		return val
	}
	return def
}

// runSyslogVaultCertRotation verifies the director's handling of a TLS syslog
// device whose server cert is sourced from (and rotated in) HashiCorp Vault.
//
// The run proceeds in two phases:
//
//  1. ROTATION (negative half): the syslog server cert is replaced with a leaf
//     signed by an UNTRUSTED CA and re-seeded in Vault. Once the director's
//     credential cache expires (cache_ttl in the credentials store, set to a
//     low value in vmetric.yml) and its collector monitor loop detects the cert
//     change (has_vault_credentials flag), it restarts the syslog collector with
//     the bad leaf. The generator's TLS client then cannot connect — its lines
//     are lost during this window, and the receiver count stalls.
//
//  2. RECOVERY (positive half): the trusted-CA cert is restored in Vault. The
//     director detects the change again, restarts the collector with the good
//     cert, and the generator reconnects. The run drains and the loss verdict
//     is applied; expected_loss_pct in case.yaml accounts for lines dropped
//     during the bad-cert window.
//
// Requires: a `vault:` block in case.yaml (triggers Vault topology), and
// generator.total_lines > 0 (mid-delivery poll needs a finite target).
func (r *Runner) runSyslogVaultCertRotation(tc *config.TestCase, subject config.Subject) (results.RunResult, error) {
	hosts := []string{"subject", "localhost"}
	var certsDir string

	return r.runMidDeliveryAction(tc, subject, midDeliveryFlow{
		verdictLabel:  "syslog TLS vault cert rotation correctness",
		actionLog:     "rotating syslog server cert to UNTRUSTED CA (generator TLS must fail), then restoring trusted cert",
		overDelivNote: "expected after the trusted cert is restored and the generator reconnects",
		totalLinesErr: "syslog_tls_vault_cert_rotation_correctness requires generator.total_lines > 0",
		extraCleanup:  []string{"bench-vault", "bench-vault-init"},
		prepare: func(tmpDir string, rc *orchestrator.RunConfig) error {
			// Generate the initial cert set. rc.TLSCertsHost makes the harness
			// mount ca.crt + server.crt/key into the subject at /opt/vmetric/certs
			// AND gives the generator ca.crt at /certs so it trusts the server.
			certsDir = filepath.Join(tmpDir, "certs")
			if _, err := orchestrator.GenerateTLSCerts(certsDir, hosts); err != nil {
				return fmt.Errorf("generating initial TLS certs: %w", err)
			}
			rc.TLSCertsHost = certsDir

			// Populate the Vault secret with the runtime-generated cert PEM.
			// PrepareVault (called by NewComposeRunner after prepare) will write
			// these bytes to the vault-secrets JSON file so Vault's initial seed
			// contains real cert material, not the case.yaml placeholders.
			certPEM, keyPEM, err := readServerCertAndKey(certsDir)
			if err != nil {
				return fmt.Errorf("reading initial certs for Vault seed: %w", err)
			}
			if rc.TestCase.Vault == nil {
				return fmt.Errorf("case %q requires a vault: block in case.yaml", tc.Name)
			}
			if rc.TestCase.Vault.Secrets == nil {
				rc.TestCase.Vault.Secrets = make(map[string]map[string]string)
			}
			rc.TestCase.Vault.Secrets["bench/syslog-tls"] = map[string]string{
				"cert": certPEM,
				"key":  keyPEM,
			}
			return nil
		},
		action: func(orch orchestrator.Orchestrator) error {
			// One context covers all docker exec / cp calls in the action.
			// A 3-minute budget is well above the sum of both phase deadlines.
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()

			mount := tc.Vault.MountOrDefault()
			token := tc.Vault.TokenOrDefault()
			// Receiver metrics port is already forwarded by runMidDeliveryAction.
			metricsPort := orch.ReceiverMetricsPorts()["default"]

			// ---- Phase 1: UNTRUSTED cert — generator TLS must fail ----
			// RotateServerCertWrongCA overwrites server.crt/server.key in certsDir
			// with a leaf signed under a brand-new throwaway CA; ca.crt (the
			// generator's trust anchor) is left untouched.
			if err := orchestrator.RotateServerCertWrongCA(certsDir, hosts); err != nil {
				return fmt.Errorf("phase 1: rotate to untrusted cert: %w", err)
			}
			certPEM, keyPEM, err := readServerCertAndKey(certsDir)
			if err != nil {
				return fmt.Errorf("phase 1: reading rotated cert: %w", err)
			}
			if err := orchestrator.ReseedVaultSecret(ctx, "bench-vault", mount, token,
				"bench/syslog-tls", map[string]string{"cert": certPEM, "key": keyPEM}); err != nil {
				return fmt.Errorf("phase 1: reseeding vault with untrusted cert: %w", err)
			}
			fmt.Println("  phase 1: untrusted cert seeded in Vault — polling receiver for TLS rejection (stall)…")

			// Poll until the receiver's line count stops advancing: that proves
			// the director served the untrusted leaf and the generator's TLS
			// client cannot complete the handshake. Deadline: cache_ttl (5 s in
			// vmetric.yml) + monitor tick + collector restart + retry window.
			phase1Deadline := time.Now().Add(45 * time.Second)
			lastCount := int64(-1)
			stallRounds := 0
			rejected := false
			for time.Now().Before(phase1Deadline) {
				if err := sleepCtx(r.ctx, 2*time.Second); err != nil {
					return fmt.Errorf("interrupted: %w", err)
				}
				rm, qerr := r.queryReceiverMetrics(metricsPort, 5*time.Second)
				if qerr != nil {
					continue
				}
				if rm.LinesReceived == lastCount && lastCount >= 0 {
					stallRounds++
					if stallRounds >= 4 {
						fmt.Printf("  phase 1: receiver stalled at %d lines — "+
							"untrusted cert active, generator TLS rejected ✓\n", rm.LinesReceived)
						rejected = true
						break
					}
				} else {
					stallRounds = 0
				}
				lastCount = rm.LinesReceived
			}
			if !rejected {
				return fmt.Errorf(
					"SECURITY: receiver count never stalled after wrong-CA rotation "+
						"(last count: %d) — director did not serve the untrusted cert, "+
						"or generator ignored cert validation; check debug.console.status: true logs",
					lastCount,
				)
			}

			// ---- Phase 2: TRUSTED cert restored — recovery ----
			if err := orchestrator.RotateServerCert(certsDir, hosts); err != nil {
				return fmt.Errorf("phase 2: rotate to trusted cert: %w", err)
			}
			certPEM, keyPEM, err = readServerCertAndKey(certsDir)
			if err != nil {
				return fmt.Errorf("phase 2: reading restored cert: %w", err)
			}
			if err := orchestrator.ReseedVaultSecret(ctx, "bench-vault", mount, token,
				"bench/syslog-tls", map[string]string{"cert": certPEM, "key": keyPEM}); err != nil {
				return fmt.Errorf("phase 2: reseeding vault with trusted cert: %w", err)
			}
			// Allow time for cache_ttl expiry + monitor tick + collector restart.
			// Recovery is confirmed by the final loss verdict: if the director
			// does not recover, lines_out < expected and loss_percent > ceiling.
			fmt.Println("  phase 2: trusted cert restored in Vault — waiting 25s for director to detect and recover…")
			if err := sleepCtx(r.ctx, 25*time.Second); err != nil {
				return fmt.Errorf("interrupted: %w", err)
			}
			fmt.Println("  phase 2: director should have restarted with the restored cert — delivery resuming")
			return nil
		},
	})
}

// readServerCertAndKey reads server.crt and server.key from dir as PEM strings.
// Both files are written by GenerateTLSCerts and overwritten by RotateServerCert*.
func readServerCertAndKey(dir string) (certPEM, keyPEM string, err error) {
	certBytes, err := os.ReadFile(filepath.Join(dir, "server.crt"))
	if err != nil {
		return "", "", fmt.Errorf("reading server.crt: %w", err)
	}
	keyBytes, err := os.ReadFile(filepath.Join(dir, "server.key"))
	if err != nil {
		return "", "", fmt.Errorf("reading server.key: %w", err)
	}
	return string(certBytes), string(keyBytes), nil
}

func formatCount(n int64) string {
	s := strconv.FormatInt(n, 10)
	if n < 1000 {
		return s
	}
	var result []byte
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			result = append(result, ',')
		}
		result = append(result, byte(c))
	}
	return string(result)
}
