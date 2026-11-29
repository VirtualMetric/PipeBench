package orchestrator

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"text/template"
	"time"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// ResolveGeneratorConnections picks the generator's parallel-connection
// count. An explicit non-zero value in case.yaml always wins. When unset
// (0), scale with the host's CPU count at 3× cores — enough parallelism
// to drive the subject's worker pools past their per-worker steady state
// without leaving large fractions of a multi-core box idle. On a 4-core
// dev box this produces 12 connections; on a 32-core box, 96; on a
// 192-core c6a.metal, 576.
//
// The intent is "what the host can drive", not "one connection per CPU" —
// the bench's subjects (vmetric/vector/etc.) typically run their own
// per-listener worker pools sized to NumCPU, so feeding them ~3× more
// connections than cores keeps those pools saturated rather than starved.
func ResolveGeneratorConnections(explicit int) int {
	if explicit > 0 {
		return explicit
	}
	if n := runtime.NumCPU() * 3; n > 0 {
		return n
	}
	return 3
}

// configTemplateContext is the data exposed to a subject config rendered as a
// Go text/template. It carries only generic facts about the run — never a
// subject's tuning vocabulary — so a config adapts itself to the host
// (e.g. an OpenTelemetry source sets workers() to the CPU count).
type configTemplateContext struct {
	// CPUs is the host CPU count.
	CPUs int
	// NodeID is the 1-based index of the director node when rendering a cluster
	// case's config once per node ({{@.NodeID@}} → director.id / node.name so each
	// node self-identifies against the cluster's nodes list). 0 for non-cluster.
	NodeID int
	// ClusterNodeIDs lists the nodes the rendered config names as cluster
	// members, 1..N, so a config can build its node list with
	// {{@ range .ClusterNodeIDs @}}. A scenario's scale_to step renders the
	// configs again with a longer or shorter list. Empty for non-cluster.
	ClusterNodeIDs []int
	// T0 is the wall-clock instant the harness rendered this config, captured
	// just before compose up — the closest proxy for "run start" a case can
	// anchor an absolute timestamp to (see T0Plus). Containers take seconds to
	// start after T0; a case must budget that latency into its offsets.
	T0 time.Time
	// Stage is 1 when the config is first rendered. A shared-state driver
	// renders the replicas' configs again with Stage 2 once they all run
	// (ComposeRunner.RenderReplicaConfigs), so a case can, for one, enable a
	// device only after the leader has placed the first ones.
	Stage int
	// MoveTarget is the member name of the replica a shared-state
	// move_across_cut_link action moves a device to, in the stage it renders
	// (RenderReplicaConfigsMoving), so the config can allow the device only
	// there through its placement_nodes. Empty in every other render.
	MoveTarget string
	// MoveDevice is the id of the device that the same action moves, in the
	// stage it renders, so a case that lets the action choose among several
	// devices (move_devices) can allow only that one on MoveTarget. 0 in every
	// other render.
	MoveDevice int64
}

// T0Plus returns T0 + sec seconds as RFC3339 UTC, for absolute device
// properties such as `end_date: "{{@.T0Plus 90@}}"`.
func (c configTemplateContext) T0Plus(sec int) string {
	return c.T0.Add(time.Duration(sec) * time.Second).UTC().Format(time.RFC3339)
}

// Harness template delimiters. Subject configs carry their OWN native
// templating with the conventional "{{ }}"/"{{{ }}}" braces — e.g. vmetric
// smart-routing tokens like {{{_vmetric.table}}} and file-target names like
// {{.Timestamp}}. The harness therefore CANNOT use Go's default "{{ }}"
// delimiters: the parser chokes on "{{{" ("unexpected \"{\" in command") and
// would mangle a subject's own "{{ }}" tokens. Use a distinct, collision-free
// pair instead so only harness-owned placeholders (e.g. {{@.CPUs@}}) are
// rendered and every native "{{ }}"/"{{{ }}}" token passes through verbatim.
const (
	harnessTmplLeft  = "{{@"
	harnessTmplRight = "@}}"
)

// renderSubjectConfig renders the subject config at srcPath as a Go
// text/template when it contains harness template actions (harnessTmplLeft),
// writing the result into tmpDir and returning the rendered file's path.
// Configs with no harness actions, directory-form configs (e.g. cribl-stream),
// and missing paths are returned unchanged — so non-templated subjects, configs
// that use only their own native "{{ }}" tokens, and the existing missing-path
// tolerance are unaffected.
func renderSubjectConfig(srcPath, tmpDir string, ctx configTemplateContext) (string, error) {
	info, err := os.Stat(srcPath)
	if err != nil || info.IsDir() {
		return srcPath, nil
	}
	raw, err := os.ReadFile(srcPath)
	if err != nil {
		return "", err
	}
	if !strings.Contains(string(raw), harnessTmplLeft) {
		return srcPath, nil
	}
	tmpl, err := template.New(filepath.Base(srcPath)).Delims(harnessTmplLeft, harnessTmplRight).Parse(string(raw))
	if err != nil {
		return "", fmt.Errorf("parsing config template %s: %w", srcPath, err)
	}
	outPath := filepath.Join(tmpDir, filepath.Base(srcPath))
	f, err := os.Create(outPath)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err := tmpl.Execute(f, ctx); err != nil {
		return "", fmt.Errorf("rendering config template %s: %w", srcPath, err)
	}
	return outPath, nil
}

// renderConfigToFile renders the subject config at srcPath through the harness
// template (delims {{@ @}}) into outPath with the given context. Cluster cases use
// it to produce one config per node (NodeID injected). Unlike renderSubjectConfig
// the caller controls the output path, and it always renders (cluster configs
// carry {{@.NodeID@}}).
func renderConfigToFile(srcPath, outPath string, ctx configTemplateContext) (err error) {
	raw, err := os.ReadFile(srcPath)
	if err != nil {
		return err
	}
	tmpl, err := template.New(filepath.Base(outPath)).Delims(harnessTmplLeft, harnessTmplRight).Parse(string(raw))
	if err != nil {
		return fmt.Errorf("parsing cluster node config template %s: %w", srcPath, err)
	}
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer func() {
		// Surface a flush/close failure, but never mask an earlier error.
		if cerr := f.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("closing cluster node config %s: %w", outPath, cerr)
		}
	}()
	if err := tmpl.Execute(f, ctx); err != nil {
		return fmt.Errorf("rendering cluster node config %s: %w", outPath, err)
	}
	return nil
}

const composeTemplate = `# Auto-generated by harness — do not edit
networks:
  bench:
    driver: bridge
{{- if .BenchSubnet }}
    ipam:
      config:
        - subnet: "{{ .BenchSubnet }}"
{{- end }}

volumes:
  shared-data:
{{- if .SharedDirMount }}
  shared-dir:
{{- end }}
{{- if .WitnessDirMount }}
  witness-dir:
{{- if eq .ShareServer "smb" }}
    # The share on the Samba server, mounted by Docker in the host's kernel
    # over SMB 3.1.1, for the director's user (uid 100, gid 101). The server
    # has a fixed address, because the host's kernel cannot resolve a
    # service's name. The password is the harness's constant, not a secret.
    driver: local
    driver_opts:
      type: cifs
      device: "//{{ .ShareServerIP }}/share"
      o: "addr={{ .ShareServerIP }},username=bench,password=bench,vers=3.1.1,uid=100,gid=101,file_mode=0660,dir_mode=0770,nobrl"
{{- else if eq .ShareServer "nfs" }}
    # The share on the NFS server, mounted by Docker in the host's kernel over
    # NFS 4.2, at the server's fixed address
    driver: local
    driver_opts:
      type: nfs
      device: ":/"
      o: "addr={{ .ShareServerIP }},nfsvers=4.2,rw,hard"
{{- end }}
{{- end }}
{{- if eq .ShareServer "nfs" }}
  # The NFS server's export: the kernel exports no overlay file system
  share-export:
{{- end }}
{{- range .Subjects }}
{{- if .Volume }}
  {{ .Volume }}:
{{- end }}
{{- end }}

services:

{{- if .Subjects }}
{{- range .Subjects }}
  {{ .Hostname }}:
    image: "{{ if .Image }}{{ .Image }}{{ else }}{{ $.SubjectImage }}{{ end }}"
    container_name: "{{ .Container }}"
    hostname: "{{ .Hostname }}"
    networks: [bench]
{{- if .Standby }}
    # A standby replica, or a spare node of a scenario case: rendered, but
    # started only when a scale-out action or a scale_to step names it.
    profiles: ["standby"]
{{- end }}
{{- if $.NodesNeedNetAdmin }}
    cap_add:
      - NET_ADMIN
{{- end }}
{{- if $.NodesPrivileged }}
    # The node's image mounts a FUSE file system, such as LazyFS, under the
    # director's storage (cluster.scenario.node_privileged).
    privileged: true
{{- end }}
{{- if or $.VerifierLocalDir $.AzureEnabled $.NodeDependsOn }}
    depends_on:
{{- if $.VerifierLocalDir }}
      data-init:
        condition: service_completed_successfully
{{- end }}
{{- if $.AzureEnabled }}
      azure-init:
        condition: service_completed_successfully
{{- end }}
{{- range $.NodeDependsOn }}
      {{ .Service }}:
        condition: {{ .Condition }}
{{- end }}
{{- end }}
    volumes:
      - "{{ .ConfigSrc }}:{{ $.ConfigDst }}{{ $.ConfigMountOpts }}"
      - "{{ $.TmpDir }}:/results"
{{- if $.UseSharedData }}
      - "shared-data:/data"
{{- end }}
{{- if $.CaseCertsHost }}
      - "{{ $.CaseCertsHost }}:/opt/vmetric/certs:ro"
{{- end }}
{{- if $.WitnessDirMount }}
      - "witness-dir:{{ $.WitnessDirMount }}"
{{- end }}
{{- if $.SharedDirMount }}
      - "shared-dir:{{ $.SharedDirMount }}"
{{- end }}
{{- if .DataHost }}
      - "{{ .DataHost }}:{{ $.SubjectDataDst }}"
{{- end }}
{{- if .DiskPath }}
      - type: tmpfs
        target: "{{ .DiskPath }}"
        tmpfs:
          size: {{ .DiskSizeBytes }}
          mode: 01777
{{- end }}
{{- if .Volume }}
      - "{{ .Volume }}:{{ .VolumePath }}"
{{- end }}
{{- template "bindMounts" $.SubjectMounts }}
{{- if $.SubjectUser }}
    user: "{{ $.SubjectUser }}"
{{- end }}
{{- if $.NodeArgsEntrypoint }}
    # Adds /results/node-args-<n> to the command line, for one start only.
    entrypoint: {{ $.NodeArgsEntrypoint }}
{{- else }}
{{- if $.SubjectEntrypoint }}
    entrypoint: {{ $.SubjectEntrypoint }}
{{- end }}
{{- if $.SubjectCmd }}
    command: {{ $.SubjectCmd }}
{{- end }}
{{- end }}
{{- if or $.SubjectEnv $.NodeArgsEntrypoint }}
    environment:
{{- if $.NodeArgsEntrypoint }}
      BENCH_NODE_ID: "{{ .ID }}"
{{- end }}
{{- range $k, $v := $.SubjectEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- end }}
{{- if $.HasResourceLimits }}
    deploy:
      resources:
        limits:
{{- if $.CPULimit }}
          cpus: "{{ $.CPULimit }}"
{{- end }}
{{- if $.MemLimit }}
          memory: "{{ $.MemLimit }}"
{{- end }}
{{- end }}
    restart: "no"
{{- end }}
{{- else }}
  subject:
    image: "{{ .SubjectImage }}"
    container_name: "{{ .SubjectContainer }}"
    networks: [bench]
{{- if or .KafkaEnabled .AWSEnabled .AzureEnabled .VaultEnabled .DatabaseEnabled .MinioEnabled .PipelineBrokerEnabled .VerifierLocalDir .HasHealthcheckEndpoints }}
    depends_on:
{{- range .HealthcheckEndpoints }}
      {{ . }}:
        condition: service_healthy
{{- end }}
{{- if .VerifierLocalDir }}
      data-init:
        condition: service_completed_successfully
{{- end }}
{{- if .KafkaGSSAPIEnabled }}
      kafka-init:
        condition: service_completed_successfully
{{- else if .KafkaEnabled }}
      redpanda-init:
        condition: service_completed_successfully
{{- end }}
{{- if .VaultEnabled }}
      vault-init:
        condition: service_completed_successfully
{{- end }}
{{- if .DatabaseEnabled }}
      database-init:
        condition: service_completed_successfully
{{- end }}
{{- if .AWSEnabled }}
      localstack:
        condition: service_healthy
{{- end }}
{{- if .AzureEnabled }}
      azure-init:
        condition: service_completed_successfully
{{- end }}
{{- if .MinioEnabled }}
      minio-init:
        condition: service_completed_successfully
{{- end }}
{{- if .PipelineBrokerEnabled }}
{{- if .PipelineBrokerHasTopics }}
      pipeline-broker-init:
        condition: service_completed_successfully
{{- else }}
      pipeline-broker:
        condition: service_healthy
{{- end }}
{{- end }}
{{- end }}
    volumes:
      - "{{ .ConfigSrc }}:{{ .ConfigDst }}{{ .ConfigMountOpts }}"
      - "{{ .TmpDir }}:/results"
{{- if .SubjectDataHost }}
      - "{{ .SubjectDataHost }}:{{ .SubjectDataDst }}"
{{- end }}
{{- if .UseSharedData }}
      - "shared-data:/data"
{{- end }}
{{- if .TLSCertsHost }}
      - "{{ .TLSCertsHost }}:/certs:ro"
{{- if .SubjectCertDir }}
      - "{{ .TLSCertsHost }}:{{ .SubjectCertDir }}:ro"
{{- end }}
{{- end }}
{{- if .CaseCertsHost }}
      - "{{ .CaseCertsHost }}:/opt/vmetric/certs:ro"
{{- end }}
{{- if .DatabaseCAHost }}
      - "{{ .DatabaseCAHost }}:/opt/vmetric/certs/ca.pem:ro"
{{- end }}
{{- if .KrbHostDir }}
      - "{{ .KrbHostDir }}:/krb5:ro"
{{- end }}
{{- if .VaultEnabled }}
{{- if .SubjectVaultDir }}
      - "{{ .VaultTLSHost }}:{{ .SubjectVaultDir }}:ro"
{{- else }}
      - "{{ .VaultTLSHost }}:/vault-tls:ro"
{{- end }}
{{- end }}
{{- if .SubjectDiskPath }}
      - type: tmpfs
        target: "{{ .SubjectDiskPath }}"
        tmpfs:
          size: {{ .SubjectDiskSizeBytes }}
          mode: 01777
{{- end }}
{{- template "bindMounts" .SubjectMounts }}
{{- if .SubjectUser }}
    user: "{{ .SubjectUser }}"
{{- end }}
{{- if .SubjectEntrypoint }}
    entrypoint: {{ .SubjectEntrypoint }}
{{- end }}
{{- if .SubjectCmd }}
    command: {{ .SubjectCmd }}
{{- end }}
{{- if .SubjectEnv }}
    environment:
{{- range $k, $v := .SubjectEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- end }}
{{- if .HasResourceLimits }}
    deploy:
      resources:
        limits:
{{- if .CPULimit }}
          cpus: "{{ .CPULimit }}"
{{- end }}
{{- if .MemLimit }}
          memory: "{{ .MemLimit }}"
{{- end }}
        reservations:
{{- if .CPULimit }}
          cpus: "{{ .CPULimit }}"
{{- end }}
{{- if .MemLimit }}
          memory: "{{ .MemLimit }}"
{{- end }}
{{- end }}
    restart: "no"
{{- end }}

{{- if .Generators }}
{{- range .Generators }}

  generator-{{ .ID }}:
    image: "{{ $.GeneratorImage }}"
    container_name: "bench-generator-{{ .ID }}"
    networks: [bench]
    depends_on:
      {{ if $.Subjects }}{{ (index $.Subjects 0).Hostname }}{{ else }}subject{{ end }}:
        condition: service_started
{{- if not $.DeferReceiver }}
{{- range $.Receivers }}
      receiver-{{ .ID }}:
        condition: service_started
{{- end }}
{{- end }}
{{- if $.AWSEnabled }}
      localstack:
        condition: service_healthy
{{- end }}
{{- if $.AzureEnabled }}
      azure-init:
        condition: service_completed_successfully
{{- end }}
{{- if $.MinioEnabled }}
      minio-init:
        condition: service_completed_successfully
{{- end }}
{{- if or $.UseSharedData $.TLSCertsHost .SampleFileHost }}
    volumes:
{{- if $.UseSharedData }}
      - "shared-data:/data"
{{- end }}
{{- if $.TLSCertsHost }}
      - "{{ $.TLSCertsHost }}:/certs:ro"
{{- end }}
{{- if .SampleFileHost }}
      - "{{ .SampleFileHost }}:{{ .SampleFileDst }}:ro"
{{- end }}
{{- end }}
{{- if $.UseSharedData }}
    user: "0:0"
{{- end }}
    environment:
      GENERATOR_ID: "{{ .ID }}"
      GENERATOR_MODE: "{{ .Mode }}"
      GENERATOR_TARGET: "{{ .Target }}"
      GENERATOR_RATE: "{{ .Rate }}"
      GENERATOR_DURATION: "{{ $.GenDuration }}"
      GENERATOR_LINE_SIZE: "{{ .LineSize }}"
      GENERATOR_FORMAT: "{{ .Format }}"
      GENERATOR_WARMUP: "{{ $.GenWarmup }}"
      GENERATOR_SEQUENCED: "{{ $.GenSequenced }}"
      GENERATOR_CONNECTIONS: "{{ .Connections }}"
      GENERATOR_CONN_OFFSET: "{{ .ConnOffset }}"
{{- if .TotalLines }}
      GENERATOR_TOTAL_LINES: "{{ .TotalLines }}"
{{- end }}
{{- if .SampleFile }}
      GENERATOR_SAMPLE_FILE: "{{ .SampleFile }}"
{{- end }}
{{- if .RewriteTimestamp }}
      GENERATOR_REWRITE_TIMESTAMP: "true"
{{- end }}
{{- if .TLSEnabled }}
      GENERATOR_TLS: "true"
{{- if .TLSCert }}
      GENERATOR_TLS_CERT: "{{ .TLSCert }}"
{{- end }}
{{- if .TLSKey }}
      GENERATOR_TLS_KEY: "{{ .TLSKey }}"
{{- end }}
{{- if .TLSCA }}
      GENERATOR_TLS_CA: "{{ .TLSCA }}"
{{- end }}
      GENERATOR_TLS_INSECURE: "{{ .TLSInsecure }}"
{{- if .TLSMinVersion }}
      GENERATOR_TLS_MIN_VERSION: "{{ .TLSMinVersion }}"
{{- end }}
{{- end }}
{{- range $k, $v := .Env }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- template "helperLimits" $ }}
    restart: "no"
{{- end }}
{{- else if .EmitGenerator }}

  generator:
    image: "{{ .GeneratorImage }}"
    container_name: "bench-generator"
    networks: [bench]
{{- if .GenDeferred }}
    # Started by the driver once the cluster is ready (start_load).
    profiles: ["load"]
{{- end }}
{{- if and (eq .GenMode "kafka") .KafkaGSSAPIEnabled }}
    depends_on:
      kafka-init:
        condition: service_completed_successfully
{{- else if and (eq .GenMode "kafka") .KafkaEnabled }}
    depends_on:
      redpanda-init:
        condition: service_completed_successfully
{{- else }}
    depends_on:
      {{ if .Subjects }}{{ (index .Subjects 0).Hostname }}{{ else }}subject{{ end }}:
        condition: service_started
{{- if and (not .DeferReceiver) (not .VerifierEnabled) }}
{{- if .Receivers }}
{{- range .Receivers }}
      receiver-{{ .ID }}:
        condition: service_started
{{- end }}
{{- else }}
      receiver:
        condition: service_started
{{- end }}
{{- end }}
{{- if .AWSEnabled }}
      localstack:
        condition: service_healthy
{{- end }}
{{- if .AzureEnabled }}
      azure-init:
        condition: service_completed_successfully
{{- end }}
{{- if .MinioEnabled }}
      minio-init:
        condition: service_completed_successfully
{{- end }}
{{- end }}
{{- if or .UseSharedData .TLSCertsHost .GenSampleFileHost }}
    volumes:
{{- if .UseSharedData }}
      - "shared-data:/data"
{{- end }}
{{- if .TLSCertsHost }}
      - "{{ .TLSCertsHost }}:/certs:ro"
{{- end }}
{{- if .GenSampleFileHost }}
      - "{{ .GenSampleFileHost }}:{{ .GenSampleFileDst }}:ro"
{{- end }}
{{- end }}
{{- if .UseSharedData }}
    # File-mode tests need the generator to create /data/input.log on the
    # shared volume, which is initialized as root:root 0755. The image's
    # default uid 10001 cannot write there, so override to root for these
    # runs. TCP/HTTP/OTLP/netflow runs leave the hardened uid in place.
    user: "0:0"
{{- end }}
    environment:
      GENERATOR_MODE: "{{ .GenMode }}"
      GENERATOR_TARGET: "{{ .GenTarget }}"
      GENERATOR_RATE: "{{ .GenRate }}"
      GENERATOR_DURATION: "{{ .GenDuration }}"
      GENERATOR_LINE_SIZE: "{{ .GenLineSize }}"
      GENERATOR_FORMAT: "{{ .GenFormat }}"
      GENERATOR_WARMUP: "{{ .GenWarmup }}"
      GENERATOR_SEQUENCED: "{{ .GenSequenced }}"
      GENERATOR_CONNECTIONS: "{{ .GenConnections }}"
{{- if .GenReconnect }}
      GENERATOR_RECONNECT: "true"
{{- end }}
{{- if .GenTotalLines }}
      GENERATOR_TOTAL_LINES: "{{ .GenTotalLines }}"
{{- end }}
{{- if .GenSampleFile }}
      GENERATOR_SAMPLE_FILE: "{{ .GenSampleFile }}"
{{- end }}
{{- if .GenRewriteTimestamp }}
      GENERATOR_REWRITE_TIMESTAMP: "true"
{{- end }}
{{- if .KafkaEnabled }}
      GENERATOR_KAFKA_TOPIC: "{{ .KafkaTopic }}"
      GENERATOR_KAFKA_BATCH: "{{ .GenKafkaBatch }}"
{{- if .KafkaSASLEnabled }}
      GENERATOR_KAFKA_SASL: "{{ .KafkaSASLMechanism }}"
      GENERATOR_KAFKA_USER: "{{ .KafkaSASLUser }}"
      GENERATOR_KAFKA_PASSWORD: "{{ .KafkaSASLPassword }}"
{{- end }}
{{- if .KafkaTLSEnabled }}
      GENERATOR_KAFKA_TLS: "true"
{{- end }}
{{- end }}
{{- if .GenRotateMode }}
      GENERATOR_ROTATE_MODE: "{{ .GenRotateMode }}"
      GENERATOR_ROTATE_AT: "{{ .GenRotateAt }}"
      GENERATOR_ROTATE_QUIESCE: "{{ .GenRotateQuiesce }}"
      GENERATOR_ROTATE_ARCHIVE_SUFFIX: "{{ .GenRotateSuffix }}"
{{- end }}
{{- if .GenTLSEnabled }}
      GENERATOR_TLS: "true"
{{- if .GenTLSCert }}
      GENERATOR_TLS_CERT: "{{ .GenTLSCert }}"
{{- end }}
{{- if .GenTLSKey }}
      GENERATOR_TLS_KEY: "{{ .GenTLSKey }}"
{{- end }}
{{- if .GenTLSCA }}
      GENERATOR_TLS_CA: "{{ .GenTLSCA }}"
{{- end }}
      GENERATOR_TLS_INSECURE: "{{ .GenTLSInsecure }}"
{{- if .GenTLSMinVersion }}
      GENERATOR_TLS_MIN_VERSION: "{{ .GenTLSMinVersion }}"
{{- end }}
{{- end }}
{{- range $k, $v := .GenEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- template "helperLimits" $ }}
    restart: "no"
{{- end }}

{{- if .Receivers }}
{{- range .Receivers }}

  receiver-{{ .ID }}:
    image: "{{ $.ReceiverImage }}"
    container_name: "bench-receiver-{{ .ID }}"
    networks: [bench]
{{- if or .AWSDep .AzureDep .MinioDep }}
    depends_on:
{{- if .AWSDep }}
      localstack:
        condition: service_healthy
{{- end }}
{{- if .AzureDep }}
      azure-init:
        condition: service_completed_successfully
{{- end }}
{{- if .MinioDep }}
      minio-init:
        condition: service_completed_successfully
{{- end }}
{{- end }}
    ports:
      - "{{ .HostPort }}:9090"
    environment:
      RECEIVER_MODE: "{{ .Mode }}"
      RECEIVER_LISTEN: "{{ .Listen }}"
      RECEIVER_METRICS_PORT: "9090"
      RECEIVER_VALIDATE_DEDUP: "{{ $.RecvValidateDedup }}"
      RECEIVER_VALIDATE_CONTENT: "{{ $.RecvValidateContent }}"
{{- if $.RecvRequiredSubstring }}
      RECEIVER_REQUIRED_SUBSTRING: "{{ $.RecvRequiredSubstring }}"
{{- end }}
{{- if $.RecvForbiddenSubstring }}
      RECEIVER_FORBIDDEN_SUBSTRING: "{{ $.RecvForbiddenSubstring }}"
{{- end }}
{{- if $.RecvValidateJSON }}
      RECEIVER_VALIDATE_JSON: "true"
{{- end }}
{{- if $.RecvRecordArrival }}
      RECEIVER_RECORD_ARRIVAL_TIMES: "true"
{{- end }}
{{- range $k, $v := .Env }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- template "helperLimits" $ }}
    restart: "no"
{{- end }}
{{- else if not .VerifierEnabled }}

  receiver:
    image: "{{ .ReceiverImage }}"
    container_name: "bench-receiver"
    networks: [bench]
{{- if or .RecvAWSDep .RecvAzureDep .RecvMinioDep }}
    depends_on:
{{- if .RecvAWSDep }}
      localstack:
        condition: service_healthy
{{- end }}
{{- if .RecvAzureDep }}
      azure-init:
        condition: service_completed_successfully
{{- end }}
{{- if .RecvMinioDep }}
      minio-init:
        condition: service_completed_successfully
{{- end }}
{{- end }}
    ports:
      - "{{ .ReceiverHostPort }}:9090"
    environment:
      RECEIVER_MODE: "{{ .RecvMode }}"
      RECEIVER_LISTEN: "{{ .RecvListen }}"
      RECEIVER_METRICS_PORT: "9090"
      RECEIVER_VALIDATE_DEDUP: "{{ .RecvValidateDedup }}"
      RECEIVER_VALIDATE_CONTENT: "{{ .RecvValidateContent }}"
{{- if .RecvExpectedLines }}
      RECEIVER_EXPECTED_LINES: "{{ .RecvExpectedLines }}"
{{- end }}
{{- if .RecvRequiredSubstring }}
      RECEIVER_REQUIRED_SUBSTRING: "{{ .RecvRequiredSubstring }}"
{{- end }}
{{- if .RecvForbiddenSubstring }}
      RECEIVER_FORBIDDEN_SUBSTRING: "{{ .RecvForbiddenSubstring }}"
{{- end }}
{{- if .RecvValidateJSON }}
      RECEIVER_VALIDATE_JSON: "true"
{{- end }}
{{- if .RecvRecordArrival }}
      RECEIVER_RECORD_ARRIVAL_TIMES: "true"
{{- end }}
{{- range $k, $v := .RecvEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- template "helperLimits" $ }}
    restart: "no"
{{- end }}

  collector:
    image: "{{ .CollectorImage }}"
    container_name: "bench-collector"
    networks: [bench]
    volumes:
      - "/var/run/docker.sock:/var/run/docker.sock:ro"
      - "{{ .TmpDir }}:/results"
{{- if .DockerSocketGID }}
    group_add:
      - "{{ .DockerSocketGID }}"
{{- else }}
    # Docker Desktop (Windows/macOS) doesn't expose a numeric gid owning
    # /var/run/docker.sock that we can map onto the host filesystem, so
    # the hardened uid 10001 collector image can't read the socket. Fall
    # back to uid 0 inside the container — this is a measurement sidecar
    # reading its own host's Docker stats API, not exposed to traffic.
    user: "0:0"
{{- end }}
    environment:
      COLLECTOR_TARGET_CONTAINER: "{{ .CollectorTargets }}"
      COLLECTOR_INTERVAL_SECS: "1"
      COLLECTOR_OUTPUT: "/results/metrics.csv"
{{- template "helperLimits" $ }}
    restart: "no"
{{- if and .WitnessDirMount (not .ShareServer) }}

  # One-shot: make the shared witness directory writable for the director,
  # which runs as a non-root user, before any node starts. Reuses the subject
  # image as root, like data-init.
  witness-init:
    image: "{{ .SubjectImage }}"
    container_name: "bench-witness-init"
    networks: [bench]
    user: "0:0"
    # The directory comes from the case, so it reaches the root shell as an
    # environment variable and is quoted there, like data-init's ($$ -> $
    # after compose interpolation). The case check makes it an absolute path,
    # so it cannot read as an option.
    entrypoint: ["/bin/sh", "-c"]
    command: ["chmod 0777 \"$${WITNESS_DIR}\""]
    environment:
      WITNESS_DIR: "{{ .WitnessDirMount }}"
    volumes:
      - "witness-dir:{{ .WitnessDirMount }}"
    restart: "no"
{{- end }}
{{- if .ShareServer }}

  # The server of the replicas' share: Samba, or the kernel's NFS server. It
  # has a fixed address, because Docker mounts the share in the host's kernel,
  # which cannot resolve a service's name. It is privileged to load the
  # kernel's cifs, nfs and nfsd modules from the host's /lib/modules, and the
  # NFS server also runs in the host's kernel. The share mounts with the
  # director's user and modes, so it needs no witness-init.
  share-server:
    image: "{{ .ShareServerImage }}"
    container_name: "bench-share-server"
    hostname: "share-server"
    privileged: true
    networks:
      bench:
        ipv4_address: "{{ .ShareServerIP }}"
    volumes:
      - "/lib/modules:/lib/modules:ro"
{{- if eq .ShareServer "nfs" }}
      - "share-export:/export"
{{- end }}
    healthcheck:
      test: ["CMD", "test", "-f", "/run/share-ready"]
      interval: 1s
      timeout: 3s
      retries: 60
{{- template "helperLimits" $ }}
    restart: "no"
{{- end }}
{{- if .ToxiproxyEnabled }}

  # Toxiproxy sits between the nodes and a service (the witness store, for
  # one), so a step can add latency to the connection or cut it.
  toxiproxy:
    image: "{{ .ToxiproxyImage }}"
    container_name: "bench-toxiproxy"
    hostname: "toxiproxy"
    networks: [bench]
    # The image keeps its binary at /toxiproxy, so the config goes elsewhere.
    command: ["-host=0.0.0.0", "-config=/etc/toxiproxy/toxiproxy.json"]
    ports:
      - "127.0.0.1:{{ .ToxiproxyHostPort }}:8474"
    volumes:
      - "{{ .ToxiproxyConfigHost }}:/etc/toxiproxy:ro"
    restart: "no"
{{- end }}
{{- if .VerifierLocalDir }}

  # One-shot: the subject (director) runs as a non-root user, but the
  # shared-data volume is root-owned, so the director can't create its
  # file-target output directory there. This makes {{ .VerifierLocalDir }}
  # world-writable before the subject starts. Reuses the subject image (already
  # present) as root purely for the chmod — no extra image to pull.
  data-init:
    image: "{{ .SubjectImage }}"
    container_name: "bench-data-init"
    networks: [bench]
    user: "0:0"
    # Pass the case-controlled dir via an env var and quote it in the shell so a
    # value with shell metacharacters can't alter the root command. ($$ -> $
    # after compose interpolation; -- guards a dir starting with "-".)
    entrypoint: ["/bin/sh", "-c"]
    command: ["mkdir -p -- \"$${VERIFIER_LOCAL_DIR}\" && chmod -R 0777 /data"]
    environment:
      VERIFIER_LOCAL_DIR: "{{ .VerifierLocalDir }}"
    volumes:
      - "shared-data:/data"
    restart: "no"
{{- end }}
{{- if .VerifierEnabled }}

  # One-shot DuckDB verifier under the compose profile "verify", so the
  # initial up skips it; the runner starts it (UpServices) after the generator
  # exits. It reads the subject's {{ .VerifierFormat }} objects — from the S3
  # emulator via httpfs, or (local mode) straight off the shared /data volume —
  # waits for the output to settle, then asserts row count / duplicates / NULL
  # payloads and writes /results/verdict.json.
  verifier:
    image: "{{ .VerifierImage }}"
    container_name: "bench-verifier"
    networks: [bench]
    profiles: ["verify"]
    volumes:
      - "{{ .TmpDir }}:/results"
{{- if .VerifierLocalDir }}
      - "shared-data:/data"
{{- end }}
    user: "0:0"
    environment:
{{- if .VerifierLocalDir }}
      VERIFIER_LOCAL_DIR: "{{ .VerifierLocalDir }}"
{{- else }}
      VERIFIER_S3_BUCKET: "{{ .VerifierBucket }}"
{{- if .VerifierPrefix }}
      VERIFIER_S3_PREFIX: "{{ .VerifierPrefix }}"
{{- end }}
{{- end }}
      VERIFIER_OBJECT_FORMAT: "{{ .VerifierFormat }}"
      VERIFIER_EXPECTED_LINES: "{{ .VerifierExpected }}"
      VERIFIER_ALLOW_OVERDELIVERY: "{{ .VerifierAllowOverDel }}"
      VERIFIER_QUIET_WINDOW: "{{ .VerifierQuietWindow }}"
      VERIFIER_TIMEOUT: "{{ .VerifierTimeout }}"
      VERIFIER_MSG_FIELD: "{{ .VerifierMsgField }}"
{{- if .VerifierNullFields }}
      VERIFIER_NULL_FIELDS: "{{ .VerifierNullFields }}"
{{- end }}
{{- range $k, $v := .VerifierEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
    restart: "no"
{{- end }}
{{- range .Endpoints }}

  {{ .Name }}:
    image: "{{ .Image }}"
    container_name: "bench-{{ .Name }}"
    hostname: "{{ .Name }}"
    networks: [bench]
{{- if or .MountsSharedDir .Mounts }}
    volumes:
{{- if .MountsSharedDir }}
      - "shared-dir:{{ $.SharedDirMount }}"
{{- end }}
{{- template "bindMounts" .Mounts }}
{{- end }}
{{- if .Command }}
    command: {{ .Command }}
{{- end }}
{{- if .Env }}
    environment:
{{- range $k, $v := .Env }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- end }}
{{- if .HasHealthcheck }}
    healthcheck:
      test: ["CMD-SHELL", "{{ .HCTest }}"]
      interval: {{ .HCInterval }}
      timeout: {{ .HCTimeout }}
      retries: {{ .HCRetries }}
      start_period: {{ .HCStartPeriod }}
{{- end }}
    restart: "no"
{{- end }}
{{- if .AgentEnabled }}

  # External agent container (TestCase.Agent). The agent connects
  # INTO the subject rather than being connected to. Starts after the
  # subject so the director WebSocket + HTTP endpoints are bound first.
  agent:
    image: "{{ .AgentImage }}"
    container_name: "bench-agent"
    hostname: "agent"
    networks: [bench]
    depends_on:
      {{ if .Subjects }}{{ (index .Subjects 0).Hostname }}{{ else }}subject{{ end }}:
        condition: service_started
{{- if or .AgentMountsSharedData .AgentMounts }}
    volumes:
{{- if .AgentMountsSharedData }}
      - "shared-data:/data"
{{- end }}
{{- template "bindMounts" .AgentMounts }}
{{- end }}
{{- if .AgentMountsSharedData }}
    user: "0:0"
{{- end }}
{{- if .AgentCommand }}
    entrypoint: ""
    command: {{ .AgentCommand }}
{{- end }}
{{- if .AgentEnv }}
    environment:
{{- range $k, $v := .AgentEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- end }}
    restart: "no"
{{- end }}
{{- if .KafkaGSSAPIEnabled }}

  # MIT Kerberos KDC: creates the realm + broker SPN + client principal and
  # exports their keytabs into the shared /krb5 dir at boot (see
  # internal/orchestrator/kerberos.go). Healthy once the keytabs exist.
  kdc:
    image: "{{ .KDCImage }}"
    container_name: "bench-kdc"
    hostname: "kdc"
    networks: [bench]
    # krb5kdc runs non-root (see containers/kdc/Dockerfile) yet binds privileged
    # port 88. Docker defaults this namespaced sysctl to 0 in the container's net
    # namespace, but set it explicitly so the bind never silently fails if a host
    # or runtime ships a different default.
    sysctls:
      net.ipv4.ip_unprivileged_port_start: 0
    volumes:
      - "{{ .KrbHostDir }}:/krb5"
    entrypoint: ["/bin/sh", "-c"]
    command:
      - "{{ .KerberosInitCmd }}"
    healthcheck:
      test: ["CMD-SHELL", "test -f /krb5/.ready"]
      interval: 2s
      timeout: 5s
      retries: 40
      start_period: 2s
    restart: "no"

  # Apache Kafka (KRaft) with a dual listener: PLAINTEXT for the generator +
  # topic-init, SASL_PLAINTEXT/GSSAPI for the subject (Redpanda can't serve
  # Kerberos without an enterprise license). The broker authenticates with its
  # keytab via inline JAAS.
  kafka:
    image: "{{ .KafkaImage }}"
    container_name: "bench-kafka"
    hostname: "kafka"
    networks: [bench]
    depends_on:
      kdc:
        condition: service_healthy
    volumes:
      - "{{ .KrbHostDir }}:/krb5:ro"
    environment:
      CLUSTER_ID: "{{ .KafkaClusterID }}"
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_LISTENERS: "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,SASL_PLAINTEXT://0.0.0.0:9094"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka:9092,SASL_PLAINTEXT://kafka:9094"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT"
      KAFKA_SASL_ENABLED_MECHANISMS: "GSSAPI"
      KAFKA_SASL_KERBEROS_SERVICE_NAME: "{{ .KerberosServiceName }}"
      # Double underscore (SASL__PLAINTEXT) encodes the literal "_" in the
      # listener name sasl_plaintext — the cp-kafka env→property converter maps
      # "__"→"_" and "_"→"." , so single underscores here would wrongly yield
      # listener.name.sasl.plaintext.* and the JAAS entry is never found.
      KAFKA_LISTENER_NAME_SASL__PLAINTEXT_GSSAPI_SASL_JAAS_CONFIG: 'com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/krb5/broker.keytab" principal="{{ .KerberosServiceName }}/kafka@{{ .KerberosRealm }}";'
      KAFKA_OPTS: "-Djava.security.krb5.conf=/krb5/krb5.conf"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1 || exit 1"]
      interval: 5s
      timeout: 10s
      retries: 40
      start_period: 10s
    restart: "no"

  # One-shot: create the topic over the PLAINTEXT listener (the generator also
  # produces over PLAINTEXT). Generator + subject gate on this completing.
  kafka-init:
    image: "{{ .KafkaImage }}"
    container_name: "bench-kafka-init"
    networks: [bench]
    depends_on:
      kafka:
        condition: service_healthy
    entrypoint: ["/bin/sh", "-c"]
    command:
      - "kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic {{ .KafkaTopic }} --partitions {{ .KafkaPartitions }} --replication-factor 1"
    restart: "no"
{{- else if .KafkaEnabled }}

  redpanda:
    image: "{{ .KafkaImage }}"
    container_name: "bench-redpanda"
    hostname: "redpanda"
    networks: [bench]
{{- if .KafkaTLSEnabled }}
    volumes:
      - "{{ .TLSCertsHost }}:/certs:ro"
{{- end }}
    command:
      - redpanda
      - start
      - "--mode"
      - "dev-container"
      - "--smp"
      - "{{ .KafkaSMP }}"
      - "--memory"
      - "{{ .KafkaMemory }}"
{{- if .KafkaAuthEnabled }}
      # Named listener "internal" so the TLS config can match it by name. SASL
      # and/or mTLS is applied per-listener; topics auto-create on first
      # produce (no authenticated topic-init needed).
      - "--kafka-addr"
      - "internal://0.0.0.0:9092"
      - "--advertise-kafka-addr"
      - "internal://redpanda:9092"
      - "--set"
      - "redpanda.auto_create_topics_enabled=true"
      - "--set"
      - "redpanda.kafka_api[0].authentication_method={{ .KafkaAuthMethod }}"
{{- if .KafkaSASLEnabled }}
      - "--set"
      - "redpanda.enable_sasl=true"
      - "--set"
      - "redpanda.superusers=['{{ .KafkaSASLUser }}']"
      # Enable PLAIN alongside SCRAM (Redpanda defaults to SCRAM-only and
      # rejects PLAIN-only). The mechanism name is "SCRAM" (it covers both
      # SCRAM-SHA-256 and SCRAM-SHA-512) — the per-variant names are NOT valid
      # sasl_mechanisms values. PLAIN validates against the SCRAM-SHA-256
      # credential the user is bootstrapped with.
      - "--set"
      - "redpanda.sasl_mechanisms=['SCRAM','PLAIN']"
{{- end }}
{{- if .KafkaTLSEnabled }}
      - "--set"
      - 'redpanda.kafka_api_tls=[{"name":"internal","enabled":true,"cert_file":"/certs/server.crt","key_file":"/certs/server.key","truststore_file":"/certs/ca.crt","require_client_auth":{{ .KafkaRequireClientAuth }}}]'
{{- end }}
{{- else }}
      - "--kafka-addr"
      - "PLAINTEXT://0.0.0.0:9092"
      - "--advertise-kafka-addr"
      - "PLAINTEXT://redpanda:9092"
      - "--set"
      - "redpanda.auto_create_topics_enabled=true"
{{- end }}
    healthcheck:
      test: ["CMD-SHELL", "rpk cluster health | grep -q 'Healthy:.*true'"]
      interval: 3s
      timeout: 5s
      retries: 30
      start_period: 5s
    restart: "no"

  # One-shot: wait for the broker, then either create the topic (no-auth path)
  # or bootstrap the SASL user over the unauthenticated admin API (auth path,
  # where the topic auto-creates on first produce). Generator and subject gate
  # on this completing.
  redpanda-init:
    image: "{{ .KafkaImage }}"
    container_name: "bench-redpanda-init"
    networks: [bench]
    depends_on:
      redpanda:
        condition: service_healthy
    entrypoint: ["/bin/sh", "-c"]
    command:
{{- if .KafkaSASLEnabled }}
      # A Redpanda user can be created only once, so create it under the single
      # mechanism the case uses (SASL/PLAIN authenticates against SCRAM-SHA-256).
      - "rpk security user create {{ .KafkaSASLUser }} -p {{ .KafkaSASLPassword }} --mechanism {{ .KafkaBootstrapMechanism }} --api-urls redpanda:9644; echo redpanda sasl init complete"
{{- else if .KafkaAuthEnabled }}
      # Pure echo — the mTLS path has no user to bootstrap and the topic
      # auto-creates on first produce; this just satisfies the one-shot gate.
      - "echo 'redpanda mtls init complete (topic auto-creates on first produce)'"
{{- else }}
      - "rpk topic create {{ .KafkaTopic }} -p {{ .KafkaPartitions }} --brokers redpanda:9092 || rpk topic describe {{ .KafkaTopic }} --brokers redpanda:9092"
{{- end }}
    restart: "no"
{{- end }}
{{- if .PipelineBrokerEnabled }}

  # Dedicated Redpanda broker for the SUBJECT's internal pipeline bus
  # (e.g. VirtualMetric pipeline_bus type=kafka). Separate from the kafka block
  # broker (hostname redpanda, port 9092) -- different hostname AND port
  # (default 19092) so a case can use both at once without collision. The
  # subject depends_on this being healthy, so its broker dial cannot race
  # startup; topics auto-create on first produce (the bus owns its topics).
  pipeline-broker:
    image: "{{ .PipelineBrokerImage }}"
    container_name: "bench-pipeline-broker"
    hostname: "pipeline-broker"
    networks: [bench]
    command:
      - redpanda
      - start
      - "--mode"
      - "dev-container"
      - "--smp"
      - "{{ .PipelineBrokerSMP }}"
      - "--memory"
      - "{{ .PipelineBrokerMemory }}"
      - "--kafka-addr"
      - "PLAINTEXT://0.0.0.0:{{ .PipelineBrokerPort }}"
      - "--advertise-kafka-addr"
      - "PLAINTEXT://pipeline-broker:{{ .PipelineBrokerPort }}"
      - "--set"
      - "redpanda.auto_create_topics_enabled={{ .PipelineBrokerAutoCreate }}"
    healthcheck:
      test: ["CMD-SHELL", "rpk cluster health | grep -q 'Healthy:.*true'"]
      interval: 3s
      timeout: 5s
      retries: 30
      start_period: 5s
    restart: "no"
{{- if .PipelineBrokerHasTopics }}

  # Pre-create the pipeline-bus topics before the subject starts -- mirrors a
  # broker that disallows auto-create (e.g. Azure Event Hubs), where the bus
  # topics must exist up front. The subject depends_on this completing.
  pipeline-broker-init:
    image: "{{ .PipelineBrokerImage }}"
    container_name: "bench-pipeline-broker-init"
    networks: [bench]
    depends_on:
      pipeline-broker:
        condition: service_healthy
    entrypoint: ["/bin/sh", "-c"]
    command:
      - "{{ .PipelineBrokerTopicCreateCmd }}"
    restart: "no"
{{- end }}
{{- end }}
{{- if .VaultEnabled }}

  vault:
    image: "{{ .VaultImage }}"
    container_name: "bench-vault"
    hostname: "vault"
    networks: [bench]
    cap_add:
      - IPC_LOCK
    environment:
      VAULT_DEV_ROOT_TOKEN_ID: "{{ .VaultToken }}"
    command:
      - server
      - "-dev"
      - "-dev-tls"
      - "-dev-tls-cert-dir=/vault/tls"
      - "-dev-tls-san=vault"
      - "-dev-listen-address=0.0.0.0:8200"
    volumes:
      - "{{ .VaultTLSHost }}:/vault/tls"
    # -tls-skip-verify is a liveness probe choice, not a trust decision: the
    # check races the dev server writing its own cert dir at startup. Full
    # chain verification happens in vault-init (VAULT_CACERT) and the subject.
    healthcheck:
      test: ["CMD", "vault", "status", "-address=https://127.0.0.1:8200", "-tls-skip-verify"]
      interval: 2s
      timeout: 5s
      retries: 30
      start_period: 3s
    restart: "no"

  # One-shot: seed each declared secret from its mounted JSON file, then
  # exit 0. The subject gates on this completing so config-load-time
  # $secret resolution never races the seeding.
  vault-init:
    image: "{{ .VaultImage }}"
    container_name: "bench-vault-init"
    networks: [bench]
    depends_on:
      vault:
        condition: service_healthy
    environment:
      VAULT_ADDR: "https://vault:8200"
      VAULT_CACERT: "/vault/tls/vault-ca.pem"
      VAULT_TOKEN: "{{ .VaultToken }}"
    volumes:
      - "{{ .VaultTLSHost }}:/vault/tls:ro"
      - "{{ .VaultSecretsHost }}:/vault-secrets:ro"
    entrypoint: ["/bin/sh", "-c"]
    command:
      - "{{ .VaultInitCmd }}"
{{- end }}
{{- if .DatabaseEnabled }}

  database:
    image: "{{ .DatabaseImage }}"
    container_name: "bench-database"
    hostname: "database"
    networks: [bench]
    environment:
{{- range $k, $v := .DatabaseEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
{{- if .DatabaseTLSEnabled }}
    volumes:
      - "{{ .DatabaseServerCertHost }}:{{ .DatabaseServerCertPath }}:ro"
      - "{{ .DatabaseServerKeyHost }}:{{ .DatabaseServerKeyPath }}:ro"
      - "{{ .DatabaseConfHost }}:{{ .DatabaseConfPath }}:ro"
{{- end }}
{{- if .DatabaseCommand }}
    entrypoint: ["/bin/sh", "-c"]
    command:
      - "{{ .DatabaseCommand }}"
{{- end }}
    healthcheck:
      test: ["CMD-SHELL", "{{ .DatabaseHealthCmd }}"]
      interval: 5s
      timeout: 5s
      retries: 40
      start_period: 30s
    restart: "no"

  # One-shot: create the database and run the seed file, then exit 0. The
  # subject gates on this completing so the first poll never races an
  # empty/missing table.
  database-init:
    image: "{{ .DatabaseImage }}"
    container_name: "bench-database-init"
    networks: [bench]
    depends_on:
      database:
        condition: service_healthy
    environment:
{{- range $k, $v := .DatabaseEnv }}
      {{ $k }}: "{{ $v }}"
{{- end }}
    volumes:
      - "{{ .DatabaseSeedHost }}:/db-seed/init.sql:ro"
    entrypoint: ["/bin/sh", "-c"]
    command:
      - "{{ .DatabaseInitCmd }}"
    restart: "no"
{{- end }}
{{- if .AWSEnabled }}

  localstack:
    image: "{{ .AWSImage }}"
    container_name: "bench-localstack"
    hostname: "localstack"
    networks: [bench]
    # Unlimited-rate S3 cases push hundreds of thousands of objects per
    # minute; LocalStack's S3 keeps temp files per in-flight object and
    # dies with EMFILE at the default container nofile limit.
    ulimits:
      nofile:
        soft: 1048576
        hard: 1048576
    environment:
      SERVICES: "{{ .AWSServices }}"
      AWS_DEFAULT_REGION: "{{ .AWSRegion }}"
      EAGER_SERVICE_LOADING: "1"
      # Generated resource URLs (GetQueueUrl etc.) default to
      # localhost.localstack.cloud, which doesn't resolve on the bench
      # network — SDKs that follow those URLs (logstash's SQS output)
      # then connect nowhere. Pin URLs to the compose hostname, and use
      # path-style queue URLs (domain style would prepend sqs.<region>.,
      # which is not a resolvable alias here).
      LOCALSTACK_HOST: "localstack:4566"
      SQS_ENDPOINT_STRATEGY: "path"
{{- if .AWSKinesisEngine }}
      # The case's aws.kinesis_engine: which build of kinesis-mock emulates
      # Kinesis (KinesisEngine in internal/config/cloud.go)
      KINESIS_MOCK_PROVIDER_ENGINE: "{{ .AWSKinesisEngine }}"
{{- end }}
    volumes:
      - "{{ .AWSInitHost }}:/etc/localstack/init/ready.d/init-bench.sh:ro"
    healthcheck:
      # Init hooks in ready.d run before "completed" flips true, so this
      # gates BOTH emulator readiness and bench resource creation.
      test: ["CMD-SHELL", "curl -sf localhost:4566/_localstack/init/ready | grep -q '\"completed\": true'"]
      interval: 3s
      timeout: 5s
      retries: {{ .AWSHealthRetries }}
      start_period: 10s
    restart: "no"
{{- end }}
{{- if .AzureEnabled }}

  azurite:
    image: "{{ .AzureImage }}"
    container_name: "bench-azurite"
    hostname: "azurite"
    networks: [bench]
    command: ["azurite", "--blobHost", "0.0.0.0", "--queueHost", "0.0.0.0", "--inMemoryPersistence", "--skipApiVersionCheck"]
{{- if .AzuriteAccounts }}
    environment:
      AZURITE_ACCOUNTS: "{{ .AzuriteAccounts }}"
{{- end }}
{{- template "helperLimits" $ }}
    restart: "no"

  # One-shot: retry container/queue creation until Azurite answers, then
  # exit 0. Reuses the bench-receiver image (it links the Azure SDK) so no
  # azure-cli image pull is needed — exact redpanda-init semantics.
  azure-init:
    image: "{{ .ReceiverImage }}"
    container_name: "bench-azure-init"
    networks: [bench]
    depends_on:
      - azurite
    environment:
      RECEIVER_MODE: "azure_init"
      AZURE_STORAGE_CONNECTION_STRING: "{{ .AzureConnString }}"
      AZURE_INIT_CONTAINERS: "{{ .AzureInitContainers }}"
{{- template "helperLimits" $ }}
    restart: "no"
{{- end }}
{{- if .MinioEnabled }}

  # MinIO is a multi-core, Go S3-compatible store — no Docker cpu limit so it
  # uses every host core (unlike LocalStack's GIL-bound single-core S3).
  minio:
    image: "{{ .MinioImage }}"
    container_name: "bench-minio"
    hostname: "minio"
    networks: [bench]
    command: ["server", "/data"]
    environment:
      MINIO_ROOT_USER: "{{ .MinioRootUser }}"
      MINIO_ROOT_PASSWORD: "{{ .MinioRootPassword }}"
    restart: "no"

  # One-shot: create the declared buckets over the S3 API, retrying until
  # MinIO answers, then exit 0. Reuses the bench-receiver image (it links the
  # AWS S3 SDK) so no mc client image is pulled — the azure-init pattern.
  minio-init:
    image: "{{ .ReceiverImage }}"
    container_name: "bench-minio-init"
    networks: [bench]
    depends_on:
      - minio
    environment:
      RECEIVER_MODE: "minio_init"
      RECEIVER_S3_ENDPOINT: "{{ .MinioEndpoint }}"
      MINIO_INIT_BUCKETS: "{{ .MinioInitBuckets }}"
      AWS_ACCESS_KEY_ID: "{{ .MinioRootUser }}"
      AWS_SECRET_ACCESS_KEY: "{{ .MinioRootPassword }}"
      AWS_REGION: "us-east-1"
      AWS_EC2_METADATA_DISABLED: "true"
    restart: "no"
{{- end }}
{{- define "helperLimits" }}{{ if or .HelperCPULimit .HelperMemLimit }}
    deploy:
      resources:
        limits:
{{- if .HelperCPULimit }}
          cpus: "{{ .HelperCPULimit }}"
{{- end }}
{{- if .HelperMemLimit }}
          memory: "{{ .HelperMemLimit }}"
{{- end }}{{ end }}{{ end }}
{{- define "bindMounts" }}{{ range . }}
      - type: bind
        source: {{ .Source }}
        target: {{ .Target }}
        read_only: {{ .ReadOnly }}
{{- end }}{{ end }}
`

// RunConfig holds parameters for a single test run.
type RunConfig struct {
	TestCase         *config.TestCase
	Subject          config.Subject
	ConfigName       string
	ConfigSrcPath    string // absolute path to the subject config file on host
	CaseDir          string // absolute path to the case directory on host (locates generator sample_file, etc.)
	TmpDir           string // temp dir for this run
	GeneratorImage   string
	ReceiverImage    string
	CollectorImage   string
	VerifierImage    string // DuckDB verifier image (verifier cases only)
	ReceiverHostPort int    // base host port; in multi-receiver mode, +N for receiver N
	ExtraSubjectEnv  map[string]string
	CPULimit         string // e.g. "1", "4" — number of cores for subject
	MemLimit         string // e.g. "1g", "16g" — memory limit for subject
	// HelperCPULimit / HelperMemLimit, when set, cap every container the
	// harness adds around the subject: generators, receivers, the collector,
	// and Azurite with its init. Empty leaves them unlimited, as before.
	HelperCPULimit  string
	HelperMemLimit  string
	DockerSocketGID string // numeric gid owning /var/run/docker.sock; passed to collector via group_add so a non-root image can still read the socket
	// TLSCertsHost, when non-empty, is the absolute host path holding
	// ca.crt + server.crt/key + client.crt/key for a TLS-enabled run.
	// The harness writes the certs there before `docker compose up`; the
	// path is bind-mounted into the subject and every TLS-using generator
	// at /certs:ro.
	TLSCertsHost string
	// SubjectDataHost, when set, is a host folder that the singular subject service mounts at
	// SubjectDataDst, its data folder (--subject-data); each node of a cluster mounts a folder of
	// its own in it, named after its hostname. A latency case puts the subject's
	// data on a chosen disk this way, and measures that disk before the run.
	SubjectDataHost string
	SubjectDataDst  string
	// VaultTLSHost / VaultSecretsHost / VaultSeeds are the host paths and
	// seed list provisioned by PrepareVault for a `vault:`-enabled case.
	// NewComposeRunner populates them when empty; tests may set them
	// directly to render a compose file without touching the filesystem.
	VaultTLSHost     string
	VaultSecretsHost string
	VaultSeeds       []VaultSeed
	// DatabaseSeedHost is the host path holding the seed SQL provisioned by
	// PrepareDatabase for a `database:`-enabled case. NewComposeRunner
	// populates it when empty; tests may set it directly.
	DatabaseSeedHost string
	// DatabaseCertDir / DatabaseConfHost are provisioned by PrepareDatabaseTLS
	// for a `database.tls: true` case: DatabaseCertDir holds ca.crt +
	// server.crt + server.key, DatabaseConfHost is the engine TLS config file.
	// NewComposeRunner populates them when empty.
	DatabaseCertDir  string
	DatabaseConfHost string
	// KrbHostDir / KerberosInitCmd are provisioned by PrepareKerberos for a
	// `kafka.auth.mechanism: gssapi` case. NewComposeRunner populates them when
	// empty; tests may set them directly to render without touching the KDC.
	KrbHostDir      string
	KerberosInitCmd string
}

// ComposeRunner manages a docker compose lifecycle for one test run.
type ComposeRunner struct {
	// runCtx is cancelled on SIGINT/SIGTERM. Forward-path operations (up,
	// waits) run under it so an interrupt unwinds them; teardown operations
	// (Down/Stop/Kill) deliberately use fresh bounded contexts instead, so
	// cleanup still runs after cancellation. Run-scoped, so storing the ctx
	// on the struct is the accepted exception to "don't put ctx in structs".
	runCtx      context.Context
	cfg         RunConfig
	composeFile string

	// genServices / recvServices cache the compose service names so the
	// runner can stop/inspect them without re-deriving from the case.
	genServices    []string
	genContainers  []string
	recvServices   []string
	recvContainers []string
	// recvHostPorts maps receiver id → host port for the /metrics endpoint.
	recvHostPorts map[string]int
	// renderedAt is the instant the configs were first rendered (their T0).
	renderedAt time.Time
}

// RenderReplicaConfigs renders every cluster node's or replica's config again
// from the case's source, with {{@.Stage@}} set to stage and the T0 of the
// first render, over the file mounted into its container. The director reads
// a changed config on its own, so this changes a running replica set without
// restarting it.
func (r *ComposeRunner) RenderReplicaConfigs(stage int) error {
	return r.RenderReplicaConfigsMoving(stage, "", 0)
}

// RenderReplicaConfigsMoving is RenderReplicaConfigs with {{@.MoveTarget@}}
// set to moveTarget and {{@.MoveDevice@}} set to moveDevice.
func (r *ComposeRunner) RenderReplicaConfigsMoving(stage int, moveTarget string, moveDevice int64) error {
	raw, err := os.ReadFile(r.cfg.ConfigSrcPath)
	if err != nil {
		return err
	}
	tmpl, err := template.New("replica").Delims(harnessTmplLeft, harnessTmplRight).Parse(string(raw))
	if err != nil {
		return fmt.Errorf("parsing replica config template %s: %w", r.cfg.ConfigSrcPath, err)
	}
	for i := 1; i <= r.cfg.TestCase.ReplicaNodes(); i++ {
		// Render in memory and write the file in one call: a director that
		// reads its config while it is written must not find it empty.
		var buf bytes.Buffer
		ctx := configTemplateContext{CPUs: runtime.NumCPU(), NodeID: i, T0: r.renderedAt, Stage: stage, MoveTarget: moveTarget, MoveDevice: moveDevice}
		if err := tmpl.Execute(&buf, ctx); err != nil {
			return fmt.Errorf("rendering replica config %d: %w", i, err)
		}
		if err := os.WriteFile(replicaConfigPath(r.cfg.TmpDir, i), buf.Bytes(), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// Ensure ComposeRunner implements Orchestrator.
var _ Orchestrator = (*ComposeRunner)(nil)

// NewComposeRunner creates a ComposeRunner and writes the compose file.
// ctx should be the run-scoped interrupt context; nil means "never
// interrupted".
func NewComposeRunner(ctx context.Context, cfg RunConfig) (*ComposeRunner, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := os.MkdirAll(cfg.TmpDir, 0o755); err != nil {
		return nil, err
	}

	if cfg.DockerSocketGID == "" {
		cfg.DockerSocketGID = dockerSocketGID()
	}

	// Vault topology prep lives here (not in the runner) so every RunConfig
	// construction site — including the persistence/restart flows — gets it
	// from the single place all of them already pass through.
	if cfg.TestCase.UsesVault() && cfg.VaultTLSHost == "" {
		vp, err := PrepareVault(cfg.TmpDir, cfg.TestCase.Vault)
		if err != nil {
			return nil, fmt.Errorf("preparing vault topology: %w", err)
		}
		cfg.VaultTLSHost, cfg.VaultSecretsHost, cfg.VaultSeeds = vp.TLSDir, vp.SecretsDir, vp.Seeds
	}

	// Database backend topology prep, same pattern as Vault: a `database:`
	// case needs the seed SQL file on disk before the compose file is
	// rendered so database-init can bind-mount it.
	if cfg.TestCase.UsesDatabase() && cfg.DatabaseSeedHost == "" {
		seedPath, err := PrepareDatabase(cfg.TmpDir, cfg.TestCase.Database)
		if err != nil {
			return nil, fmt.Errorf("preparing database topology: %w", err)
		}
		cfg.DatabaseSeedHost = seedPath
	}

	// Database TLS prep: generate a CA + RSA server cert and the engine TLS
	// config so the database container presents a verifiable cert and the
	// subject can trust the CA. Same populate-when-empty pattern.
	if cfg.TestCase.UsesDatabaseTLS() && cfg.DatabaseCertDir == "" {
		engine, ok := config.DatabaseEngines[cfg.TestCase.Database.Engine]
		if !ok {
			return nil, fmt.Errorf("preparing database tls: unknown engine %q", cfg.TestCase.Database.Engine)
		}
		tp, err := PrepareDatabaseTLS(cfg.TmpDir, engine)
		if err != nil {
			return nil, fmt.Errorf("preparing database tls: %w", err)
		}
		cfg.DatabaseCertDir, cfg.DatabaseConfHost = tp.CertDir, tp.ConfPath
	}

	// Kerberos topology prep, same pattern as Vault: a gssapi case needs the
	// KDC bootstrap command + the shared krb5 dir before the compose file is
	// rendered.
	if cfg.TestCase.Kafka != nil && cfg.TestCase.Kafka.UsesGSSAPI() && cfg.KrbHostDir == "" {
		kp, err := PrepareKerberos(cfg.TmpDir, cfg.TestCase.Kafka)
		if err != nil {
			return nil, fmt.Errorf("preparing kerberos topology: %w", err)
		}
		cfg.KrbHostDir, cfg.KerberosInitCmd = kp.Dir, kp.InitCmd
	}

	composeFile := filepath.Join(cfg.TmpDir, "docker-compose.yaml")
	t0 := time.Now().UTC()
	if err := writeComposeAt(composeFile, cfg, t0); err != nil {
		return nil, err
	}

	cr := &ComposeRunner{runCtx: ctx, cfg: cfg, composeFile: composeFile, renderedAt: t0}
	cr.populateServiceNames()
	return cr, nil
}

// populateServiceNames fills in the cached generator/receiver service and
// container names so subsequent operations don't re-walk the case.
func (r *ComposeRunner) populateServiceNames() {
	tc := r.cfg.TestCase
	if tc.MultiGenerator() {
		for _, g := range tc.Generators {
			r.genServices = append(r.genServices, "generator-"+g.ID)
			r.genContainers = append(r.genContainers, "bench-generator-"+g.ID)
		}
	} else if tc.HasGenerator() {
		r.genServices = []string{"generator"}
		r.genContainers = []string{"bench-generator"}
	}
	// else: no generator configured — leave the lists empty so nothing waits
	// on or queries a generator container that the compose never renders.
	r.recvHostPorts = map[string]int{}
	// Verifier cases render no receiver service (the subject's sink is S3), so
	// leave the receiver metadata empty rather than advertising a receiver that
	// doesn't exist — ReceiverMetricsPort(s) must not point at a phantom port.
	if tc.UsesVerifier() {
		return
	}
	if tc.MultiReceiver() {
		for i, rc := range tc.Receivers {
			r.recvServices = append(r.recvServices, "receiver-"+rc.ID)
			r.recvContainers = append(r.recvContainers, "bench-receiver-"+rc.ID)
			r.recvHostPorts[rc.ID] = r.cfg.ReceiverHostPort + i
		}
	} else {
		r.recvServices = []string{"receiver"}
		r.recvContainers = []string{"bench-receiver"}
		r.recvHostPorts["default"] = r.cfg.ReceiverHostPort
	}
}

// dockerSocketGID is defined per-platform (docker_socket_gid_*.go). It returns
// the numeric gid owning /var/run/docker.sock, or "" if it can't be determined
// (e.g. Windows/macOS Docker Desktop). The collector image runs as a hardened
// non-root uid and needs to be in the docker group to read the socket over its
// HTTP API — the value is passed to docker-compose via `group_add`.

// Up starts all services detached.
func (r *ComposeRunner) Up() error {
	removeStaleBenchContainers()
	return r.compose("up", "-d", "--quiet-pull")
}

// removeStaleBenchContainers force-removes leftover bench-* containers from a
// previous run. Container names are fixed (bench-receiver, bench-localstack,
// …), so a teardown that lost the race — or a --no-cleanup debug run — makes
// every subsequent `compose up` fail with a name conflict. Sweeping by name
// prefix right before up keeps back-to-back subject runs from tripping over
// each other's corpses.
func removeStaleBenchContainers() {
	out, err := exec.Command("docker", "ps", "-aq", "--filter", "name=^bench-").Output()
	if err != nil {
		return
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return
	}
	fmt.Printf("  removing %d stale bench container(s)…\n", len(ids))
	args := append([]string{"rm", "-f"}, ids...)
	_ = exec.Command("docker", args...).Run()
}

// UpServices starts only the named compose services.
func (r *ComposeRunner) UpServices(services ...string) error {
	resolved := r.resolveServiceAliases(services)
	args := append([]string{"up", "-d", "--quiet-pull"}, resolved...)
	return r.compose(args...)
}

// RestartServices is UpServices with --no-deps. See the interface for why the
// distinction matters; in short, a plain `up <service>` also restarts an
// already-completed one-shot dependency, and database-init is not idempotent.
func (r *ComposeRunner) RestartServices(services ...string) error {
	resolved := r.resolveServiceAliases(services)
	args := append([]string{"up", "-d", "--quiet-pull", "--no-deps"}, resolved...)
	return r.compose(args...)
}

// RecreateServices replaces the named services with new containers, without
// touching their dependencies. A container platform that replaces a replica
// starts it on an empty disk, which `docker start` of the old container would
// not do: whatever the replica keeps must come back from elsewhere. Compose
// hands a recreated container its old anonymous volumes unless it is told not to,
// so --renew-anon-volumes is what makes that disk empty.
func (r *ComposeRunner) RecreateServices(services ...string) error {
	resolved := r.resolveServiceAliases(services)
	args := append([]string{"up", "-d", "--quiet-pull", "--no-deps", "--force-recreate", "--renew-anon-volumes"}, resolved...)
	return r.compose(args...)
}

// RecreateServiceWithImage sets the service's image in the compose file, in
// place, and replaces the service's container with one from that image. The
// compose file then names the image the service runs now, so any later `up`
// of the service keeps it.
func (r *ComposeRunner) RecreateServiceWithImage(service, image string) error {
	if err := setComposeServiceImage(r.composeFile, service, image); err != nil {
		return err
	}
	return r.RecreateServices(service)
}

// resolveServiceAliases expands the logical names "generator" and "receiver"
// to the concrete plural service names when the case uses the plural form.
// Other names are passed through unchanged. Lets existing callers like
// `UpServices("generator")` keep working even after a case adopts plural
// generators.
func (r *ComposeRunner) resolveServiceAliases(names []string) []string {
	tc := r.cfg.TestCase
	out := make([]string, 0, len(names))
	for _, n := range names {
		switch n {
		case "generator":
			if tc.MultiGenerator() {
				out = append(out, r.genServices...)
				continue
			}
		case "receiver":
			if tc.MultiReceiver() {
				out = append(out, r.recvServices...)
				continue
			}
		}
		out = append(out, n)
	}
	return out
}

// StopServices sends SIGTERM to named services with the given grace timeout
// before SIGKILL. Uses `docker compose stop -t <seconds> <svc>...`.
// Runs on a fresh bounded context (grace + 30s margin) so it still works
// after an interrupt and can't hang on a wedged daemon.
func (r *ComposeRunner) StopServices(timeout time.Duration, services ...string) error {
	secs := max(int(timeout.Seconds()), 0)
	ctx, cancel := context.WithTimeout(context.Background(), timeout+30*time.Second)
	defer cancel()
	resolved := r.resolveServiceAliases(services)
	args := append([]string{"stop", "-t", strconv.Itoa(secs)}, resolved...)
	return r.composeCtx(ctx, args...)
}

// KillServices sends SIGKILL immediately — no grace period, no chance for
// the process to clean up. Mirrors a crash scenario for persistence tests.
// Uses `docker compose kill -s SIGKILL <svc>...`.
func (r *ComposeRunner) KillServices(services ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resolved := r.resolveServiceAliases(services)
	args := append([]string{"kill", "-s", "SIGKILL"}, resolved...)
	return r.composeCtx(ctx, args...)
}

// RemoveServices removes the containers of the services, with their anonymous
// volumes and whatever they wrote to their own filesystem. The next UpServices
// creates new ones, on an empty disk.
func (r *ComposeRunner) RemoveServices(services ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resolved := r.resolveServiceAliases(services)
	args := append([]string{"rm", "--force", "--stop", "--volumes"}, resolved...)
	return r.composeCtx(ctx, args...)
}

// Down stops and removes all containers and anonymous volumes. It is the
// deferred teardown for every flow, so it runs on a fresh bounded context:
// it must proceed after the run context is cancelled by an interrupt, and
// it must not block forever on a wedged daemon.
func (r *ComposeRunner) Down() error {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	return r.composeCtx(ctx, "down", "-v", "--remove-orphans")
}

// WaitForGeneratorExit blocks until ALL generator containers exit or the
// timeout expires. In the singular case there's exactly one; in the plural
// case every generator must finish before the run is considered "send-
// complete". Returns the first non-zero exit code observed (if any).
func (r *ComposeRunner) WaitForGeneratorExit(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	pending := append([]string(nil), r.genContainers...)
	var firstErr error
	for time.Now().Before(deadline) {
		if err := r.runCtx.Err(); err != nil {
			return fmt.Errorf("interrupted while waiting for generator(s): %w", err)
		}
		var still []string
		for _, name := range pending {
			out, err := exec.Command("docker", "inspect", "--format={{.State.Status}}", name).Output()
			if err != nil {
				still = append(still, name)
				continue
			}
			status := strings.TrimSpace(string(out))
			if status == "exited" {
				if cerr := r.checkExitCode(name); cerr != nil && firstErr == nil {
					firstErr = cerr
				}
				continue
			}
			still = append(still, name)
		}
		if len(still) == 0 {
			return firstErr
		}
		pending = still
		select {
		case <-r.runCtx.Done():
			return fmt.Errorf("interrupted while waiting for generator(s): %w", r.runCtx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("generator(s) did not exit within %s (still running: %v)", timeout, pending)
}

// WaitForVerifierExit blocks until the bench-verifier container exits or the
// timeout expires. A non-zero exit is NOT treated as an error here: the
// verifier exits 1 when the correctness verdict fails, which is a legitimate
// test outcome the runner reads from verdict.json — only a timeout (the
// container never finished) is an error.
func (r *ComposeRunner) WaitForVerifierExit(timeout time.Duration) error {
	const name = "bench-verifier"
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out, err := exec.Command("docker", "inspect", "--format={{.State.Status}}", name).Output()
		if err == nil && strings.TrimSpace(string(out)) == "exited" {
			return nil
		}
		select {
		case <-r.runCtx.Done():
			return fmt.Errorf("interrupted while waiting for verifier: %w", r.runCtx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("verifier did not exit within %s", timeout)
}

func (r *ComposeRunner) checkExitCode(container string) error {
	out, err := exec.Command("docker", "inspect", "--format={{.State.ExitCode}}", container).Output()
	if err != nil {
		return nil
	}
	code := strings.TrimSpace(string(out))
	if code != "0" {
		logs, _ := exec.Command("docker", "logs", "--tail", "50", container).CombinedOutput()
		return fmt.Errorf("%s exited with code %s:\n%s", container, code, string(logs))
	}
	return nil
}

// Logs returns the last N lines of logs for a compose service.
func (r *ComposeRunner) Logs(service string, lines int) string {
	out, err := exec.Command("docker", "compose", "-f", r.composeFile,
		"logs", "--tail", fmt.Sprintf("%d", lines), "--no-color", service).CombinedOutput()
	if err != nil {
		return fmt.Sprintf("(could not get logs: %v)", err)
	}
	return string(out)
}

// StopCollector sends SIGTERM to the collector container and waits for it to
// exit. The collector fsyncs each CSV row as it samples, so callers copy the
// CSV first (while the collector still runs) and stop it after — see the
// teardown order in runner.Run. Bounded so it works after an interrupt and
// can't hang on a wedged daemon.
func (r *ComposeRunner) StopCollector() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// docker stop sends SIGTERM and waits up to 10s for graceful exit.
	out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "10", "bench-collector").CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker stop bench-collector: %w\n%s", err, out)
	}
	return nil
}

// CopyMetricsCSV copies the metrics CSV from the (still running) collector
// container to dst. Safe before StopCollector because the collector fsyncs
// every row as it writes it.
func (r *ComposeRunner) CopyMetricsCSV(dst string) error {
	src := "bench-collector:/results/metrics.csv"
	out, err := exec.Command("docker", "cp", src, dst).CombinedOutput()
	if err == nil {
		return nil
	}
	// Enrich the error when the collector crashed before writing — otherwise
	// the user just sees "Could not find the file" with no clue why.
	stateOut, _ := exec.Command("docker", "inspect",
		"--format={{.State.Status}}|{{.State.ExitCode}}|{{.State.Error}}",
		"bench-collector").Output()
	state := strings.TrimSpace(string(stateOut))
	if state != "" && !strings.HasPrefix(state, "running|") {
		logs, _ := exec.Command("docker", "logs", "--tail", "30", "bench-collector").CombinedOutput()
		return fmt.Errorf("docker cp %s → %s: %w\ncollector state: %s\ncollector logs:\n%s\ndocker cp stderr:\n%s",
			src, dst, err, state, string(logs), out)
	}
	return fmt.Errorf("docker cp %s → %s: %w\n%s", src, dst, err, out)
}

// SubjectContainer returns the container name used for the subject.
func (r *ComposeRunner) SubjectContainer() string {
	return "bench-subject-" + r.cfg.Subject.Name
}

// ReceiverMetricsPort returns the host port where the receiver's /metrics
// endpoint is exposed. In the multi-receiver case this returns the first
// receiver's port — call ReceiverMetricsPorts() instead when each receiver
// is queried individually.
func (r *ComposeRunner) ReceiverMetricsPort() (int, func(), error) {
	return r.cfg.ReceiverHostPort, func() {}, nil
}

// ReceiverMetricsPorts returns the per-receiver host port map (id → port).
// For singular-receiver cases the map has one entry under id "default".
func (r *ComposeRunner) ReceiverMetricsPorts() map[string]int {
	out := make(map[string]int, len(r.recvHostPorts))
	maps.Copy(out, r.recvHostPorts)
	return out
}

// GeneratorContainers returns the names of all generator containers used
// for this run (one in singular mode, N in plural mode). Used by the
// runner when it needs to read each generator's stdout.
func (r *ComposeRunner) GeneratorContainers() []string {
	return append([]string(nil), r.genContainers...)
}

// GeneratorStdout returns the stdout of the (singular) generator container.
// In plural-generator mode this returns the concatenation of every
// generator's stdout, separated by newlines, so callers that aggregate by
// summing fields across JSON objects still get every blob.
func (r *ComposeRunner) GeneratorStdout() string {
	if len(r.genContainers) == 1 {
		out, _ := exec.Command("docker", "logs", r.genContainers[0]).Output()
		return string(out)
	}
	var b strings.Builder
	for _, c := range r.genContainers {
		out, _ := exec.Command("docker", "logs", c).Output()
		b.Write(out)
		b.WriteString("\n")
	}
	return b.String()
}

// compose runs a docker compose subcommand under the run context: the first
// interrupt cancels it. Teardown paths must use composeCtx with a fresh
// bounded context instead, so cleanup still runs after cancellation.
func (r *ComposeRunner) compose(args ...string) error {
	return r.composeCtx(r.runCtx, args...)
}

func (r *ComposeRunner) composeCtx(ctx context.Context, args ...string) error {
	cmdArgs := append([]string{"compose", "-f", r.composeFile}, args...)
	cmd := exec.CommandContext(ctx, "docker", cmdArgs...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// generatorTpl is the per-generator template data when the case uses the
// plural `generators:` form.
type generatorTpl struct {
	ID            string
	Mode          string
	Target        string
	Rate          int
	TotalLines    int64
	LineSize      int
	Format        string
	Connections   int
	ConnOffset    int
	Env           map[string]string
	TLSEnabled    bool
	TLSCert       string
	TLSKey        string
	TLSCA         string
	TLSInsecure   string
	TLSMinVersion string
	// Sample-file replay (see GeneratorConfig.SampleFile). SampleFileHost is
	// the host path bind-mounted read-only at SampleFileDst; SampleFile is the
	// in-container path passed via GENERATOR_SAMPLE_FILE. Each plural generator
	// is its own container, so SampleFileDst can be the same path across them.
	SampleFile       string
	SampleFileHost   string
	SampleFileDst    string
	RewriteTimestamp bool
}

// receiverTpl is the per-receiver template data when the case uses the
// plural `receivers:` form.
type receiverTpl struct {
	ID       string
	Mode     string
	Listen   string
	HostPort int
	Env      map[string]string
	// AWSDep/AzureDep/MinioDep gate a depends_on on the emulator services —
	// set for cloud-polling receiver modes only, so listening receivers
	// start immediately as before.
	AWSDep   bool
	AzureDep bool
	MinioDep bool
}

// endpointTpl is the per-endpoint template data for the auxiliary containers
// declared via a case's `endpoints:` list.
type endpointTpl struct {
	Name    string
	Image   string
	Env     map[string]string
	Command string // pre-formatted YAML list, empty = use the image's default
	// MountsSharedDir mounts the shared directory of a cluster scenario.
	MountsSharedDir bool
	// Mounts are the endpoint's entries in the case's mounts: block.
	Mounts []bindMount
	// Healthcheck (optional): when HasHealthcheck is set, the endpoint gets a
	// compose healthcheck and the subject gates on it (service_healthy).
	HasHealthcheck bool
	HCTest         string
	HCInterval     string
	HCTimeout      string
	HCRetries      int
	HCStartPeriod  string
}

// clusterNode is one director node service in a director_cluster_correctness run.
// Container is the docker container name (bench-subject-<name>-N), Hostname is its
// in-network DNS name (subject-N, which the cluster config's peer addresses point
// at), and ConfigSrc is the host path to that node's rendered config.
type clusterNode struct {
	ID        int
	Container string
	Hostname  string
	ConfigSrc string
	// Standby marks a node that is rendered but not started with the others:
	// a standby replica of a shared-state case (shared_state.standby), or a
	// spare node of a scenario case (cluster.scenario.spare_nodes). It carries
	// a compose profile, so `up` leaves it out until a scale-out action or a
	// scale_to step names it.
	Standby bool
	// DiskPath and DiskSizeBytes give the node a disk of its own: a
	// size-limited tmpfs at DiskPath (cluster.scenario.node_disk).
	DiskPath      string
	DiskSizeBytes int64
	// DataHost is the node's own folder under the run's subject data folder (--subject-data),
	// which it mounts as its data folder, or empty.
	DataHost string
	// Image is the image the node starts on when it is not the image under
	// test (cluster.scenario.start_image). Empty means the image under test.
	Image string
	// Volume names a Docker volume of the node's own, mounted at VolumePath
	// (cluster.scenario.node_volume). It outlives the node's container.
	Volume     string
	VolumePath string
}

// NodeVolumeName is the compose name of node n's volume
// (cluster.scenario.node_volume).
func NodeVolumeName(n int) string {
	return fmt.Sprintf("node-%d-data", n)
}

// nodeDependency is one depends_on entry of every cluster node service.
type nodeDependency struct {
	Service   string
	Condition string
}

type composeVars struct {
	SubjectImage      string
	SubjectContainer  string
	ConfigSrc         string
	ConfigDst         string
	ConfigMountOpts   string // ":ro" or ""
	TmpDir            string
	SubjectCmd        string
	SubjectEntrypoint string
	SubjectUser       string
	SubjectCertDir    string
	SubjectVaultDir   string
	// CaseCertsHost, when set, is the host path to a case's `configs/certs/`
	// directory. The harness mounts it read-only at /opt/vmetric/certs in the
	// subject so a case can ship its OWN cert material (PEM cert/key, a PFX
	// bundle, CA) for the director to load via proxy_tls.cert_name/key_name/
	// pfx_name/ca_name = "certs/<file>". Empty (no configs/certs/ dir) → no mount,
	// so existing single-file-config cases are unaffected.
	CaseCertsHost string
	// Subjects, when non-empty, replaces the single subject service with one
	// service per director cluster node (director_cluster_correctness). Each entry
	// carries that node's container name, hostname, and rendered config path; the
	// template ranges over them instead of emitting the singular subject block.
	// Shared fields (.SubjectImage, .SubjectEntrypoint, .SubjectCmd, .ConfigDst,
	// .CaseCertsHost, .TmpDir) are referenced via $ inside the range.
	Subjects []clusterNode
	// CollectorTargets is the comma-separated container list the collector
	// samples: the singular subject container normally, every cluster node
	// container for cluster cases.
	CollectorTargets  string
	SubjectEnv        map[string]string
	HasResourceLimits bool
	CPULimit          string
	MemLimit          string
	// HelperCPULimit / HelperMemLimit cap the harness's own containers
	// (generators, receivers, collector, Azurite and its init) when set. Empty
	// renders no limit, as before.
	HelperCPULimit string
	HelperMemLimit string
	// AzuriteAccounts is Azurite's AZURITE_ACCOUNTS value when the case gives
	// Azurite accounts of its own (azure.accounts), else empty.
	AzuriteAccounts string
	UseSharedData   bool
	DeferReceiver   bool

	// SubjectDiskPath / SubjectDiskSizeBytes render a size-limited tmpfs
	// mount inside the singular subject service (case subject_disk block) —
	// a small dedicated "disk" for disk-full / disk-backpressure cases.
	// Size is pre-parsed to bytes so the compose file carries an
	// unambiguous integer. Empty path emits nothing.
	SubjectDiskPath      string
	SubjectDiskSizeBytes int64

	// SubjectDataHost / SubjectDataDst bind-mount a host folder as the singular subject's data
	// folder (RunConfig.SubjectDataHost). Empty host emits nothing.
	SubjectDataHost string
	SubjectDataDst  string

	// BenchSubnet, when set, pins the bench bridge network's IPAM subnet (instead
	// of letting Docker auto-assign one) so a cluster_ip_failover case can bind a
	// known virtual IP that won't collide with a container's assigned address.
	BenchSubnet string
	// NodesNeedNetAdmin grants the cluster node containers NET_ADMIN so the elected
	// director leader can add the virtual IP to its interface (cluster_ip_failover).
	NodesNeedNetAdmin bool
	// NodesPrivileged runs the cluster node containers privileged, so that
	// their image can mount a FUSE file system (cluster.scenario.node_privileged).
	NodesPrivileged bool

	// Cluster scenario topology (cluster_scenario_compose.go). NodeDependsOn
	// orders every node after the services it needs at start (the witness
	// store, Toxiproxy). WitnessDirMount mounts a shared witness volume there
	// and adds witness-init. NodeArgsEntrypoint replaces each node's
	// entrypoint with the one-start-arguments wrapper. GenDeferred keeps the
	// generator out of the initial `up` (profile "load").
	NodeDependsOn   []nodeDependency
	WitnessDirMount string
	// SharedDirMount mounts one volume at this path on every node and on each
	// endpoint that asks for it (cluster.scenario.shared_dir).
	SharedDirMount string
	// ShareServer, when set, serves the witness-dir volume from a Samba
	// ("smb") or an NFS ("nfs") server, the share-server service at
	// ShareServerIP, instead of keeping it on the host's disk
	// (sharedstate_compose.go). The volume then needs no witness-init.
	ShareServer         string
	ShareServerImage    string
	ShareServerIP       string
	NodeArgsEntrypoint  string
	GenDeferred         bool
	ToxiproxyEnabled    bool
	ToxiproxyImage      string
	ToxiproxyConfigHost string
	ToxiproxyHostPort   int

	// EmitGenerator gates the singular `generator:` service. False when the
	// case configures no generator (data is driven by the subject/endpoints),
	// so the template renders no generator at all.
	EmitGenerator    bool
	GeneratorImage   string
	ReceiverImage    string
	CollectorImage   string
	ReceiverHostPort int
	GenMode          string
	GenTarget        string
	GenRate          int
	GenDuration      string
	GenLineSize      int
	GenFormat        string
	GenWarmup        string
	GenSequenced     string
	GenConnections   int
	GenReconnect     bool
	GenTotalLines    int64
	GenEnv           map[string]string
	GenRotateMode    string
	GenRotateAt      string
	GenRotateQuiesce string
	GenRotateSuffix  string
	GenTLSEnabled    bool
	GenTLSCert       string
	GenTLSKey        string
	GenTLSCA         string
	GenTLSInsecure   string
	GenTLSMinVersion string

	// Sample-file replay (singular generator only). GenSampleFileHost is the
	// host path bind-mounted read-only at GenSampleFileDst; GenSampleFile is
	// the in-container path handed to the generator via GENERATOR_SAMPLE_FILE.
	GenSampleFile       string
	GenSampleFileHost   string
	GenSampleFileDst    string
	GenRewriteTimestamp bool

	// Kafka (Redpanda) topology. KafkaEnabled gates the redpanda + redpanda-init
	// services and the generator/subject depends_on wiring. GenKafkaBatch is the
	// singular generator's records-per-message packing.
	KafkaEnabled    bool
	KafkaImage      string
	KafkaTopic      string
	KafkaPartitions int
	KafkaMemory     string
	KafkaSMP        int
	GenKafkaBatch   int

	// Kafka broker auth (a case's `kafka.auth` block). KafkaAuthEnabled gates
	// the SASL/TLS broker flags, the user bootstrap in redpanda-init, the
	// broker /certs mount, and the generator SASL/TLS env. KafkaSASLMechanism
	// is "" for the mTLS-only case. KafkaAuthMethod is the per-listener
	// authentication_method ("sasl" or "mtls_identity").
	KafkaAuthEnabled       bool
	KafkaSASLEnabled       bool
	KafkaSASLMechanism     string // plain | scram-sha-256 | scram-sha-512
	KafkaTLSEnabled        bool
	KafkaRequireClientAuth bool
	KafkaAuthMethod        string // sasl | mtls_identity
	KafkaSASLUser          string
	KafkaSASLPassword      string

	// Kafka Kerberos/GSSAPI (a case's `kafka.auth.mechanism: gssapi`). When
	// enabled the orchestrator renders an Apache Kafka (KRaft) broker + a KDC +
	// kafka-init INSTEAD of Redpanda. KrbHostDir holds the KDC-generated krb5
	// material (krb5.conf + keytabs), mounted into the kdc (rw), broker, and
	// subject (ro). KerberosInitCmd is the KDC bootstrap shell line.
	KafkaGSSAPIEnabled  bool
	KerberosRealm       string
	KerberosServiceName string
	KDCImage            string
	KrbHostDir          string
	KerberosInitCmd     string
	KafkaClusterID      string
	// KafkaBootstrapMechanism is the SCRAM mechanism redpanda-init creates the
	// user under: SCRAM-SHA-512 for the scram-sha-512 case, SCRAM-SHA-256
	// otherwise (SASL/PLAIN authenticates against a SCRAM-SHA-256 credential).
	// A Redpanda user can only be created once, so we pick the single mechanism
	// the case actually uses.
	KafkaBootstrapMechanism string

	// PipelineBroker (a case's `pipeline_broker` block): a dedicated Redpanda
	// ("pipeline-broker") for the SUBJECT's internal pipeline bus, separate from
	// the `kafka:` broker (different hostname + port). The subject depends_on it
	// being healthy before starting.
	PipelineBrokerEnabled        bool
	PipelineBrokerImage          string
	PipelineBrokerMemory         string
	PipelineBrokerSMP            int
	PipelineBrokerPort           int
	PipelineBrokerAutoCreate     bool
	PipelineBrokerHasTopics      bool
	PipelineBrokerTopicCreateCmd string

	// Vault topology. VaultEnabled gates the vault + vault-init services,
	// the subject's vault-init depends_on, and the /vault-tls subject mount.
	// VaultInitCmd is the pre-built one-shot seeding shell line: mount and
	// paths are charset-validated at case load, and the secret values live
	// in the mounted JSON files, never in this string.
	VaultEnabled     bool
	VaultImage       string
	VaultToken       string
	VaultTLSHost     string
	VaultSecretsHost string
	VaultInitCmd     string

	// Database backend topology. DatabaseEnabled gates the database +
	// database-init services and the subject's database-init depends_on.
	// DatabaseEnv/DatabaseHealthCmd/DatabaseInitCmd are entirely built by
	// the selected config.DatabaseEngine — this file has no engine-specific
	// knowledge.
	DatabaseEnabled   bool
	DatabaseImage     string
	DatabaseEnv       map[string]string
	DatabaseHealthCmd string
	DatabaseInitCmd   string
	DatabaseSeedHost  string

	// DatabaseCommand, when non-empty, overrides the database container's
	// entrypoint with `/bin/sh -c <DatabaseCommand>` (engine BuildTLSCommand).
	// Empty for engines that use their image defaults (mssql/mysql).
	DatabaseCommand string

	// Database TLS (gated by DatabaseTLSEnabled). *Host are host paths bind-
	// mounted into the database container at the engine's *Path targets;
	// DatabaseCAHost is the CA mounted into the subject so a device can verify.
	DatabaseTLSEnabled     bool
	DatabaseServerCertHost string
	DatabaseServerKeyHost  string
	DatabaseConfHost       string
	DatabaseServerCertPath string
	DatabaseServerKeyPath  string
	DatabaseConfPath       string
	DatabaseCAHost         string

	RecvMode               string
	RecvListen             string
	RecvEnv                map[string]string
	RecvAWSDep             bool
	RecvAzureDep           bool
	RecvMinioDep           bool
	RecvValidateDedup      string
	RecvValidateContent    string
	RecvExpectedLines      int64
	RecvRequiredSubstring  string
	RecvForbiddenSubstring string
	RecvValidateJSON       bool
	RecvRecordArrival      bool
	DockerSocketGID        string

	// Verifier (a case's `verifier:` block): a one-shot DuckDB container under
	// the compose profile "verify", so the initial Up() skips it. The runner
	// starts it via UpServices("verifier") after the generator exits, it reads
	// the subject's columnar objects from the S3 emulator via httpfs, and emits
	// /results/verdict.json. When enabled the singular receiver is not rendered.
	VerifierEnabled bool
	VerifierImage   string
	VerifierBucket  string
	VerifierPrefix  string
	// VerifierLocalDir is set (instead of VerifierBucket) for the local-file
	// verifier path: the verifier mounts the shared /data volume and reads the
	// subject's file target output directly, with no S3 emulator.
	VerifierLocalDir     string
	VerifierFormat       string
	VerifierExpected     int64
	VerifierAllowOverDel string
	VerifierQuietWindow  string
	VerifierTimeout      string
	VerifierMsgField     string
	VerifierNullFields   string
	VerifierEnv          map[string]string

	// Cloud emulator topology (a case's `aws:` / `azure:` blocks).
	// AWSInitHost is the host path of the rendered LocalStack init script,
	// bind-mounted into the emulator's ready.d hook directory.
	AWSEnabled  bool
	AWSImage    string
	AWSServices string
	AWSRegion   string
	AWSInitHost string
	// AWSKinesisEngine is the case's aws.kinesis_engine, empty for LocalStack's
	// default.
	AWSKinesisEngine string
	// AWSHealthRetries is the LocalStack healthcheck retry count: the base
	// budget plus one retry per healthcheck interval of seed_objects delay,
	// so a delayed seed group cannot trip the "unhealthy" gate.
	AWSHealthRetries    int
	AzureEnabled        bool
	AzureImage          string
	AzureConnString     string
	AzureInitContainers string

	// MinIO emulator topology (a case's `minio:` block). MinIO is
	// S3-compatible, so it reuses the s3 generator/receiver modes and the
	// AWS_* env injected into containers; only endpoint and creds differ.
	MinioEnabled      bool
	MinioImage        string
	MinioEndpoint     string
	MinioInitBuckets  string
	MinioRootUser     string
	MinioRootPassword string

	// Plural mode: when these slices are non-empty, the template emits
	// generator-<id> / receiver-<id> services and skips the singular block.
	Generators []generatorTpl
	Receivers  []receiverTpl

	// Endpoints are auxiliary containers (a case's `endpoints:` list) emitted
	// as their own services after the collector.
	Endpoints []endpointTpl

	// HealthcheckEndpoints lists the names of endpoints that declared a
	// healthcheck; the subject gates on each (depends_on … service_healthy) so
	// it never starts before those auxiliary servers accept connections.
	HealthcheckEndpoints    []string
	HasHealthcheckEndpoints bool

	// Agent is the optional external agent container (a case's `agent:` block).
	// When AgentEnabled is true the template renders an `agent:` service with
	// depends_on: subject (service_started) so the director's WebSocket + HTTP
	// endpoints are bound before the agent dials in.
	AgentEnabled          bool
	AgentImage            string
	AgentCommand          string
	AgentEnv              map[string]string
	AgentMountsSharedData bool
	AgentMounts           []bindMount

	// SubjectMounts are the subject's entries in the case's mounts: block,
	// rendered on the singular subject and on every cluster node or replica.
	SubjectMounts []bindMount

	// TLSCertsHost is the host directory holding the auto-generated cert
	// material for TLS-enabled runs. Empty when no generator opts into
	// TLS; non-empty triggers the /certs bind mount on subject and
	// generators.
	TLSCertsHost string
}

// bindMount is one entry of a case's mounts: block, ready for the compose
// template. Source and Target are already quoted YAML strings, so that a path
// with a space, a colon (a Windows drive) or a quote stays one value, and a
// "$" in Source is doubled so compose doesn't read it as a variable.
type bindMount struct {
	Source   string
	Target   string
	ReadOnly bool
}

// bindMounts turns one container's resolved mounts into template data.
func bindMounts(mounts []config.ResolvedMount) []bindMount {
	if len(mounts) == 0 {
		return nil
	}
	out := make([]bindMount, len(mounts))
	for i, m := range mounts {
		out[i] = bindMount{
			Source:   fmt.Sprintf("%q", strings.ReplaceAll(filepath.ToSlash(m.Source), "$", "$$")),
			Target:   fmt.Sprintf("%q", strings.ReplaceAll(m.Target, "$", "$$")),
			ReadOnly: !m.Writable,
		}
	}
	return out
}

// resolveSampleHost resolves a generator's case-relative sample_file to the
// host path bind-mounted into the generator container, returning the
// forward-slashed host path and the in-container destination. It fails fast
// rather than silently skipping the mount: a missing case directory or a
// missing/non-regular file would otherwise leave GENERATOR_SAMPLE_FILE
// pointing at a path that was never mounted, so compose rendering must not
// proceed with an unresolved sample_file. sample_file is validated to be a
// safe case-relative path at config load time (see config.validateSampleFile).
func resolveSampleHost(caseDir, sampleFile string) (host, dst string, err error) {
	if caseDir == "" {
		return "", "", fmt.Errorf("sample_file %q set but case directory is empty", sampleFile)
	}
	hostPath := filepath.Join(caseDir, sampleFile)
	info, statErr := os.Stat(hostPath)
	if statErr != nil {
		return "", "", fmt.Errorf("sample_file %q: %w", sampleFile, statErr)
	}
	if !info.Mode().IsRegular() {
		return "", "", fmt.Errorf("sample_file %q is not a regular file", hostPath)
	}
	return filepath.ToSlash(hostPath), "/input/" + filepath.Base(sampleFile), nil
}

func writeCompose(path string, cfg RunConfig) error {
	return writeComposeAt(path, cfg, time.Now().UTC())
}

// replicaConfigPath is where a cluster node's or a replica's rendered config
// lives, bind-mounted into its container.
func replicaConfigPath(tmpDir string, n int) string {
	return filepath.Join(tmpDir, fmt.Sprintf("cluster-node-%d.yml", n))
}

// writeComposeAt writes the compose file, with t0 as the render instant.
func writeComposeAt(path string, cfg RunConfig, t0 time.Time) error {
	tc := cfg.TestCase
	s := cfg.Subject
	// The runner resolves a case's mounts before it starts any container. A
	// path that skipped it would start the containers without them.
	if len(tc.Mounts) > 0 && tc.RunMounts == nil {
		return fmt.Errorf("case %q: its mounts were not resolved for this run", tc.Name)
	}
	// One render instant shared by the subject config (T0Plus) and the
	// LocalStack init script ($TODAY) so both anchor to the same clock.

	// Render the subject config as a template (opt-in via {{@...@}}) so it can
	// adapt to the host's CPU count or anchor timestamps to the run start.
	renderedConfigSrc, err := renderSubjectConfig(cfg.ConfigSrcPath, cfg.TmpDir, configTemplateContext{
		CPUs:  runtime.NumCPU(),
		T0:    t0,
		Stage: 1,
	})
	if err != nil {
		return err
	}

	// Docker Compose on Windows needs forward slashes in volume paths;
	// backslashes are interpreted as YAML escape sequences inside quoted strings.
	configSrc := filepath.ToSlash(renderedConfigSrc)
	tmpDir := filepath.ToSlash(cfg.TmpDir)

	subjectContainer := "bench-subject-" + s.Name

	// Cluster and shared-state cases: render the subject config once per node
	// (NodeID 1..N injected via {{@.NodeID@}}) and emit one subject service per
	// node. The template ranges over vars.Subjects instead of the singular
	// subject block, so other cases are unaffected (Subjects stays empty). The
	// replicas of a shared state run one config, so theirs carries no NodeID
	// unless a case wants one replica to differ (a wrong key, say).
	var clusterNodes []clusterNode
	// A scenario case's spare nodes render after the regular ones, with a
	// node list that already counts them: they join a cluster that a
	// scale_to step has grown to include them. Like a standby replica, they
	// start only when a step names them.
	regular := tc.ReplicaNodes()
	spare := 0
	if tc.Cluster != nil && tc.Cluster.Scenario != nil {
		spare = tc.Cluster.Scenario.SpareNodes
	}
	for i := 1; i <= regular+spare; i++ {
		nodeOut := replicaConfigPath(cfg.TmpDir, i)
		ctx := configTemplateContext{CPUs: runtime.NumCPU(), NodeID: i, T0: t0, Stage: 1}
		if tc.Cluster != nil && tc.Cluster.Nodes > 0 {
			ctx.ClusterNodeIDs = nodeIDs(max(tc.Cluster.Nodes, i))
		}
		if err := renderConfigToFile(cfg.ConfigSrcPath, nodeOut, ctx); err != nil {
			return err
		}
		node := clusterNode{
			ID:        i,
			Container: fmt.Sprintf("bench-subject-%s-%d", s.Name, i),
			Hostname:  fmt.Sprintf("subject-%d", i),
			ConfigSrc: filepath.ToSlash(nodeOut),
			Standby:   tc.StandbyReplica(i) || i > regular,
		}
		if tc.Cluster != nil && tc.Cluster.Scenario != nil && tc.Cluster.Scenario.NodeDisk.HasNode(i) {
			disk := tc.Cluster.Scenario.NodeDisk
			size, err := config.ParseByteSize(disk.Size)
			if err != nil {
				return fmt.Errorf("cluster.scenario.node_disk.size %q: %w", disk.Size, err)
			}
			node.DiskPath, node.DiskSizeBytes = disk.Path, size
		}
		if tc.Cluster != nil && tc.Cluster.Scenario != nil {
			sc := tc.Cluster.Scenario
			node.Image = sc.StartImage
			if sc.NodeVolume != "" {
				node.Volume, node.VolumePath = NodeVolumeName(i), sc.NodeVolume
			}
		}
		// A node with a size-limited disk or a volume of its own at its data
		// folder keeps it: two mounts at one path would fail the compose file
		if cfg.SubjectDataHost != "" && node.DiskPath != cfg.SubjectDataDst && node.VolumePath != cfg.SubjectDataDst {
			dir := filepath.Join(cfg.SubjectDataHost, node.Hostname)
			// The node runs as a user of its own, and must write there
			if err := os.MkdirAll(dir, 0o777); err != nil {
				return fmt.Errorf("--subject-data: %w", err)
			}
			if err := os.Chmod(dir, 0o777); err != nil {
				return fmt.Errorf("--subject-data: %w", err)
			}
			node.DataHost = filepath.ToSlash(dir)
		}
		clusterNodes = append(clusterNodes, node)
	}

	// The collector samples targets by container name. Cluster cases have no
	// singular subject container — point the collector at every node so each
	// CSV row carries the whole cluster's footprint (the collector sums the
	// comma-separated targets per tick).
	collectorTargets := subjectContainer
	if len(clusterNodes) > 0 {
		names := make([]string, len(clusterNodes))
		for i, n := range clusterNodes {
			names[i] = n.Container
		}
		collectorTargets = strings.Join(names, ",")
	}

	// cluster_ip_failover: pin the bench subnet (so the configured virtual IP is in
	// range and won't collide with an auto-assigned container address) and grant the
	// node containers NET_ADMIN (so the elected leader can add the IP to its iface).
	// The director image runs as a non-root user, for whom an added capability is
	// not in the effective set, so `ip addr add` returns EPERM — run the node as
	// root (compose-level, not an image change) so the cap is effective.
	const clusterBenchSubnet = "172.30.0.0/16"
	var benchSubnet string
	nodesNeedNetAdmin := false
	subjectUser := s.User
	if tc.Cluster != nil && tc.Cluster.IP != "" {
		benchSubnet = clusterBenchSubnet
		nodesNeedNetAdmin = true
		// VIP bind (`ip addr add`) needs an effective NET_ADMIN, which only root
		// has — force root for the cluster-IP path regardless of any subject-defined
		// user, else the bind fails with EPERM.
		subjectUser = "0:0"
	}
	// Only root can mount a FUSE file system, so a privileged node starts as
	// root. Its image's entrypoint drops root before it starts the director.
	nodesPrivileged := tc.Cluster != nil && tc.Cluster.Scenario != nil && tc.Cluster.Scenario.NodePrivileged
	if nodesPrivileged {
		subjectUser = "0:0"
	}

	// Cloud emulator env. Injected into the subject whenever the case
	// declares an emulator (subject configs interpolate these), and into
	// generators/receivers per-mode below. Values are public emulator
	// constants — never real credentials.
	var awsEnv, minioEnv, azureEnv map[string]string
	if tc.UsesAWS() {
		awsEnv = map[string]string{
			"AWS_ACCESS_KEY_ID":     config.AWSEmulatorAccessKey,
			"AWS_SECRET_ACCESS_KEY": config.AWSEmulatorSecretKey,
			"AWS_REGION":            tc.AWS.RegionOrDefault(),
			"AWS_DEFAULT_REGION":    tc.AWS.RegionOrDefault(),
			"AWS_ENDPOINT_URL":      tc.AWS.EndpointURL(),
			// Kill IMDS credential probing: no SDK in any container can
			// stall on or fall back to real AWS.
			"AWS_EC2_METADATA_DISABLED": "true",
		}
	}
	if tc.UsesMinio() {
		// MinIO speaks S3, so containers reach it through the same AWS_*
		// vars the S3 SDK reads — only the endpoint and credentials differ.
		minioEnv = map[string]string{
			"AWS_ACCESS_KEY_ID":         config.MinioRootUser,
			"AWS_SECRET_ACCESS_KEY":     config.MinioRootPassword,
			"AWS_REGION":                "us-east-1",
			"AWS_DEFAULT_REGION":        "us-east-1",
			"AWS_ENDPOINT_URL":          tc.Minio.EndpointURL(),
			"AWS_EC2_METADATA_DISABLED": "true",
		}
	}
	if tc.UsesAzure() {
		azureEnv = map[string]string{
			"AZURE_STORAGE_CONNECTION_STRING": tc.Azure.ConnectionString(),
		}
	}

	// Merge subject default env + cloud env + extra env from configuration.
	// Cloud env merges before ExtraSubjectEnv so a configuration can override.
	env := map[string]string{}
	maps.Copy(env, s.Env)
	maps.Copy(env, awsEnv)
	maps.Copy(env, minioEnv)
	maps.Copy(env, azureEnv)
	maps.Copy(env, cfg.ExtraSubjectEnv)

	warmup := tc.WarmupOrDefault(10 * time.Second).String()
	duration := tc.DurationOrDefault(2 * time.Minute).String()

	// File-based tests need a shared volume between generator and subject.
	useSharedData := tc.Generator.Mode == "file"
	if tc.MultiGenerator() {
		// In plural mode `tc.Generator` is unused; scan the list.
		for _, g := range tc.Generators {
			if g.Mode == "file" {
				useSharedData = true
				break
			}
		}
	}
	// The local-file verifier reads the subject's columnar output off the shared
	// /data volume, so the subject (whose `file` target writes there) needs it
	// mounted too.
	if tc.UsesVerifier() && tc.Verifier.IsLocal() {
		useSharedData = true
	}

	// Case-provided cert material: if the case ships a `configs/certs/` dir next
	// to its config file, mount it read-only at the subject's cert root so the
	// director can load case certs/keys/PFX by path (proxy_tls.cert_name =
	// "certs/<file>"). Gated on the dir existing, so other cases are unchanged.
	var caseCertsHost string
	if cfg.ConfigSrcPath != "" {
		if certsDir := filepath.Join(filepath.Dir(cfg.ConfigSrcPath), "certs"); certsDir != "" {
			if info, err := os.Stat(certsDir); err == nil && info.IsDir() {
				caseCertsHost = filepath.ToSlash(certsDir)
			}
		}
	}

	// When config source is a directory but ConfigPath points to a file,
	// mount to the parent directory so all files in the config dir are available.
	configDst := s.ConfigPath
	configIsDir := false
	if info, err := os.Stat(cfg.ConfigSrcPath); err == nil && info.IsDir() {
		configIsDir = true
		if ext := filepath.Ext(configDst); ext != "" {
			configDst = filepath.ToSlash(filepath.Dir(configDst))
		}
	}

	// For logstash with directory config, mount to config dir
	// (logstash.yml in that dir sets path.config to find the pipeline)
	if s.Name == "logstash" && configIsDir {
		configDst = "/usr/share/logstash/config"
	}

	// Verifier-based correctness cases (e.g. S3 Avro/Parquet) assert a unique
	// msg per source record. The generator's default json path reuses one
	// pre-generated templateLine for every record, which that assertion can
	// never satisfy — so enable sequenced (unique-per-record) generation for
	// verifier cases too, the same way receiver dedup/content checks do.
	//
	// TracksUniqueLines also needs it: a unique-set verdict over a generator
	// source is meaningless unless the generator varies the payload per record,
	// and sequenced mode is the only mechanism that does. It is gated to
	// format: json there, whose encoder keeps the CONN=/SEQ= token inside a
	// well-formed envelope.
	sequenced := boolStr(tc.Correctness.ValidateDedup || tc.Correctness.ValidateContent ||
		tc.UsesVerifier() || tc.TracksUniqueLines())

	// Receiver-side unique/duplicate accounting. The mid-delivery drivers verify
	// "no loss" over a crash, and raw received lines cannot express that: a
	// crash re-delivers heavily, so duplicates mask the rows actually lost
	// (measured: 1,440 duplicates against a 600-row expectation hid a 10-row
	// loss). The verdict runs over UniqueLines, which the receiver only tracks
	// when told to.
	//
	// Same predicate the runner uses to pick the verdict basis — see
	// config.TestCase.TracksUniqueLines. Deriving it separately here is how the
	// two drift apart.
	trackUnique := tc.TracksUniqueLines()
	tlsCertsHost := filepath.ToSlash(cfg.TLSCertsHost)

	// Fleet/managed subjects that receive a platform-delivered operational
	// config (fleet.deliver_config set, and the subject declares
	// FleetServiceConfigPath): mount the case config as the SERVICE config at
	// that path and drop the config-path override, so the OPERATIONAL config
	// arrives out-of-band from the control plane and governs the data pipeline.
	// If both the service and operational config were the same mounted single
	// file, the delivered config would never take effect and the pipeline would
	// never start. Fleet cases WITHOUT deliver_config keep the normal single
	// mounted config file and Command. The in-container path lives on the
	// subject definition, not here, so this stays subject-agnostic.
	subjectCmd := formatYAMLList(s.Command)
	if tc.Fleet != nil && tc.Fleet.DeliverConfig != "" && s.FleetServiceConfigPath != "" {
		configDst = s.FleetServiceConfigPath
		subjectCmd = "" // no config-path override; subject finds the service config in its workdir
	}

	// Resolve the subject_disk tmpfs mount up front so a malformed size
	// string fails the run at compose-render time with a clear error,
	// not as a cryptic docker-compose parse failure at up.
	var (
		subjectDiskPath      string
		subjectDiskSizeBytes int64
	)
	if tc.SubjectDisk != nil {
		if tc.SubjectDisk.Path == "" || tc.SubjectDisk.Size == "" {
			return fmt.Errorf("subject_disk requires both path and size")
		}
		size, err := parseByteSize(tc.SubjectDisk.Size)
		if err != nil {
			return fmt.Errorf("subject_disk.size %q: %w", tc.SubjectDisk.Size, err)
		}
		subjectDiskPath = tc.SubjectDisk.Path
		subjectDiskSizeBytes = size
	}
	// A size-limited disk at the subject's data folder keeps it, as a cluster node's does: two
	// mounts at one path would fail the compose file
	subjectDataHost := filepath.ToSlash(cfg.SubjectDataHost)
	if subjectDiskPath != "" && subjectDiskPath == cfg.SubjectDataDst {
		subjectDataHost = ""
	}

	vars := composeVars{
		SubjectImage:      s.ImageRef(),
		SubjectContainer:  subjectContainer,
		CollectorTargets:  collectorTargets,
		ConfigSrc:         configSrc,
		ConfigDst:         configDst,
		ConfigMountOpts:   configMountOpts(s),
		TmpDir:            tmpDir,
		SubjectCmd:        subjectCmd,
		SubjectEntrypoint: formatYAMLList(s.Entrypoint),
		SubjectUser:       subjectUser,
		SubjectCertDir:    s.CertDir,
		SubjectVaultDir:   s.VaultDir,
		CaseCertsHost:     caseCertsHost,
		Subjects:          clusterNodes,
		BenchSubnet:       benchSubnet,
		NodesNeedNetAdmin: nodesNeedNetAdmin,
		NodesPrivileged:   nodesPrivileged,
		SubjectEnv:        env,
		// Emit only the limits the caller actually set: back-filling the
		// unset one (the old defaultStr(.., "1"/"1g") behavior) silently
		// pinned --mem-limit-only runs to 1 CPU and --cpu-limit-only runs
		// to 1 GB, which throttled the subject into bogus results.
		HasResourceLimits:    cfg.CPULimit != "" || cfg.MemLimit != "",
		CPULimit:             cfg.CPULimit,
		MemLimit:             cfg.MemLimit,
		HelperCPULimit:       cfg.HelperCPULimit,
		HelperMemLimit:       cfg.HelperMemLimit,
		UseSharedData:        useSharedData,
		SubjectDiskPath:      subjectDiskPath,
		SubjectDataHost:      subjectDataHost,
		SubjectDataDst:       cfg.SubjectDataDst,
		SubjectDiskSizeBytes: subjectDiskSizeBytes,
		// DeferReceiver drops the `generator.depends_on: receiver` link
		// so `UpServices("generator")` doesn't transitively start the
		// receiver. Needed for any test where the subject must buffer
		// or persist while the receiver is offline — without this, a
		// fast subject forwards everything in real time and the
		// restart/crash phase has nothing left to recover.
		DeferReceiver: tc.Type == "persistence_correctness" ||
			tc.Type == "persistence_restart_correctness" ||
			tc.Type == "persistence_crash_correctness" ||
			tc.Type == "disk_pressure_correctness",
		GeneratorImage:   cfg.GeneratorImage,
		ReceiverImage:    cfg.ReceiverImage,
		CollectorImage:   cfg.CollectorImage,
		ReceiverHostPort: cfg.ReceiverHostPort,
		GenDuration:      duration,
		GenWarmup:        warmup,
		// Sequenced lines (CONN=<id> SEQ=<n> ...) are only needed when the
		// receiver runs a check that requires per-line uniqueness or a
		// known prefix structure — dedup or content validation. The
		// previous blanket "type == correctness" rule forced sequenced
		// data into tests like wrapped_json_correctness whose generator
		// format is "json"; those lines started with CONN= instead of {,
		// silently failing JSON-parsing subjects (e.g. AxoSyslog).
		GenSequenced:    sequenced,
		DockerSocketGID: cfg.DockerSocketGID,
		TLSCertsHost:    tlsCertsHost,

		RecvValidateDedup:      boolStr(tc.Correctness.ValidateDedup || trackUnique),
		RecvValidateContent:    boolStr(tc.Correctness.ValidateContent),
		RecvExpectedLines:      0,
		RecvRequiredSubstring:  tc.Correctness.RequiredSubstring,
		RecvForbiddenSubstring: tc.Correctness.ForbiddenSubstring,
		RecvValidateJSON:       tc.Correctness.ValidateJSON,
		// Arrival timestamp recording is opt-in via the rate_ceiling
		// check; flipping it on unconditionally would burn memory in
		// every performance run.
		RecvRecordArrival: tc.Correctness.RateCeiling.Enabled(),
	}

	if tc.MultiGenerator() {
		offset := 0
		for _, g := range tc.Generators {
			conns := ResolveGeneratorConnections(g.Connections)
			lineSize := g.LineSize
			if lineSize == 0 {
				lineSize = 256
			}
			format := g.Format
			if format == "" {
				format = "raw"
			}
			// Sample-file replay (same wiring as the singular path).
			sampleFile, sampleHost, sampleDst := "", "", ""
			if g.SampleFile != "" {
				host, dst, err := resolveSampleHost(cfg.CaseDir, g.SampleFile)
				if err != nil {
					return err
				}
				sampleHost = host
				sampleDst = dst
				sampleFile = dst
			}
			vars.Generators = append(vars.Generators, generatorTpl{
				ID:               g.ID,
				Mode:             g.Mode,
				Target:           g.Target,
				Rate:             g.Rate,
				TotalLines:       g.TotalLines,
				LineSize:         lineSize,
				Format:           format,
				Connections:      conns,
				ConnOffset:       offset,
				Env:              mergeEnv(cloudEnvForMode(g.Mode, awsEnv, minioEnv, azureEnv), g.Env),
				TLSEnabled:       g.TLS.Enabled,
				TLSCert:          g.TLS.Cert,
				TLSKey:           g.TLS.Key,
				TLSCA:            g.TLS.CA,
				TLSInsecure:      boolStr(g.TLS.InsecureSkipVerify),
				TLSMinVersion:    g.TLS.MinVersion,
				SampleFile:       sampleFile,
				SampleFileHost:   sampleHost,
				SampleFileDst:    sampleDst,
				RewriteTimestamp: g.RewriteTimestamp,
			})
			offset += conns
		}
	} else {
		g := tc.Generator
		vars.EmitGenerator = g.Mode != "" || g.Target != ""
		genLineSize := g.LineSize
		if genLineSize == 0 {
			genLineSize = 256
		}
		genFormat := g.Format
		if genFormat == "" {
			genFormat = "raw"
		}
		vars.GenMode = g.Mode
		vars.GenTarget = g.Target
		vars.GenRate = g.Rate
		vars.GenLineSize = genLineSize
		vars.GenFormat = genFormat
		vars.GenConnections = ResolveGeneratorConnections(g.Connections)
		vars.GenReconnect = g.Reconnect
		vars.GenTotalLines = g.TotalLines
		vars.GenEnv = mergeEnv(cloudEnvForMode(g.Mode, awsEnv, minioEnv, azureEnv), g.Env)
		vars.GenRotateMode = g.FileRotation.Mode
		vars.GenRotateAt = g.FileRotation.At
		vars.GenRotateQuiesce = g.FileRotation.Quiesce
		vars.GenRotateSuffix = g.FileRotation.ArchiveSuffix
		vars.GenTLSEnabled = g.TLS.Enabled
		vars.GenTLSCert = g.TLS.Cert
		vars.GenTLSKey = g.TLS.Key
		vars.GenTLSCA = g.TLS.CA
		vars.GenTLSInsecure = boolStr(g.TLS.InsecureSkipVerify)
		vars.GenTLSMinVersion = g.TLS.MinVersion

		// Sample-file replay: bind-mount the case's input file into the
		// generator and point GENERATOR_SAMPLE_FILE at it. Path in case.yaml
		// is relative to the case directory.
		if g.SampleFile != "" {
			host, dst, err := resolveSampleHost(cfg.CaseDir, g.SampleFile)
			if err != nil {
				return err
			}
			vars.GenSampleFileHost = host
			vars.GenSampleFileDst = dst
			vars.GenSampleFile = dst
			vars.GenRewriteTimestamp = g.RewriteTimestamp
		}
		vars.GenKafkaBatch = max(g.KafkaBatch, 1)
	}

	// Pipeline broker (a case's `pipeline_broker`): a dedicated Redpanda for the
	// subject's internal pipeline bus, independent of the `kafka:` broker.
	if tc.PipelineBroker != nil {
		vars.PipelineBrokerEnabled = true
		vars.PipelineBrokerImage = tc.PipelineBroker.ImageOrDefault()
		vars.PipelineBrokerMemory = tc.PipelineBroker.MemoryOrDefault()
		vars.PipelineBrokerSMP = tc.PipelineBroker.SMPOrDefault()
		vars.PipelineBrokerPort = tc.PipelineBroker.PortOrDefault()
		vars.PipelineBrokerAutoCreate = tc.PipelineBroker.AutoCreateOrDefault()
		if len(tc.PipelineBroker.Topics) > 0 {
			vars.PipelineBrokerHasTopics = true
			vars.PipelineBrokerTopicCreateCmd = fmt.Sprintf("rpk topic create %s --brokers pipeline-broker:%d",
				strings.Join(tc.PipelineBroker.Topics, " "), tc.PipelineBroker.PortOrDefault())
		}
	}

	// Kafka (Redpanda) broker: render the redpanda + redpanda-init services and
	// wire the generator/subject depends_on. Defaults centralized on KafkaConfig.
	if tc.Kafka != nil {
		vars.KafkaEnabled = true
		vars.KafkaImage = tc.Kafka.KafkaImageOrDefault()
		vars.KafkaTopic = tc.Kafka.TopicOrDefault()
		vars.KafkaPartitions = tc.Kafka.PartitionsOrDefault()
		vars.KafkaMemory = tc.Kafka.MemoryOrDefault()
		vars.KafkaSMP = tc.Kafka.SMPOrDefault()

		// Broker auth (`kafka.auth`). SASL users are bootstrapped by
		// redpanda-init over the (unauthenticated) admin API; topics
		// auto-create on first produce so no authenticated topic-init is
		// needed. The broker /certs mount and the generator's SASL/TLS env are
		// gated on these too. The director reads the password from
		// KAFKA_SASL_PASSWORD (the case configs reference ${KAFKA_SASL_PASSWORD}).
		if tc.Kafka.AuthEnabled() {
			vars.KafkaAuthEnabled = true
			vars.KafkaSASLEnabled = tc.Kafka.UsesSASL()
			vars.KafkaSASLMechanism = tc.Kafka.SASLMechanism()
			vars.KafkaTLSEnabled = tc.Kafka.UsesTLS()
			vars.KafkaRequireClientAuth = tc.Kafka.RequireClientAuth()
			vars.KafkaSASLUser = config.KafkaSASLUser
			vars.KafkaSASLPassword = config.KafkaSASLPassword
			if tc.Kafka.UsesSASL() {
				vars.KafkaAuthMethod = "sasl"
				if tc.Kafka.SASLMechanism() == "scram-sha-512" {
					vars.KafkaBootstrapMechanism = "SCRAM-SHA-512"
				} else {
					// plain + scram-sha-256 both authenticate against a
					// SCRAM-SHA-256 credential.
					vars.KafkaBootstrapMechanism = "SCRAM-SHA-256"
				}
				env["KAFKA_SASL_PASSWORD"] = config.KafkaSASLPassword
			} else {
				// mTLS-only: the client certificate carries the principal.
				vars.KafkaAuthMethod = "mtls_identity"
			}
		}

		// Kerberos/GSSAPI: render an Apache Kafka (KRaft) broker + KDC instead
		// of Redpanda (which gates Kerberos behind an enterprise license). The
		// krb5 dir + bootstrap command are provisioned by PrepareKerberos in
		// NewComposeRunner (same pattern as Vault).
		if tc.Kafka.UsesGSSAPI() {
			// NewComposeRunner populates these from PrepareKerberos; a direct
			// writeCompose caller that skips that would otherwise render an
			// invalid /krb5 mount and an empty KDC command. Fail fast instead.
			if cfg.KrbHostDir == "" || strings.TrimSpace(cfg.KerberosInitCmd) == "" {
				return fmt.Errorf("case %q uses kafka gssapi but kerberos topology is incomplete (krb host dir/init cmd)", tc.Name)
			}
			vars.KafkaGSSAPIEnabled = true
			vars.KerberosRealm = tc.Kafka.RealmOrDefault()
			vars.KerberosServiceName = tc.Kafka.ServiceNameOrDefault()
			vars.KDCImage = "vmetric/bench-kdc:latest"
			vars.KrbHostDir = filepath.ToSlash(cfg.KrbHostDir)
			vars.KerberosInitCmd = cfg.KerberosInitCmd
			// Fixed valid KRaft cluster id — the per-run broker is throwaway.
			vars.KafkaClusterID = "MkU3OEVBNTcwNTJENDM2Qk"
			// The Kerberos case needs a GSSAPI-capable broker; if the case
			// didn't pin one, default to cp-kafka (Redpanda can't serve it).
			if tc.Kafka.Image == "" {
				vars.KafkaImage = "confluentinc/cp-kafka:7.7.1"
			}
		}
	}

	// Vault dev server: render the vault + vault-init services and gate the
	// subject on the seeding completing. Defaults centralized on VaultConfig.
	if tc.UsesVault() {
		if cfg.VaultTLSHost == "" || cfg.VaultSecretsHost == "" {
			return fmt.Errorf("case %q uses vault but the vault host dirs were not prepared", tc.Name)
		}
		vars.VaultEnabled = true
		vars.VaultImage = tc.Vault.VaultImageOrDefault()
		vars.VaultToken = tc.Vault.TokenOrDefault()
		vars.VaultTLSHost = filepath.ToSlash(cfg.VaultTLSHost)
		vars.VaultSecretsHost = filepath.ToSlash(cfg.VaultSecretsHost)
		var sb strings.Builder
		sb.WriteString("set -e; ")
		for _, s := range cfg.VaultSeeds {
			fmt.Fprintf(&sb, "vault kv put -mount=%s %s @/vault-secrets/%s; ",
				tc.Vault.MountOrDefault(), s.Path, s.File)
		}
		sb.WriteString("echo vault seeding complete")
		vars.VaultInitCmd = sb.String()
	}

	// Database backend: render the database + database-init services and
	// gate the subject on the seeding completing. All engine-specific
	// knowledge (image, env, healthcheck, init command) comes from the
	// selected config.DatabaseEngine — this block just wires it through.
	if tc.UsesDatabase() {
		if cfg.DatabaseSeedHost == "" {
			return fmt.Errorf("case %q uses database but the seed sql was not prepared", tc.Name)
		}
		engine, ok := config.DatabaseEngines[tc.Database.Engine]
		if !ok {
			// Unreachable in practice: TestCase.Validate rejects an unknown
			// engine before a run ever reaches compose rendering.
			return fmt.Errorf("case %q: unknown database.engine %q", tc.Name, tc.Database.Engine)
		}
		vars.DatabaseEnabled = true
		vars.DatabaseImage = tc.Database.ImageOrDefault(engine)
		password := tc.Database.PasswordOrDefault(engine)
		dbName := tc.Database.DatabaseOrDefault()
		vars.DatabaseEnv = engine.BuildEnv(password)
		vars.DatabaseHealthCmd = engine.BuildHealthCmd(password)
		vars.DatabaseInitCmd = engine.BuildInitCmd(password, dbName)
		vars.DatabaseSeedHost = filepath.ToSlash(cfg.DatabaseSeedHost)

		// Database TLS: mount the generated server cert/key + engine TLS conf
		// into the database container and the CA into the subject so a device
		// can verify the server certificate instead of skipping verification.
		if tc.UsesDatabaseTLS() {
			if cfg.DatabaseCertDir == "" || engine.TLSServerCertPath == "" {
				return fmt.Errorf("case %q uses database.tls but the tls certs were not prepared (or engine %q lacks TLS support)", tc.Name, tc.Database.Engine)
			}
			confMount, _ := engine.BuildTLSConf()
			vars.DatabaseTLSEnabled = true
			vars.DatabaseServerCertHost = filepath.ToSlash(filepath.Join(cfg.DatabaseCertDir, "server.crt"))
			vars.DatabaseServerKeyHost = filepath.ToSlash(filepath.Join(cfg.DatabaseCertDir, "server.key"))
			vars.DatabaseConfHost = filepath.ToSlash(cfg.DatabaseConfHost)
			vars.DatabaseServerCertPath = engine.TLSServerCertPath
			vars.DatabaseServerKeyPath = engine.TLSServerKeyPath
			vars.DatabaseConfPath = confMount
			vars.DatabaseCAHost = filepath.ToSlash(filepath.Join(cfg.DatabaseCertDir, "ca.crt"))

			// Engines that cannot pick up TLS from a mounted conf file (postgres)
			// override the container entrypoint to enable TLS at startup.
			if engine.BuildTLSCommand != nil {
				vars.DatabaseCommand = engine.BuildTLSCommand(engine.TLSServerCertPath, engine.TLSServerKeyPath)
			}
		}
	}

	if tc.MultiReceiver() {
		for i, rc := range tc.Receivers {
			vars.Receivers = append(vars.Receivers, receiverTpl{
				ID:       rc.ID,
				Mode:     rc.Mode,
				Listen:   rc.Listen,
				HostPort: cfg.ReceiverHostPort + i,
				Env:      mergeEnv(cloudEnvForMode(rc.Mode, awsEnv, minioEnv, azureEnv), rc.Env),
				AWSDep:   tc.UsesAWS() && config.IsCloudPollingReceiverMode(rc.Mode) && rc.Mode != "azure_blob",
				AzureDep: tc.UsesAzure() && rc.Mode == "azure_blob",
				MinioDep: tc.UsesMinio() && (rc.Mode == "s3" || rc.Mode == "delta"),
			})
		}
	} else {
		vars.RecvMode = tc.Receiver.Mode
		vars.RecvListen = tc.Receiver.Listen
		vars.RecvEnv = mergeEnv(cloudEnvForMode(tc.Receiver.Mode, awsEnv, minioEnv, azureEnv), tc.Receiver.Env)
		vars.RecvAWSDep = tc.UsesAWS() && config.IsCloudPollingReceiverMode(tc.Receiver.Mode) && tc.Receiver.Mode != "azure_blob"
		vars.RecvAzureDep = tc.UsesAzure() && tc.Receiver.Mode == "azure_blob"
		vars.RecvMinioDep = tc.UsesMinio() && (tc.Receiver.Mode == "s3" || tc.Receiver.Mode == "delta")
	}

	// Cloud emulator services. The AWS init script is rendered from the
	// validated `aws:` block and bind-mounted into LocalStack's ready.d
	// hook directory; the healthcheck gates on it completing.
	if tc.UsesAWS() {
		vars.AWSEnabled = true
		vars.AWSImage = tc.AWS.ImageOrDefault()
		vars.AWSServices = tc.AWS.ServicesOrDefault()
		vars.AWSRegion = tc.AWS.RegionOrDefault()
		vars.AWSKinesisEngine = tc.AWS.KinesisEngine
		initPath := filepath.Join(cfg.TmpDir, "aws-init.sh")
		if err := writeAWSInit(initPath, tc.AWS, t0); err != nil {
			return err
		}
		vars.AWSInitHost = filepath.ToSlash(initPath)
		vars.AWSHealthRetries = localStackHealthRetries(tc.AWS.TotalSeedDelaySeconds(), tc.AWS.KinesisEngine)
	}
	if tc.UsesAzure() {
		vars.AzureEnabled = true
		vars.AzureImage = tc.Azure.ImageOrDefault()
		vars.AzureConnString = tc.Azure.ConnectionString()
		vars.AzureInitContainers = strings.Join(tc.Azure.Containers, ",")
		vars.AzuriteAccounts = tc.Azure.AzuriteAccountsEnv()
	}
	if tc.UsesMinio() {
		vars.MinioEnabled = true
		vars.MinioImage = tc.Minio.ImageOrDefault()
		vars.MinioEndpoint = tc.Minio.EndpointURL()
		vars.MinioInitBuckets = strings.Join(tc.Minio.Buckets, ",")
		vars.MinioRootUser = config.MinioRootUser
		vars.MinioRootPassword = config.MinioRootPassword
	}

	// Verifier: a one-shot DuckDB container that reads the subject's columnar
	// objects from the S3 emulator. EXPECTED_LINES comes from the case's fixed
	// generator total_lines (deterministic — a rate-limited generator with
	// total_lines set sends exactly that many), so the verifier can assert an
	// exact count without a runtime handoff. S3 access reuses the emulator's
	// credential/endpoint env.
	if tc.UsesVerifier() {
		vars.VerifierEnabled = true
		vars.VerifierImage = cfg.VerifierImage
		vars.VerifierBucket = tc.Verifier.S3Bucket
		vars.VerifierPrefix = tc.Verifier.S3Prefix
		vars.VerifierLocalDir = tc.Verifier.LocalDir
		vars.VerifierFormat = tc.Verifier.Format
		vars.VerifierExpected = tc.Generator.TotalLines
		vars.VerifierAllowOverDel = boolStr(tc.Verifier.AllowOverDelivery)
		vars.VerifierQuietWindow = tc.Verifier.QuietWindowOrDefault()
		vars.VerifierTimeout = tc.Verifier.TimeoutOrDefault()
		vars.VerifierMsgField = defaultStr(tc.Verifier.MsgField, "msg")
		vars.VerifierNullFields = strings.Join(tc.Verifier.NullFields, ",")
		// The local-file verifier reads the shared /data volume directly and
		// needs no S3 emulator credentials; only the S3 path injects them.
		if !tc.Verifier.IsLocal() {
			if tc.UsesMinio() {
				vars.VerifierEnv = minioEnv
			} else {
				vars.VerifierEnv = awsEnv
			}
		}
	}

	for _, ep := range tc.Endpoints {
		// Compose interpolates "$" in the compose file ($VAR, ${VAR}, $(...)),
		// which would corrupt an endpoint's inline shell command. Escape "$" to
		// "$$" so compose passes a literal "$" through to the container shell —
		// case authors write normal shell ($(date), ${VAR}) and it Just Works.
		cmd := make([]string, len(ep.Command))
		for i, c := range ep.Command {
			cmd[i] = strings.ReplaceAll(c, "$", "$$")
		}
		env := map[string]string{}
		for k, v := range ep.Env {
			env[k] = strings.ReplaceAll(v, "$", "$$")
		}
		et := endpointTpl{
			Name:            ep.Name,
			Image:           ep.Image,
			Env:             env,
			Command:         formatYAMLList(cmd),
			MountsSharedDir: ep.MountsSharedDir,
			Mounts:          bindMounts(tc.RunMounts[ep.Name]),
		}
		if hc := ep.Healthcheck; hc != nil && hc.Test != "" {
			et.HasHealthcheck = true
			// Escape "$" so compose doesn't interpolate the shell test (same
			// reason as command/env above).
			et.HCTest = strings.ReplaceAll(hc.Test, "$", "$$")
			et.HCInterval = hc.IntervalOrDefault()
			et.HCTimeout = hc.TimeoutOrDefault()
			et.HCRetries = hc.RetriesOrDefault()
			et.HCStartPeriod = hc.StartPeriodOrDefault()
			vars.HealthcheckEndpoints = append(vars.HealthcheckEndpoints, ep.Name)
			vars.HasHealthcheckEndpoints = true
		}
		vars.Endpoints = append(vars.Endpoints, et)
	}

	if tc.UsesAgent() {
		a := tc.Agent
		// Escape "$" for the same reason as endpoints above.
		agentCmd := make([]string, len(a.Command))
		for i, c := range a.Command {
			agentCmd[i] = strings.ReplaceAll(c, "$", "$$")
		}
		agentEnv := map[string]string{}
		for k, v := range a.Env {
			agentEnv[k] = strings.ReplaceAll(v, "$", "$$")
		}
		vars.AgentEnabled = true

		// Apply the run's --version to an UNTAGGED agent image, the same way
		// the subject gets one.
		//
		// Without this an agent case written as `image: "vmetric/agent"` runs
		// :latest while the subject runs the build under test, so the case
		// silently exercises whatever agent was published last — usually an
		// OLD one. It still passes, and reads as agent-mode coverage while
		// proving nothing about the agent being tested.
		//
		// A case that pins its own tag is left alone: that is how
		// director_old_agent_compat_deploy holds an agent DELIBERATELY older
		// than the subject, which is the point of an upgrade-compatibility case.
		vars.AgentImage = applyVersionIfUntagged(a.Image, s.Version)
		vars.AgentCommand = formatYAMLList(agentCmd)
		vars.AgentEnv = agentEnv
		vars.AgentMountsSharedData = a.MountsSharedData
		vars.AgentMounts = bindMounts(tc.RunMounts[config.MountAgent])
	}
	vars.SubjectMounts = bindMounts(tc.RunMounts[config.MountSubject])

	// Cluster scenario topology: witness store, Toxiproxy, one-start node
	// arguments, deferred load (cluster_scenario_compose.go).
	if err := applyClusterScenarioTopology(&vars, cfg); err != nil {
		return err
	}
	// Shared-state topology: sequence tracking on every receiver
	// (sharedstate_compose.go).
	if err := applySharedStateTopology(&vars, cfg); err != nil {
		return err
	}

	tmpl, err := template.New("compose").Parse(composeTemplate)
	if err != nil {
		return err
	}

	var rendered bytes.Buffer
	if err := tmpl.Execute(&rendered, vars); err != nil {
		return err
	}
	out := rendered.Bytes()
	// A scenario case caps every container that is not a director node too.
	if tc.Cluster != nil && tc.Cluster.Scenario != nil {
		cpu, mem := tc.Cluster.Scenario.HelperLimits()
		if out, err = limitHelperServices(out, cpu, mem); err != nil {
			return err
		}
	}
	// A shared-state case may give its store emulator limits of its own
	// (shared_state.store_cpu_limit, store_mem_limit). They replace the
	// helpers' limits on Azurite and MinIO, which limitHelperServices then
	// leaves alone.
	if tc.IsDirectorSharedStateType() && tc.SharedState != nil && (tc.SharedState.StoreCPULimit != "" || tc.SharedState.StoreMemLimit != "") {
		cpu, mem := cmp.Or(tc.SharedState.StoreCPULimit, cfg.HelperCPULimit), cmp.Or(tc.SharedState.StoreMemLimit, cfg.HelperMemLimit)
		if out, err = limitStoreServices(out, storeServices, cpu, mem); err != nil {
			return err
		}
	}
	// So does a shared-state case. The template caps the helpers it knows,
	// and this caps the rest: MinIO and its init, an endpoint such as Redis,
	// and the share's init.
	if tc.IsDirectorSharedStateType() && (cfg.HelperCPULimit != "" || cfg.HelperMemLimit != "") {
		if out, err = limitHelperServices(out, cfg.HelperCPULimit, cfg.HelperMemLimit); err != nil {
			return err
		}
	}
	return os.WriteFile(path, out, 0o644)
}

// formatYAMLList formats a string slice as a YAML inline list: ["a", "b", "c"]
func formatYAMLList(items []string) string {
	if len(items) == 0 {
		return ""
	}
	quoted := make([]string, len(items))
	for i, s := range items {
		quoted[i] = fmt.Sprintf("%q", s)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

func configMountOpts(s config.Subject) string {
	if s.ConfigRW {
		return ""
	}
	return ":ro"
}

func defaultStr(val, def string) string {
	if val != "" {
		return val
	}
	return def
}

func boolStr(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// applyVersionIfUntagged appends ":<version>" to an image reference that has no
// tag, leaving an explicitly tagged reference untouched.
//
// Tag detection has to cope with a registry host carrying a port
// ("registry:5000/vmetric/agent"), where the only colon is NOT a tag separator.
// A tag can only appear after the last "/", so that is where to look.
func applyVersionIfUntagged(image, version string) string {
	if image == "" || version == "" {
		return image
	}

	name := image
	if slash := strings.LastIndex(image, "/"); slash >= 0 {
		name = image[slash+1:]
	}

	// Already tagged (or digest-pinned) — the case chose it on purpose.
	if strings.Contains(name, ":") || strings.Contains(name, "@") {
		return image
	}

	return image + ":" + version
}

// localStackHealthRetries sizes the LocalStack healthcheck retry count (3s
// interval) so the init hook's seed delays fit inside the budget: 40 base
// retries plus one per 3s of delay plus 10 slack for the uploads themselves.
// The JVM build of kinesis-mock (kinesis_engine "scala") gets 40 more, 2
// minutes, because LocalStack downloads a JVM and the jar before the
// emulator starts.
func localStackHealthRetries(seedDelaySeconds int, kinesisEngine string) int {
	const base, intervalSec, slack, jvm = 40, 3, 10, 40
	retries := base
	if kinesisEngine == "scala" {
		retries += jvm
	}
	if seedDelaySeconds <= 0 {
		return retries
	}
	return retries + (seedDelaySeconds+intervalSec-1)/intervalSec + slack
}

// parseByteSize converts a human byte-size string ("64m", "1g", "512kb",
// or a plain integer byte count) to bytes. It delegates to
// config.ParseByteSize — the same function TestCase.Validate accepts
// subject_disk.size with — so case-load acceptance and compose-render
// parsing can never drift apart.
func parseByteSize(s string) (int64, error) {
	return config.ParseByteSize(s)
}
