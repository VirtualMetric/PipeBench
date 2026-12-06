package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// TestSharedStateComposeRendersReplicas checks the topology of a
// director_shared_state_correctness case: one service per replica from one
// config, a standby replica behind a compose profile, every replica waiting
// for Azurite's init and capped like the singular subject, Azurite serving
// the case's own account, and the helper containers capped too.
func TestSharedStateComposeRendersReplicas(t *testing.T) {
	srcDir := t.TempDir()
	srcCfg := filepath.Join(srcDir, "vmetric.yml")
	src := "director:\n  id: 7001\nstage: {{@.Stage@}}\nbad: {{@ if eq .NodeID 3 @}}yes{{@ else @}}no{{@ end @}}\nmove: [{{@.MoveTarget@}}]\nonly12: {{@ if and (ge .Stage 3) (eq .MoveDevice 12) @}}yes{{@ else @}}no{{@ end @}}\n"
	if err := os.WriteFile(srcCfg, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}

	tc := &config.TestCase{
		Name: "director_shared_state_render",
		Type: "director_shared_state_correctness",
		Azure: &config.AzureConfig{
			Containers: []string{"bench-in"},
			Accounts:   []config.AzureAccount{{Name: "statestore", Key: "c2VjcmV0"}},
		},
		Generators: []config.GeneratorConfig{
			{ID: "blob", Mode: "azure_blob", Target: "http://azurite:10000", Rate: 10, Format: "raw"},
		},
		Receivers: []config.ReceiverConfig{{ID: "blob", Mode: "tcp", Listen: ":9001"}},
		SharedState: &config.SharedStateConfig{
			Replicas: 3,
			Standby:  1,
			Streams:  []config.SharedStateStream{{Generator: "blob", Receiver: "blob"}},
		},
	}
	if err := tc.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	tmp := t.TempDir()
	cfg := RunConfig{
		TestCase:         tc,
		Subject:          config.Subject{Name: "vmetric", Image: "vmetric/director-enterprise", Version: "dev", ConfigPath: "/config.yml"},
		ConfigName:       "default",
		ConfigSrcPath:    srcCfg,
		TmpDir:           tmp,
		GeneratorImage:   "img-gen",
		ReceiverImage:    "img-recv",
		CollectorImage:   "img-coll",
		ReceiverHostPort: 19001,
		CPULimit:         "1.0",
		MemLimit:         "1g",
		HelperCPULimit:   "1",
		HelperMemLimit:   "1g",
	}
	cr, err := NewComposeRunner(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewComposeRunner: %v", err)
	}
	data, err := os.ReadFile(cr.composeFile)
	if err != nil {
		t.Fatal(err)
	}
	out := string(data)
	var parsed struct {
		Services map[string]struct {
			Profiles  []string          `yaml:"profiles"`
			DependsOn any               `yaml:"depends_on"`
			Env       map[string]string `yaml:"environment"`
			Deploy    struct {
				Resources struct {
					Limits map[string]string `yaml:"limits"`
				} `yaml:"resources"`
			} `yaml:"deploy"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("rendered compose is not valid YAML: %v\n%s", err, out)
	}

	for n, name := range []string{"subject-1", "subject-2", "subject-3", "subject-4"} {
		svc, ok := parsed.Services[name]
		if !ok {
			t.Fatalf("no service %s:\n%s", name, out)
		}
		standby := n == 3
		if got := len(svc.Profiles) > 0; got != standby {
			t.Errorf("%s: standby profile = %v, want %v", name, svc.Profiles, standby)
		}
		if deps, _ := svc.DependsOn.(map[string]any); deps["azure-init"] == nil {
			t.Errorf("%s does not wait for azure-init", name)
		}
		if svc.Deploy.Resources.Limits["cpus"] != "1.0" || svc.Deploy.Resources.Limits["memory"] != "1g" {
			t.Errorf("%s limits = %v, want 1.0 CPU and 1g", name, svc.Deploy.Resources.Limits)
		}
	}
	mustNotContain(t, out, "\n  subject:\n")
	for _, name := range []string{"azurite", "azure-init", "receiver-blob", "generator-blob", "collector"} {
		if l := parsed.Services[name].Deploy.Resources.Limits; l["cpus"] != "1" || l["memory"] != "1g" {
			t.Errorf("helper %s limits = %v, want 1 CPU and 1g", name, l)
		}
	}
	if got := parsed.Services["azurite"].Env["AZURITE_ACCOUNTS"]; got != config.AzuriteAccount+":"+config.AzuriteKey+";statestore:c2VjcmV0" {
		t.Errorf("AZURITE_ACCOUNTS = %q", got)
	}
	// Loss is counted on the records' sequence numbers. Without them a line
	// that arrived cut counts as a distinct record and hides a lost one.
	if got := parsed.Services["receiver-blob"].Env["RECEIVER_TRACK_SEQ"]; got != "true" {
		t.Errorf("receiver-blob RECEIVER_TRACK_SEQ = %q, want true", got)
	}

	// One config per replica, the same apart from what a case asks for.
	read := func(n int) string {
		b, err := os.ReadFile(replicaConfigPath(tmp, n))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	if !strings.Contains(read(1), "stage: 1") || !strings.Contains(read(1), "bad: no") || !strings.Contains(read(3), "bad: yes") {
		t.Errorf("first render: replica 1 %q, replica 3 %q", read(1), read(3))
	}
	if err := cr.RenderReplicaConfigs(2); err != nil {
		t.Fatalf("RenderReplicaConfigs: %v", err)
	}
	for n := 1; n <= 4; n++ {
		if !strings.Contains(read(n), "stage: 2") || !strings.Contains(read(n), "move: []") || !strings.Contains(read(n), "only12: no") {
			t.Errorf("replica %d after the second stage: %q", n, read(n))
		}
	}
	// A move_across_cut_link action names the replica a device moves to, and
	// the device that moves.
	if err := cr.RenderReplicaConfigsMoving(3, "subject-3-abc", 12); err != nil {
		t.Fatalf("RenderReplicaConfigsMoving: %v", err)
	}
	for n := 1; n <= 4; n++ {
		if !strings.Contains(read(n), "stage: 3") || !strings.Contains(read(n), "move: [subject-3-abc]") || !strings.Contains(read(n), "only12: yes") {
			t.Errorf("replica %d after the third stage: %q", n, read(n))
		}
	}
}

// TestHelperLimitsOffByDefault guards every other case: without helper limits
// the compose file caps nothing but what it capped before.
func TestHelperLimitsOffByDefault(t *testing.T) {
	tc := &config.TestCase{
		Name:      "azure-smoke",
		Type:      "performance",
		Duration:  "30s",
		Azure:     &config.AzureConfig{Containers: []string{"bench-out"}},
		Generator: config.GeneratorConfig{Mode: "tcp", Target: "subject:9000", Rate: 100, Format: "raw"},
		Receiver:  config.ReceiverConfig{Mode: "tcp", Listen: ":9001"},
	}
	if err := tc.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	tmp := t.TempDir()
	composePath := filepath.Join(tmp, "compose.yaml")
	cfg := RunConfig{
		TestCase: tc, Subject: config.Subject{Name: "vmetric", Image: "vmetric/director", Version: "2.0.3", ConfigPath: "/config.yml"},
		ConfigName: "default", ConfigSrcPath: composePath, TmpDir: tmp,
		GeneratorImage: "img-gen", ReceiverImage: "img-recv", CollectorImage: "img-coll", ReceiverHostPort: 19001,
	}
	if err := writeCompose(composePath, cfg); err != nil {
		t.Fatalf("writeCompose: %v", err)
	}
	data, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatal(err)
	}
	mustNotContain(t, string(data), "deploy:")
	mustNotContain(t, string(data), "AZURITE_ACCOUNTS")
	mustNotContain(t, string(data), "profiles:")
}

// TestSharedStateComposeRendersOtherStores checks the stores beside Azurite:
// a share is one volume every replica mounts, made writable by an init the
// replicas wait for; MinIO comes with its init; and every container the
// template does not cap itself, Redis included, is held to the helper limits.
func TestSharedStateComposeRendersOtherStores(t *testing.T) {
	render := func(t *testing.T, change func(tc *config.TestCase)) map[string]map[string]any {
		t.Helper()
		srcCfg := filepath.Join(t.TempDir(), "vmetric.yml")
		if err := os.WriteFile(srcCfg, []byte("director:\n  id: 7001\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		tc := &config.TestCase{
			Name:       "director_shared_state_store_render",
			Type:       "director_shared_state_correctness",
			Azure:      &config.AzureConfig{Containers: []string{"bench-in"}},
			Generators: []config.GeneratorConfig{{ID: "blob", Mode: "azure_blob", Target: "http://azurite:10000", Rate: 10, Format: "raw"}},
			Receivers:  []config.ReceiverConfig{{ID: "blob", Mode: "tcp", Listen: ":9001"}},
			SharedState: &config.SharedStateConfig{
				Replicas: 2,
				Streams:  []config.SharedStateStream{{Generator: "blob", Receiver: "blob"}},
			},
		}
		change(tc)
		if err := tc.Validate(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		cr, err := NewComposeRunner(context.Background(), RunConfig{
			TestCase: tc, Subject: config.Subject{Name: "vmetric", Image: "vmetric/director-enterprise", Version: "dev", ConfigPath: "/config.yml"},
			ConfigName: "default", ConfigSrcPath: srcCfg, TmpDir: t.TempDir(),
			GeneratorImage: "img-gen", ReceiverImage: "img-recv", CollectorImage: "img-coll", ReceiverHostPort: 19001,
			CPULimit: "1.0", MemLimit: "1g", HelperCPULimit: "1", HelperMemLimit: "1g",
		})
		if err != nil {
			t.Fatalf("NewComposeRunner: %v", err)
		}
		data, err := os.ReadFile(cr.composeFile)
		if err != nil {
			t.Fatal(err)
		}
		var parsed struct {
			Services map[string]map[string]any `yaml:"services"`
		}
		if err := yaml.Unmarshal(data, &parsed); err != nil {
			t.Fatalf("rendered compose is not valid YAML: %v\n%s", err, data)
		}
		return parsed.Services
	}
	capped := func(svc map[string]any) bool {
		if svc["cpus"] != nil && svc["mem_limit"] != nil {
			return true
		}
		deploy, _ := svc["deploy"].(map[string]any)
		resources, _ := deploy["resources"].(map[string]any)
		limits, _ := resources["limits"].(map[string]any)
		return limits["cpus"] != nil && limits["memory"] != nil
	}

	t.Run("share", func(t *testing.T) {
		services := render(t, func(tc *config.TestCase) {
			tc.SharedState.Store = config.SharedStateStoreShare
			tc.SharedState.SharePath = "/mnt/vm-state"
		})
		for _, name := range []string{"subject-1", "subject-2"} {
			volumes, _ := services[name]["volumes"].([]any)
			if !slices.Contains(volumes, any("witness-dir:/mnt/vm-state")) {
				t.Errorf("%s volumes = %v, want the share at /mnt/vm-state", name, volumes)
			}
			if deps, _ := services[name]["depends_on"].(map[string]any); deps["witness-init"] == nil {
				t.Errorf("%s does not wait for the share's init", name)
			}
		}
		if svc := services["witness-init"]; svc == nil || !capped(svc) {
			t.Errorf("witness-init = %v, want it rendered and capped", svc)
		}
	})
	t.Run("s3", func(t *testing.T) {
		services := render(t, func(tc *config.TestCase) {
			tc.Minio = &config.MinioConfig{Buckets: []string{"director-state"}}
			tc.SharedState.Store = config.SharedStateStoreS3
		})
		for _, name := range []string{"minio", "minio-init"} {
			if svc := services[name]; svc == nil || !capped(svc) {
				t.Errorf("%s = %v, want it rendered and capped", name, svc)
			}
		}
		if deps, _ := services["subject-1"]["depends_on"].(map[string]any); deps["minio-init"] == nil {
			t.Error("subject-1 does not wait for minio-init")
		}
		// A random console port can be taken, and MinIO then exits at start.
		if cmd, _ := services["minio"]["command"].([]any); !slices.Contains(cmd, any("--console-address")) {
			t.Errorf("minio command = %v, want a fixed --console-address", cmd)
		}
	})
	t.Run("redis", func(t *testing.T) {
		services := render(t, func(tc *config.TestCase) {
			tc.Endpoints = []config.Endpoint{{Name: "redis", Image: "redis:7-alpine"}}
			tc.SharedState.Store = config.SharedStateStoreRedis
		})
		if svc := services["redis"]; svc == nil || !capped(svc) {
			t.Errorf("redis = %v, want it rendered and capped", svc)
		}
		// The replicas are the subject, with limits of their own.
		if svc := services["subject-1"]; svc["cpus"] != nil {
			t.Errorf("subject-1 was given the helper limits: %v", svc)
		}
	})
}

// TestSharedStateComposeRendersAShareOnAServer checks a share on an SMB or an
// NFS server: the server at its fixed address on a fixed subnet, privileged
// and capped, the replicas waiting until it is healthy, the share volume
// mounted over the network, and no witness-init, which a mount with the
// director's user and modes does not need.
func TestSharedStateComposeRendersAShareOnAServer(t *testing.T) {
	for _, c := range []struct {
		server, image, mountType, device, option string
	}{
		{config.SharedStateShareServerSMB, "vmetric/bench-share-smb:latest", "cifs", "//172.30.250.250/share", "vers=3.1.1"},
		{config.SharedStateShareServerNFS, "vmetric/bench-share-nfs:latest", "nfs", ":/", "nfsvers=4.2"},
	} {
		t.Run(c.server, func(t *testing.T) {
			srcCfg := filepath.Join(t.TempDir(), "vmetric.yml")
			if err := os.WriteFile(srcCfg, []byte("director:\n  id: 7001\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			tc := &config.TestCase{
				Name:       "director_shared_state_share_server_render",
				Type:       "director_shared_state_correctness",
				Azure:      &config.AzureConfig{Containers: []string{"bench-in"}},
				Generators: []config.GeneratorConfig{{ID: "blob", Mode: "azure_blob", Target: "http://azurite:10000", Rate: 10, Format: "raw"}},
				Receivers:  []config.ReceiverConfig{{ID: "blob", Mode: "tcp", Listen: ":9001"}},
				SharedState: &config.SharedStateConfig{
					Replicas:    2,
					Store:       config.SharedStateStoreShare,
					SharePath:   "/mnt/vm-state",
					ShareServer: c.server,
					Streams:     []config.SharedStateStream{{Generator: "blob", Receiver: "blob"}},
				},
			}
			if err := tc.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
			cr, err := NewComposeRunner(context.Background(), RunConfig{
				TestCase: tc, Subject: config.Subject{Name: "vmetric", Image: "vmetric/director-enterprise", Version: "dev", ConfigPath: "/config.yml"},
				ConfigName: "default", ConfigSrcPath: srcCfg, TmpDir: t.TempDir(),
				GeneratorImage: "img-gen", ReceiverImage: "img-recv", CollectorImage: "img-coll", ReceiverHostPort: 19001,
				CPULimit: "1.0", MemLimit: "1g", HelperCPULimit: "1", HelperMemLimit: "1g",
			})
			if err != nil {
				t.Fatalf("NewComposeRunner: %v", err)
			}
			data, err := os.ReadFile(cr.composeFile)
			if err != nil {
				t.Fatal(err)
			}
			var parsed struct {
				Networks map[string]map[string]any `yaml:"networks"`
				Volumes  map[string]map[string]any `yaml:"volumes"`
				Services map[string]map[string]any `yaml:"services"`
			}
			if err := yaml.Unmarshal(data, &parsed); err != nil {
				t.Fatalf("rendered compose is not valid YAML: %v\n%s", err, data)
			}

			server := parsed.Services["share-server"]
			if server == nil {
				t.Fatalf("no share-server service:\n%s", data)
			}
			deploy, _ := server["deploy"].(map[string]any)
			resources, _ := deploy["resources"].(map[string]any)
			limits, _ := resources["limits"].(map[string]any)
			if server["image"] != c.image || server["privileged"] != true || limits["cpus"] == nil || limits["memory"] == nil {
				t.Errorf("share-server = %v, want image %s, privileged and capped", server, c.image)
			}
			networks, _ := server["networks"].(map[string]any)
			bench, _ := networks["bench"].(map[string]any)
			if bench["ipv4_address"] != "172.30.250.250" {
				t.Errorf("share-server networks = %v, want the fixed address", networks)
			}
			if !strings.Contains(string(data), `subnet: "172.30.0.0/16"`) {
				t.Error("the bench network has no fixed subnet for the server's address")
			}
			if parsed.Services["witness-init"] != nil {
				t.Error("witness-init is rendered for a share on a server")
			}
			for _, name := range []string{"subject-1", "subject-2"} {
				deps, _ := parsed.Services[name]["depends_on"].(map[string]any)
				dep, _ := deps["share-server"].(map[string]any)
				if dep["condition"] != "service_healthy" {
					t.Errorf("%s depends_on = %v, want the share's server healthy", name, deps)
				}
				if deps["witness-init"] != nil {
					t.Errorf("%s waits for witness-init", name)
				}
			}

			volume := parsed.Volumes["witness-dir"]
			opts, _ := volume["driver_opts"].(map[string]any)
			if volume["driver"] != "local" || opts["type"] != c.mountType || opts["device"] != c.device {
				t.Errorf("witness-dir = %v, want a %s mount of %s", volume, c.mountType, c.device)
			}
			if o, _ := opts["o"].(string); !strings.Contains(o, "addr=172.30.250.250") || !strings.Contains(o, c.option) {
				t.Errorf("witness-dir options = %q", o)
			}
			if _, ok := parsed.Volumes["share-export"]; ok != (c.server == config.SharedStateShareServerNFS) {
				t.Errorf("volumes = %v: only the NFS server has an export volume", parsed.Volumes)
			}
		})
	}
}

// TestSharedStateHelperLimitsApplyEachLimitAlone checks that a helper limit
// applies without the other: the containers the template caps (Azurite) and
// the ones capped after rendering (MinIO) both take the one limit that is
// set, and leave the other off.
func TestSharedStateHelperLimitsApplyEachLimitAlone(t *testing.T) {
	for _, tt := range []struct{ name, cpu, mem string }{
		{"memory only", "", "1g"},
		{"cpu only", "1", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srcCfg := filepath.Join(t.TempDir(), "vmetric.yml")
			if err := os.WriteFile(srcCfg, []byte("director:\n  id: 7001\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			tc := &config.TestCase{
				Name:       "director_shared_state_one_limit",
				Type:       "director_shared_state_correctness",
				Azure:      &config.AzureConfig{Containers: []string{"bench-in"}},
				Minio:      &config.MinioConfig{Buckets: []string{"director-state"}},
				Generators: []config.GeneratorConfig{{ID: "blob", Mode: "azure_blob", Target: "http://azurite:10000", Rate: 10, Format: "raw"}},
				Receivers:  []config.ReceiverConfig{{ID: "blob", Mode: "tcp", Listen: ":9001"}},
				SharedState: &config.SharedStateConfig{
					Replicas: 2,
					Store:    config.SharedStateStoreS3,
					Streams:  []config.SharedStateStream{{Generator: "blob", Receiver: "blob"}},
				},
			}
			if err := tc.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
			cr, err := NewComposeRunner(context.Background(), RunConfig{
				TestCase: tc, Subject: config.Subject{Name: "vmetric", Image: "vmetric/director-enterprise", Version: "dev", ConfigPath: "/config.yml"},
				ConfigName: "default", ConfigSrcPath: srcCfg, TmpDir: t.TempDir(),
				GeneratorImage: "img-gen", ReceiverImage: "img-recv", CollectorImage: "img-coll", ReceiverHostPort: 19001,
				CPULimit: "1.0", MemLimit: "1g", HelperCPULimit: tt.cpu, HelperMemLimit: tt.mem,
			})
			if err != nil {
				t.Fatalf("NewComposeRunner: %v", err)
			}
			data, err := os.ReadFile(cr.composeFile)
			if err != nil {
				t.Fatal(err)
			}
			var parsed struct {
				Services map[string]map[string]any `yaml:"services"`
			}
			if err := yaml.Unmarshal(data, &parsed); err != nil {
				t.Fatalf("rendered compose is not valid YAML: %v\n%s", err, data)
			}
			azurite := parsed.Services["azurite"]
			deploy, _ := azurite["deploy"].(map[string]any)
			resources, _ := deploy["resources"].(map[string]any)
			limits, _ := resources["limits"].(map[string]any)
			if cpus, _ := limits["cpus"].(string); cpus != tt.cpu {
				t.Errorf("azurite cpus = %v, want %q", limits["cpus"], tt.cpu)
			}
			if mem, _ := limits["memory"].(string); mem != tt.mem {
				t.Errorf("azurite memory = %v, want %q", limits["memory"], tt.mem)
			}
			minio := parsed.Services["minio"]
			if minio == nil {
				t.Fatalf("no minio service:\n%s", data)
			}
			if cpus, _ := minio["cpus"].(string); cpus != tt.cpu {
				t.Errorf("minio cpus = %v, want %q", minio["cpus"], tt.cpu)
			}
			if mem, _ := minio["mem_limit"].(string); mem != tt.mem {
				t.Errorf("minio mem_limit = %v, want %q", minio["mem_limit"], tt.mem)
			}
		})
	}
}
