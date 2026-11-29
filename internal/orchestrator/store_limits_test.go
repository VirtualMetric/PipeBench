package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// TestLimitStoreServicesKeepsTheTemplatesOtherLimit: a store limit given alone
// replaces only that kind of limit. The template's limit of the other kind
// stays, also where it sat under deploy (VM-9219).
func TestLimitStoreServicesKeepsTheTemplatesOtherLimit(t *testing.T) {
	in := []byte(`services:
  azurite:
    image: a
    deploy:
      resources:
        limits:
          cpus: "1"
          memory: "1g"
  minio:
    image: m
    cpus: "1"
    mem_limit: "512m"
`)
	for _, c := range []struct{ cpu, mem, azuriteCPU, azuriteMem, minioCPU, minioMem string }{
		{"2", "", "2", "1g", "2", "512m"},
		{"", "2g", "1", "2g", "1", "2g"},
	} {
		out, err := limitStoreServices(in, storeServices, c.cpu, c.mem)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]map[string]map[string]any
		if err := yaml.Unmarshal(out, &doc); err != nil {
			t.Fatal(err)
		}
		a, m := doc["services"]["azurite"], doc["services"]["minio"]
		if a["cpus"] != c.azuriteCPU || a["mem_limit"] != c.azuriteMem || a["deploy"] != nil {
			t.Errorf("cpu %q, memory %q: azurite = %v, want cpus %s and mem_limit %s", c.cpu, c.mem, a, c.azuriteCPU, c.azuriteMem)
		}
		if m["cpus"] != c.minioCPU || m["mem_limit"] != c.minioMem {
			t.Errorf("cpu %q, memory %q: minio = %v, want cpus %s and mem_limit %s", c.cpu, c.mem, m, c.minioCPU, c.minioMem)
		}
	}
}

// TestSharedStateComposeGivesTheStoresTheirLimits renders a shared-state case
// with store_cpu_limit: Azurite and MinIO get its CPUs and keep the helpers'
// memory, and the other helpers, MinIO's init and the receiver among them,
// keep the helpers' limits (VM-9219).
func TestSharedStateComposeGivesTheStoresTheirLimits(t *testing.T) {
	srcCfg := filepath.Join(t.TempDir(), "vmetric.yml")
	if err := os.WriteFile(srcCfg, []byte("director:\n  id: 7001\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tc := &config.TestCase{
		Name:       "director_shared_state_store_limits",
		Type:       "director_shared_state_correctness",
		Azure:      &config.AzureConfig{Containers: []string{"bench-in"}},
		Minio:      &config.MinioConfig{Buckets: []string{"director-state"}},
		Generators: []config.GeneratorConfig{{ID: "blob", Mode: "azure_blob", Target: "http://azurite:10000", Rate: 10, Format: "raw"}},
		Receivers:  []config.ReceiverConfig{{ID: "blob", Mode: "tcp", Listen: ":9001"}},
		SharedState: &config.SharedStateConfig{
			Replicas:      2,
			Store:         config.SharedStateStoreS3,
			StoreCPULimit: "2",
			Streams:       []config.SharedStateStream{{Generator: "blob", Receiver: "blob"}},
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
		Services map[string]map[string]any `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("rendered compose is not valid YAML: %v\n%s", err, data)
	}
	limits := func(svc map[string]any) (cpu, mem any) {
		if svc["cpus"] != nil || svc["mem_limit"] != nil {
			return svc["cpus"], svc["mem_limit"]
		}
		deploy, _ := svc["deploy"].(map[string]any)
		resources, _ := deploy["resources"].(map[string]any)
		l, _ := resources["limits"].(map[string]any)
		return l["cpus"], l["memory"]
	}
	for _, c := range []struct{ name, cpu, mem string }{
		{"azurite", "2", "1g"},
		{"minio", "2", "1g"},
		{"minio-init", "1", "1g"},
		{"receiver-blob", "1", "1g"},
	} {
		svc := parsed.Services[c.name]
		if svc == nil {
			t.Errorf("no %s service:\n%s", c.name, data)
			continue
		}
		if cpu, mem := limits(svc); cpu != c.cpu || mem != c.mem {
			t.Errorf("%s has cpus %v and memory %v, want %s and %s", c.name, cpu, mem, c.cpu, c.mem)
		}
	}
}
