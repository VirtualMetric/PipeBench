package runner

import (
	"testing"

	"github.com/VirtualMetric/PipeBench/internal/config"
)

// TestSharedStateHelpersTakeTheCasesMemory: the containers beside the replicas
// get the case's helper_mem_limit, and a gigabyte when it sets none (VM-9219).
func TestSharedStateHelpersTakeTheCasesMemory(t *testing.T) {
	for _, c := range []struct {
		ss   *config.SharedStateConfig
		want string
	}{
		{nil, "1g"},
		{&config.SharedStateConfig{}, "1g"},
		{&config.SharedStateConfig{HelperMemLimit: "4g"}, "4g"},
	} {
		if got := ssHelperMemLimit(c.ss); got != c.want {
			t.Errorf("shared_state %+v: the helpers get %q, want %q", c.ss, got, c.want)
		}
	}
}
