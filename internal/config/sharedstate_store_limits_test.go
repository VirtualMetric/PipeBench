package config

import (
	"strings"
	"testing"
)

// TestStoreLimitsValidation: store_cpu_limit takes a number of CPUs above 0,
// and store_mem_limit a size that Docker Compose takes.
func TestStoreLimitsValidation(t *testing.T) {
	for _, ok := range []struct{ cpu, mem string }{{"2", ""}, {"1.5", "2g"}, {"", "512m"}, {"4", "1024"}} {
		tc := sharedStateCase()
		tc.SharedState.StoreCPULimit, tc.SharedState.StoreMemLimit = ok.cpu, ok.mem
		if err := tc.Validate(); err != nil {
			t.Errorf("store_cpu_limit %q and store_mem_limit %q were refused: %v", ok.cpu, ok.mem, err)
		}
	}
	for _, bad := range []struct{ cpu, mem, want string }{
		{"0", "", "store_cpu_limit"},
		{"-1", "", "store_cpu_limit"},
		{"two", "", "store_cpu_limit"},
		{"", "2 GB", "store_mem_limit"},
		{"", "0g", "store_mem_limit"},
	} {
		tc := sharedStateCase()
		tc.SharedState.StoreCPULimit, tc.SharedState.StoreMemLimit = bad.cpu, bad.mem
		err := tc.Validate()
		if err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("store_cpu_limit %q and store_mem_limit %q: got %v, want an error about %s", bad.cpu, bad.mem, err, bad.want)
		}
	}
}

// TestNextOnReadyPortValidation: next_on_ready_port is a port, and only a
// rolling action replaces one replica after the other.
func TestNextOnReadyPortValidation(t *testing.T) {
	for _, action := range []string{SharedStateActionRollingKill, SharedStateActionRollingRestart} {
		tc := sharedStateCase()
		tc.SharedState.Action = action
		tc.SharedState.NextOnReadyPort = 15552
		if err := tc.Validate(); err != nil {
			t.Errorf("next_on_ready_port with %s was refused: %v", action, err)
		}
	}
	tc := sharedStateCase()
	tc.SharedState.NextOnReadyPort = 15552
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "only for rolling_kill and rolling_restart") {
		t.Errorf("next_on_ready_port with %s: got %v, want a refusal", tc.SharedState.Action, err)
	}
	tc = sharedStateCase()
	tc.SharedState.Action = SharedStateActionRollingKill
	tc.SharedState.NextOnReadyPort = 70000
	if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "from 1 to 65535") {
		t.Errorf("next_on_ready_port 70000: got %v, want a refusal", err)
	}
}

// TestHelperMemLimitValidation: shared_state.helper_mem_limit is a size that
// Docker Compose takes, as store_mem_limit is (VM-9219).
func TestHelperMemLimitValidation(t *testing.T) {
	for _, ok := range []string{"", "4g", "1536m", "2048"} {
		tc := sharedStateCase()
		tc.SharedState.HelperMemLimit = ok
		if err := tc.Validate(); err != nil {
			t.Errorf("helper_mem_limit %q was refused: %v", ok, err)
		}
	}
	for _, bad := range []string{"4 GB", "0g", "-1g", "lots"} {
		tc := sharedStateCase()
		tc.SharedState.HelperMemLimit = bad
		if err := tc.Validate(); err == nil || !strings.Contains(err.Error(), "helper_mem_limit") {
			t.Errorf("helper_mem_limit %q: got %v, want an error about helper_mem_limit", bad, err)
		}
	}
}
