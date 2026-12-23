package config

import (
	"strings"
	"testing"
)

// The actions that keep a part of a store cluster from working for minutes,
// and the fields that only they use.
func TestQueueRestartActionsValidation(t *testing.T) {
	zero, less := 0, -1
	var lines int64 // the last generator's total_lines
	for name, c := range map[string]struct {
		change func(s *SharedStateConfig)
		want   string
	}{
		"cut_follower": {func(s *SharedStateConfig) {
			s.Action, s.Replicas, s.OutageSeconds, s.MaxQueueRestarts = SharedStateActionCutFollower, 3, 540, &zero
		}, ""},
		"cut_follower with two replicas": {func(s *SharedStateConfig) {
			s.Action, s.Replicas = SharedStateActionCutFollower, 2
		}, "needs three replicas"},
		"starve_leader": {func(s *SharedStateConfig) {
			s.Action, s.StarveCPUs, s.MaxLeadMoveSeconds = SharedStateActionStarveLeader, "0.05", 90
		}, ""},
		"starve_leader without starve_cpus": {func(s *SharedStateConfig) {
			s.Action = SharedStateActionStarveLeader
		}, "needs shared_state.starve_cpus"},
		"silence_leader": {func(s *SharedStateConfig) {
			s.Action, s.Silence = SharedStateActionSilenceLeader, SharedStateSilenceOthers
		}, ""},
		"silence_leader with another word": {func(s *SharedStateConfig) {
			s.Action, s.Silence = SharedStateActionSilenceLeader, "some"
		}, "others or all"},
		"replace_and_grow": {func(s *SharedStateConfig) {
			s.Action, s.Standby, s.StepPauseSeconds, s.WatchSeconds = SharedStateActionReplaceAndGrow, 4, 300, 900
		}, ""},
		"replace_and_grow without a standby replica": {func(s *SharedStateConfig) {
			s.Action, s.Standby = SharedStateActionReplaceAndGrow, 0
		}, "needs at least one"},
		"watch_seconds with total_lines": {func(s *SharedStateConfig) {
			s.WatchSeconds, lines = 60, 1000
		}, "remove total_lines"},
		"total_lines without watch_seconds": {func(*SharedStateConfig) { lines = 1000 }, ""},
		"starve_cpus with another action":   {func(s *SharedStateConfig) { s.StarveCPUs = "0.1" }, "only used by the starve_leader action"},
		"silence with another action":       {func(s *SharedStateConfig) { s.Silence = "all" }, "only used by the silence_leader action"},
		"max_lead_move_seconds with another action": {func(s *SharedStateConfig) {
			s.MaxLeadMoveSeconds = 60
		}, "only used by the silence_leader and starve_leader actions"},
		"step_pause_seconds with another action": {func(s *SharedStateConfig) { s.StepPauseSeconds = 5 }, "only used by the replace_and_grow action"},
		"a negative max_queue_restarts":          {func(s *SharedStateConfig) { s.MaxQueueRestarts = &less }, "must not be negative"},
		"a negative watch_seconds":               {func(s *SharedStateConfig) { s.WatchSeconds = -1 }, "must not be negative"},
	} {
		t.Run(name, func(t *testing.T) {
			tc := sharedStateCase()
			lines = 0
			c.change(tc.SharedState)
			tc.Generators[len(tc.Generators)-1].TotalLines = lines
			err := tc.Validate()
			if c.want == "" && err != nil {
				t.Fatalf("the case was refused: %v", err)
			}
			if c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
				t.Fatalf("Validate = %v, want an error with %q", err, c.want)
			}
		})
	}
}
