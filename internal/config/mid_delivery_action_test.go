package config

import (
	"strings"
	"testing"
	"time"
)

func midDeliveryActionCase() *TestCase {
	return &TestCase{
		Name: "action",
		Type: "persistence_inflight_crash_correctness",
		Receivers: []ReceiverConfig{
			{ID: "a", Mode: "http", Listen: ":9001"},
			{ID: "b", Mode: "http", Listen: ":9002"},
			{ID: "c", Mode: "tcp", Listen: ":9003"},
		},
		MidDelivery: &MidDeliveryConfig{TriggerLog: "started"},
	}
}

// A mid_delivery action is checked when the case loads: a refusal needs an HTTP
// receiver of the case and a time, and only the in-flight crash type takes an
// action other than its own.
func TestMidDeliveryActionIsValidated(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*MidDeliveryConfig, *TestCase)
		want string
	}{
		"kill by default": {func(*MidDeliveryConfig, *TestCase) {}, ""},
		"restart":         {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "restart"; m.Grace = "45s" }, ""},
		"refuse":          {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "refuse"; m.Receiver = "b"; m.For = "60s" }, ""},
		"unknown action":  {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "pause" }, "must be kill, restart or refuse"},
		"another type": {func(m *MidDeliveryConfig, c *TestCase) {
			m.Action = "restart"
			c.Type = "kafka_inflight_crash_correctness"
		}, "only for persistence_inflight_crash_correctness"},
		"refuse with no time":     {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "refuse"; m.Receiver = "b" }, "mid_delivery.for"},
		"refuse a tcp receiver":   {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "refuse"; m.Receiver = "c"; m.For = "1m" }, "http receiver"},
		"refuse no receiver":      {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "refuse"; m.Receiver = "z"; m.For = "1m" }, "not one of the case's receivers"},
		"receiver without refuse": {func(m *MidDeliveryConfig, _ *TestCase) { m.Receiver = "b" }, "only for action refuse"},
		"bad grace":               {func(m *MidDeliveryConfig, _ *TestCase) { m.Action = "restart"; m.Grace = "soon" }, "mid_delivery.grace"},
	} {
		t.Run(name, func(t *testing.T) {
			c := midDeliveryActionCase()
			tc.edit(c.MidDelivery, c)
			err := c.validateMidDeliveryAction()
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("error %v, want one that says %q", err, tc.want)
			}
		})
	}
}

// The action's settings read back as the case wrote them, with their defaults.
func TestMidDeliveryActionSettings(t *testing.T) {
	c := midDeliveryActionCase()
	if got := c.MidDeliveryAction(); got != MidDeliveryKill {
		t.Fatalf("action %q, want kill when the case names none", got)
	}
	if got := c.MidDeliveryGrace(); got != 30*time.Second {
		t.Fatalf("grace %s, want 30s when the case sets none", got)
	}
	c.MidDelivery.Action, c.MidDelivery.For, c.MidDelivery.Grace = " refuse ", "90s", "10s"
	if got := c.MidDeliveryAction(); got != MidDeliveryRefuse {
		t.Fatalf("action %q, want refuse", got)
	}
	if got := c.MidDeliveryRefusal(); got != 90*time.Second {
		t.Fatalf("refusal %s, want 90s", got)
	}
	if got := c.MidDeliveryGrace(); got != 10*time.Second {
		t.Fatalf("grace %s, want 10s", got)
	}
}

// A mid-delivery case whose records come from an endpoint, with neither a
// generator nor a database, is judged by unique lines, as a database case is.
func TestAnEndpointSourcedMidDeliveryCaseTracksUniqueLines(t *testing.T) {
	c := midDeliveryActionCase()
	if !c.TracksUniqueLines() {
		t.Fatal("a mid-delivery case with no generator does not track unique lines")
	}
	c.Type = "correctness"
	if c.TracksUniqueLines() {
		t.Fatal("a plain correctness case with no generator tracks unique lines")
	}
}

// A receiver's loss limit is its own, else the case's.
func TestReceiverLossLimit(t *testing.T) {
	all := 100.0
	c := CorrectnessConfig{ExpectedLossPct: 0.5, PerReceiver: map[string]ReceiverExpect{"b": {ExpectedLossPct: &all}, "a": {}}}
	if got := c.ReceiverLossLimit("a"); got != 0.5 {
		t.Fatalf("receiver a: %v, want the case's 0.5", got)
	}
	if got := c.ReceiverLossLimit("b"); got != 100 {
		t.Fatalf("receiver b: %v, want its own 100", got)
	}
	if got := c.ReceiverLossLimit("z"); got != 0.5 {
		t.Fatalf("receiver z: %v, want the case's 0.5", got)
	}
}
