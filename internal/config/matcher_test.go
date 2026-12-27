package config_test

import (
	"testing"

	"github.com/aed-runtime/aed/internal/config"
)

func TestTopicMatch(t *testing.T) {
	cases := []struct {
		filter string
		topic  string
		want   bool
	}{
		{"#", "bus/rtl/lsu", true},
		{"#", "sys/instance/master", true},
		{"bus/#", "bus", true},
		{"bus/#", "bus/rtl", true},
		{"bus/#", "bus/rtl/lsu/if", true},
		{"bus/#", "bus2/rtl", false},
		{"bus/+/interface", "bus/lsu/interface", true},
		{"bus/+/interface", "bus/lsu/sub/interface", false},
		{"bus/+/interface", "bus/lsu", false},
		{"inbox/lsu", "inbox/lsu", true},
		{"inbox/lsu", "inbox/arch", false},
		{"irq/critical/#", "irq/critical/deadlock", true},
		{"irq/critical/#", "irq/warn/ttl", false},
		{"", "bus/a", false},
		{"bus/a", "", false},
	}

	for _, tc := range cases {
		if got := config.TopicMatch(tc.filter, tc.topic); got != tc.want {
			t.Errorf("TopicMatch(%q, %q) = %v, want %v", tc.filter, tc.topic, got, tc.want)
		}
	}
}

func TestHasCapabilityAndSubset(t *testing.T) {
	parentCaps := []string{
		"emit:inbox/#",
		"emit:bus/rtl/#",
		"sub:bus/#",
		"wake:inbox/lsu",
		"slot:read:#",
		"slot:write:rtl/lsu/#",
		"obligation:claim",
		"obligation:resolve",
		"lease:lock/rtl/#",
		"inspect:*",
		"spawn:fork_only,max_children=2",
	}

	if !config.HasCapability(parentCaps, "emit:bus/rtl/lsu/if") {
		t.Fatalf("expected emit:bus/rtl/lsu/if to match")
	}
	if config.HasCapability(parentCaps, "emit:bus/job/quartus") {
		t.Fatalf("expected emit:bus/job/quartus to be denied")
	}
	if !config.HasCapability(parentCaps, "slot:write:rtl/lsu/ports") {
		t.Fatalf("expected slot:write:rtl/lsu/ports to match")
	}
	if config.HasCapability(parentCaps, "slot:write:rtl/ifu/ports") {
		t.Fatalf("expected slot:write:rtl/ifu/ports to be denied")
	}
	if config.HasCapability(parentCaps, "obligation:open") {
		t.Fatalf("expected obligation:open to be denied")
	}
	if !config.HasCapability(parentCaps, "inspect:transcript") {
		t.Fatalf("expected inspect:* to allow inspect:transcript")
	}

	// Valid subset
	childOK := []string{
		"emit:bus/rtl/lsu/#",
		"slot:read:rtl/#",
		"obligation:claim",
		"lease:lock/rtl/lsu",
	}
	if err := config.CapabilitiesSubset(parentCaps, childOK); err != nil {
		t.Fatalf("expected childOK to be subset, got: %v", err)
	}

	// Escalation attempt: wider topic
	if err := config.CapabilitiesSubset(parentCaps, []string{"emit:bus/#"}); err == nil {
		t.Fatalf("expected emit:bus/# to fail subset check against emit:bus/rtl/#")
	}

	// Escalation attempt: spawn without fork_only when parent is fork_only
	if err := config.CapabilitiesSubset(parentCaps, []string{"spawn:max_children=1"}); err == nil {
		t.Fatalf("expected non-fork_only spawn to fail subset check against fork_only parent")
	}

	// Escalation attempt: child asks more max_children than parent
	if err := config.CapabilitiesSubset(parentCaps, []string{"spawn:fork_only,max_children=3"}); err == nil {
		t.Fatalf("expected max_children=3 to fail subset check against max_children=2")
	}

	// Valid narrowed spawn cap
	if err := config.CapabilitiesSubset(parentCaps, []string{"spawn:fork_only,max_children=1"}); err != nil {
		t.Fatalf("expected fork_only,max_children=1 to succeed, got: %v", err)
	}

	allowed, forkOnly, maxCh := config.ParseSpawnCap(parentCaps)
	if !allowed || !forkOnly || maxCh != 2 {
		t.Fatalf("ParseSpawnCap = (%v, %v, %d), want (true, true, 2)", allowed, forkOnly, maxCh)
	}
}
