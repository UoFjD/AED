package config_test

import (
	"testing"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/aed-runtime/aed/internal/config"
)

// mochiTopicMatch uses the real broker TopicsIndex matcher (not a duplicate
// implementation) to decide whether a valid MQTT filter matches a topic name.
func mochiTopicMatch(filter, topic string) bool {
	index := mqtt.NewTopicsIndex()
	index.Subscribe("probe", packets.Subscription{Filter: filter})
	_, ok := index.Subscribers(topic).Subscriptions["probe"]
	return ok
}

func TestTopicMatchParityWithMochiBroker(t *testing.T) {
	// Validate the valid MQTT domain: filters with wildcard levels and topic
	// names without wildcard characters, including empty levels and $-prefixed
	// topics. AED's intentional '*' alias and $SHARE subscriptions are not
	// standard MQTT filter/topic pairs and are covered/documented separately.
	filters := []string{
		"#", "+",
		"bus/#", "bus/+", "bus/+/interface", "bus/+/+",
		"bus/rtl/#", "bus/rtl/lsu",
		"inbox/#", "inbox/+/state",
		"+/rtl/#", "+/+/+",
		"a//#", "a//+", "a//b", "a/", "a//", "a/+/#", "a/+/+",
		"/#", "/+", "/", "//", "+/",
		"$SYS/#", "$SYS/+", "$SYS/+/state", "$SYS/broker",
	}
	topics := []string{
		"bus", "bus/rtl", "bus/rtl/lsu", "bus/rtl/lsu/if",
		"bus/", "bus//lsu", "/bus", "/", "//",
		"a", "a/", "a//", "a//b", "a/b", "a/b/c",
		"inbox", "inbox/", "inbox/lsu", "inbox/lsu/state",
		"$SYS", "$SYS/broker", "$SYS/broker/load", "$SYS/state",
		"$foo/x", "sys/instance/master",
	}

	for _, filter := range filters {
		for _, topic := range topics {
			got := config.TopicMatch(filter, topic)
			want := mochiTopicMatch(filter, topic)
			if got != want {
				t.Errorf("TopicMatch(%q, %q) = %v, mochi = %v", filter, topic, got, want)
			}
		}
	}
}

func TestTopicMatchStarAliasPreserved(t *testing.T) {
	// '*' is an intentional AED alias for '#'. It is not valid MQTT wildcard
	// syntax, so parity tests exclude it; for supported topics it behaves as '#'.
	for _, topic := range []string{"bus", "bus/rtl", "a//b", "$SYS/state"} {
		if got, want := config.TopicMatch("*", topic), config.TopicMatch("#", topic); got != want {
			t.Errorf("TopicMatch(\"*\", %q) = %v, TopicMatch(\"#\", %q) = %v", topic, got, topic, want)
		}
	}
	if !config.TopicMatch("*", "bus/rtl") {
		t.Fatal("TopicMatch(\"*\", \"bus/rtl\") = false, want true")
	}
}

func TestCapabilitySubsetImpliesRuntimeGrant(t *testing.T) {
	kinds := []string{"emit", "sub", "wake", "slot:read", "slot:write", "lease"}
	parents := []string{
		"#", "*", "+", "bus/#", "bus/+/#", "bus/rtl/#", "bus/+/+",
		"a/+/+", "a//#", "a/+/#", "$SYS/#", "$SYS/+", "+/x",
	}
	children := []string{
		"#", "*", "+", "bus/+", "bus/rtl/#", "bus/rtl/lsu", "bus/+/+",
		"a/", "a//", "a//#", "a//b", "a/b", "a/b/#", "a/+/#", "$SYS/#", "$SYS/broker/+", "$SYS/x",
	}
	requirements := []string{
		"bus", "bus/rtl", "bus/rtl/lsu", "bus/rtl/#", "bus/+/+",
		"a/", "a//", "a//b", "a/b", "a/b/c", "/", "//",
		"$SYS", "$SYS/x", "$SYS/state", "$SYS/broker", "$SYS/#", "$SYS/+/state",
	}

	for _, kind := range kinds {
		for _, parent := range parents {
			parentCap := kind + ":" + parent
			for _, child := range children {
				childCap := kind + ":" + child
				if err := config.CapabilitiesSubset([]string{parentCap}, []string{childCap}); err != nil {
					continue
				}
				for _, req := range requirements {
					required := kind + ":" + req
					if config.HasCapability([]string{childCap}, required) &&
						!config.HasCapability([]string{parentCap}, required) {
						t.Errorf("subset accepted parent=%q child=%q but runtime child grants %q and parent denies it",
							parentCap, childCap, required)
					}
				}
			}
		}
	}
}

func TestCapabilitySubsetRejectsWildcardWidening(t *testing.T) {
	cases := []struct {
		parent string
		child  string
	}{
		{"emit:bus/rtl/#", "emit:bus/#"},
		{"emit:bus/rtl/+", "emit:bus/+/+"},
		{"emit:bus/+/interface", "emit:bus/+/+"},
		{"sub:a/+/#", "sub:a/#"},
		{"emit:a/+/#", "emit:a/+"},
		{"emit:a/+/#", "emit:a/"},
		{"emit:a/+/#", "emit:a/b"},
		{"emit:a/+/#", "emit:a/b/#"},
		{"wake:a/+/+", "wake:a/+/#"},
		{"emit:bus/+/+", "emit:bus/+"},
		{"emit:#", "emit:$SYS/#"},
		{"emit:+/x", "emit:$SYS/x"},
		{"emit:*", "emit:$SYS/#"},
		{"slot:read:rtl/lsu/#", "slot:read:rtl/#"},
		{"lease:lock/rtl/lsu", "lease:lock/#"},
	}
	for _, tc := range cases {
		if err := config.CapabilitiesSubset([]string{tc.parent}, []string{tc.child}); err == nil {
			t.Errorf("CapabilitiesSubset(%q, %q) = nil, want widening error", tc.parent, tc.child)
		}
	}
}

func TestCapabilitySubsetAcceptsNarrowedFilters(t *testing.T) {
	cases := []struct {
		parent string
		child  string
	}{
		{"emit:bus/#", "emit:bus/rtl/lsu"},
		{"emit:bus/#", "emit:bus/+"},
		{"emit:bus/+/#", "emit:bus/rtl/x"},
		{"emit:bus/+/#", "emit:bus/rtl/+"},
		{"emit:bus/rtl/#", "emit:bus/rtl"},
		{"emit:bus/+/+", "emit:bus//"},
		{"emit:a//#", "emit:a/"},
		{"emit:a//#", "emit:a//"},
		{"emit:a/", "emit:a/"},
		{"emit:a/+/+", "emit:a//"},
		{"emit:a/+/#", "emit:a/b/c"},
		{"emit:a/+/#", "emit:a/+/#"},
		{"sub:$SYS/#", "sub:$SYS/broker/+"},
		{"wake:+", "wake:bus"},
		{"lease:lock/+/#", "lease:lock/rtl/lsu"},
		{"emit:#", "emit:*"},
		{"emit:*", "emit:bus/+"},
	}
	for _, tc := range cases {
		if err := config.CapabilitiesSubset([]string{tc.parent}, []string{tc.child}); err != nil {
			t.Errorf("CapabilitiesSubset(%q, %q) = %v, want nil", tc.parent, tc.child, err)
		}
	}
}
