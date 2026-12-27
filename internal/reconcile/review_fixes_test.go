package reconcile_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

// Finding #1 (Critical): >200 non-matching events must NOT permanently deafen agents or armed waits.
func TestReconcilerOver200NonMatchingEventsDoesNotDeafenAgentOrWait(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
		"lsu": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/lsu", Wake: true}},
		},
	}
	st, hb, _, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	// Arm a wait on lsu at seq 0 before flooding 250 unrelated events
	if err := st.CreateWait(ctx, store.Wait{
		ID:         "w_flood",
		AgentID:    "lsu",
		ArmedAtSeq: 0,
		AnyFilters: []string{"bus/target/done"},
		Status:     "armed",
	}); err != nil {
		t.Fatal(err)
	}

	// Flood 250 non-matching events
	for i := 0; i < 250; i++ {
		if _, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:       "bus/noise/tick",
			Sender:      "ext:noise",
			PayloadJSON: `{"i":1}`,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Now send matching events past seq 250!
	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"hello":1}`})
	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "bus/target/done", Sender: "ext:ci", PayloadJSON: `{"ok":true}`})

	waitFor(t, 3*time.Second, "arch wake after 250 noise events", func() bool {
		return runner.turnCount("arch") >= 1
	})
	waitFor(t, 3*time.Second, "lsu await wake after 250 noise events", func() bool {
		return runner.turnCount("lsu") >= 1
	})
}

// Finding #2 (Critical): human_prompt jumping ahead of earlier debounced bus/# event must NOT drop the bus event.
func TestReconcilerHumanPromptDoesNotDropEarlierWakeEvent(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{
				{Filter: "inbox/master", Wake: true},
				{Filter: "bus/alert/#", Wake: true},
			},
		},
	}
	_, hb, rec, runner := setupReconcilerEnv(t, 300, agents)
	ctx := context.Background()

	// Emit slow-debounced bus/alert/one (seq 1)
	_, err := hb.Ingress(ctx, hub.IngressRequest{Topic: "bus/alert/one", Sender: "ext:ci", PayloadJSON: `{"alert":"must_not_drop"}`})
	if err != nil {
		t.Fatal(err)
	}
	// Immediately send human_prompt (seq 2, Priority 1 jumps ahead of debounced seq 1!)
	if _, err := rec.QueueHumanPrompt(ctx, "urgent question", nil); err != nil {
		t.Fatalf("QueueHumanPrompt: %v", err)
	}

	// After human turn finishes, earlier bus/alert/one MUST still be delivered in a subsequent turn!
	waitFor(t, 3*time.Second, "earlier bus/alert/one delivered after human prompt", func() bool {
		for _, in := range runner.inputsFor("arch") {
			if strings.Contains(in.Prompt, "must_not_drop") {
				return true
			}
		}
		return false
	})
}

// Finding #11 (Important): Agent exhausting max_turns invokes onAgentExpired callback.
func TestReconcilerMaxTurnsExhaustedInvokesOnAgentExpired(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			MaxTurns:      1,
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	_, hb, rec, _ := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	var expired atomic.Int32
	rec.SetOnAgentExpired(func(ctx context.Context, ag store.Agent) {
		if ag.ID == "arch" {
			expired.Add(1)
		}
	})

	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"go":1}`})
	waitFor(t, 3*time.Second, "onAgentExpired called after max_turns exhausted", func() bool {
		return expired.Load() >= 1
	})
}

// Re-graded Important: Stopped agent's armed wait must NOT block quiescent deadlock detection.
func TestReconcilerStoppedAgentArmedWaitDoesNotBlockDeadlock(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "irq/critical/#", Wake: true}},
		},
		"deadworker": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/deadworker", Wake: true}},
		},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	// deadworker has an armed wait, then gets stopped; open obligation exists
	_ = st.CreateWait(ctx, store.Wait{ID: "w_dead", AgentID: "deadworker", ArmedAtSeq: 0, AnyFilters: []string{"bus/never"}, Status: "armed"})
	_ = st.UpdateAgentState(ctx, "deadworker", "stopped")
	_ = st.OpenObligation(ctx, store.Obligation{
		ID: "obl_stuck", Issuer: "arch", Assignee: "deadworker", Title: "stuck", SpecJSON: `{}`, Status: "open", CreatedSeq: 1, UpdatedSeq: 1,
	})
	rec.TriggerReconcile()

	waitFor(t, 4*time.Second, "quiescent deadlock despite stopped agent wait", func() bool {
		evs, _ := st.ListEventsSince(ctx, "irq/critical/quiescent_deadlock", 0, 5)
		return len(evs) == 1 && runner.turnCount("arch") >= 1
	})
	_ = json.Marshal
}
