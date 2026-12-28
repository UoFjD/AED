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
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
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

// Finding #11 (Important): Dynamic spawned agent exhausting max_turns invokes onAgentExpired callback.
func TestReconcilerMaxTurnsExhaustedInvokesOnAgentExpired(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {},
	}
	st, hb, rec, _ := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()
	addDynamicAgent(t, st, "dyn", "arch", 1, []config.SubscriptionConfig{{Filter: "inbox/dyn", Wake: true}})
	if err := st.CreateWait(ctx, store.Wait{
		ID: "w_dyn", AgentID: "dyn", ArmedAtSeq: 0, AnyFilters: []string{"bus/never"}, Status: "armed",
	}); err != nil {
		t.Fatal(err)
	}

	var expired atomic.Int32
	rec.SetOnAgentExpired(func(ctx context.Context, ag store.Agent) {
		if ag.ID == "dyn" {
			expired.Add(1)
		}
	})

	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "inbox/dyn", Sender: "human:cli", PayloadJSON: `{"go":1}`})
	waitFor(t, 3*time.Second, "onAgentExpired called after max_turns exhausted", func() bool {
		return expired.Load() >= 1
	})
	ag, err := st.GetAgent(ctx, "dyn")
	if err != nil {
		t.Fatal(err)
	}
	if ag.State != "stopped" {
		t.Fatalf("dynamic exhausted agent state = %q, want stopped", ag.State)
	}
	waits, err := st.ListArmedWaits(ctx, "dyn")
	if err != nil {
		t.Fatal(err)
	}
	if len(waits) != 0 {
		t.Fatalf("dynamic exhausted agent kept armed waits: %+v", waits)
	}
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

// Regression: wait_timeout must inherit (armingTTL - 1) instead of hardcoding 1,
// so a Master woken by await_timeout can emit a recovery nudge to a stuck worker
// while repeated timeouts still strictly decay TTL toward 0.
func TestReconcilerWaitTimeoutInheritsDecayedTTL(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Capabilities:  []string{"emit:inbox/#", "sub:#", "wake:#"},
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/master", Wake: true}},
		},
		"worker": {
			Capabilities:  []string{"emit:bus/#", "sub:#"},
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/worker", Wake: true}},
		},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	mcpSrv := mcp.New(&config.Config{
		Instance: config.InstanceConfig{MaxGroundingTTL: 8, DefaultLeaseTTLSec: 60},
		Agents:   agents,
	}, st, hb, rec, nil)

	var archTimeoutTTL atomic.Int64
	var workerWakeTTL atomic.Int64
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		switch in.AgentID {
		case "arch":
			if in.TurnNumber == 1 {
				if _, err := mcpSrv.CallTool(ctx, "arch", "aed_await", json.RawMessage(`{"any_topics":["bus/never"],"timeout_sec":1}`)); err != nil {
					t.Errorf("aed_await: %v", err)
				}
			} else if in.TurnNumber == 2 {
				archTimeoutTTL.Store(int64(in.InheritedTTL))
				if _, err := mcpSrv.CallTool(ctx, "arch", "aed_emit", json.RawMessage(`{"topic":"inbox/worker","payload":{"nudge":true}}`)); err != nil {
					t.Errorf("aed_emit recovery nudge: %v", err)
				}
			}
		case "worker":
			workerWakeTTL.Store(int64(in.InheritedTTL))
		}
		return &reconcile.TurnOutput{StopReason: "end_turn", AgentText: "ok"}, nil
	}

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/master",
		Sender:      "human:cli",
		PayloadJSON: `{"task":"start"}`,
	}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, "arch timeout recovery wakes worker", func() bool {
		return runner.turnCount("arch") >= 2 && runner.turnCount("worker") >= 1
	})

	if got := archTimeoutTTL.Load(); got != 7 {
		t.Fatalf("arch wait_timeout InheritedTTL = %d, want 7 (arming 8 - 1)", got)
	}
	if got := workerWakeTTL.Load(); got != 6 {
		t.Fatalf("worker recovery wake InheritedTTL = %d, want 6 (7 - 1)", got)
	}
}

// Repeated wait_timeout without fresh grounding must decay TTL all the way to 0 (no infinite loop).
func TestReconcilerWaitTimeoutDecaysToZero(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Capabilities:  []string{"emit:inbox/#", "sub:#"},
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/master", Wake: true}},
		},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	mcpSrv := mcp.New(&config.Config{
		Instance: config.InstanceConfig{MaxGroundingTTL: 8, DefaultLeaseTTLSec: 60},
		Agents:   agents,
	}, st, hb, rec, nil)

	var ttls [2]atomic.Int64
	ttls[0].Store(-1)
	ttls[1].Store(-1)
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if in.TurnNumber == 1 {
			if _, err := mcpSrv.CallTool(ctx, "arch", "aed_await", json.RawMessage(`{"any_topics":["bus/never"],"timeout_sec":1}`)); err != nil {
				t.Errorf("aed_await 1: %v", err)
			}
		} else if in.TurnNumber == 2 {
			ttls[0].Store(int64(in.InheritedTTL))
			if _, err := mcpSrv.CallTool(ctx, "arch", "aed_await", json.RawMessage(`{"any_topics":["bus/never"],"timeout_sec":1}`)); err != nil {
				t.Errorf("aed_await 2: %v", err)
			}
		} else if in.TurnNumber == 3 {
			ttls[1].Store(int64(in.InheritedTTL))
		}
		return &reconcile.TurnOutput{StopReason: "end_turn", AgentText: "ok"}, nil
	}

	ttl1 := 1
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:        "inbox/master",
		Sender:       "agent:peer",
		GroundingTTL: &ttl1,
		PayloadJSON:  `{"task":"low_ttl"}`,
	}); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, "two timeouts complete", func() bool {
		return runner.turnCount("arch") >= 3
	})

	if got := ttls[0].Load(); got != 0 {
		t.Fatalf("first wait_timeout from TTL=1 got InheritedTTL=%d, want 0", got)
	}
	if got := ttls[1].Load(); got != 0 {
		t.Fatalf("second wait_timeout from TTL=0 got InheritedTTL=%d, want 0", got)
	}
}
