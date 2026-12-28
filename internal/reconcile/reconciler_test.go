package reconcile_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

type scriptRunner struct {
	mu      sync.Mutex
	handler func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error)
	inputs  []reconcile.TurnInput
}

func (r *scriptRunner) RunTurn(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
	r.mu.Lock()
	r.inputs = append(r.inputs, in)
	h := r.handler
	r.mu.Unlock()
	if h != nil {
		return h(ctx, in)
	}
	return &reconcile.TurnOutput{StopReason: "end_turn", AgentText: "ok"}, nil
}

func (r *scriptRunner) CancelTurn(ctx context.Context, agentID string) error { return nil }

func (r *scriptRunner) turnCount(agentID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, in := range r.inputs {
		if in.AgentID == agentID {
			n++
		}
	}
	return n
}

func (r *scriptRunner) inputsFor(agentID string) []reconcile.TurnInput {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []reconcile.TurnInput
	for _, in := range r.inputs {
		if in.AgentID == agentID {
			out = append(out, in)
		}
	}
	return out
}

func setupReconcilerEnv(t *testing.T, debounceMS int, agents map[string]config.AgentConfig, dbPath ...*string) (*store.Store, *hub.Hub, *reconcile.Reconciler, *scriptRunner) {
	t.Helper()
	return setupReconcilerEnvInstance(t, debounceMS, agents, nil, dbPath...)
}

func setupReconcilerEnvInstance(t *testing.T, debounceMS int, agents map[string]config.AgentConfig, configure func(*config.InstanceConfig), dbPath ...*string) (*store.Store, *hub.Hub, *reconcile.Reconciler, *scriptRunner) {
	t.Helper()
	ws := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	if len(dbPath) > 0 {
		*dbPath[0] = paths.StateDB
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:               "m1-test",
			WorkspaceAbs:       ws,
			InitialMaster:      "arch",
			MaxGroundingTTL:    8,
			WakeDebounceMS:     debounceMS,
			DefaultLeaseTTLSec: 60,
		},
		MQTT: config.MQTTConfig{
			UnixSocket:          true,
			GroundingPrincipals: []string{"ext:*"},
		},
		Agents: agents,
	}
	if configure != nil {
		configure(&cfg.Instance)
	}

	ctx := context.Background()
	for id, ac := range agents {
		ac.ID = id
		if ac.MaxTurns == 0 {
			ac.MaxTurns = 100
		}
		if err := st.UpsertAgent(ctx, store.Agent{
			ID:           id,
			Preset:       "mock",
			Host:         "local",
			WorktreeMode: "shared",
			WorktreePath: ws,
			State:        "idle",
			Capabilities: ac.Capabilities,
			MaxTurns:     ac.MaxTurns,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.ApplyWatch(ctx, id, ac.Subscriptions, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.ForceSetMaster(ctx, "arch"); err != nil {
		t.Fatal(err)
	}

	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := hb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hb.Close() })

	runner := &scriptRunner{}
	rec := reconcile.New(cfg, st, hb, runner, nil)
	if err := rec.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rec.Stop() })

	return st, hb, rec, runner
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// M1 Exit Criterion 1: Event arriving BEFORE the current turn finishes (after aed_await) is NEVER missed.
func TestM1LevelTriggeredAwaitNoMissedEventRace(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	st, hb, _, runner := setupReconcilerEnv(t, 100, agents)
	ctx := context.Background()

	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if in.TurnNumber == 1 {
			// Arm await mid-turn, THEN external event arrives BEFORE turn 1 finishes!
			if err := st.CreateWait(ctx, store.Wait{
				ID:         "w_race_1",
				AgentID:    "arch",
				ArmedAtSeq: in.StartSeq,
				AnyFilters: []string{"bus/build/done"},
				Status:     "armed",
			}); err != nil {
				t.Errorf("CreateWait: %v", err)
			}
			_, err := hb.Ingress(ctx, hub.IngressRequest{
				Topic:       "bus/build/done",
				Sender:      "ext:quartus",
				PayloadJSON: `{"status":"pass"}`,
			})
			if err != nil {
				t.Errorf("Ingress build/done: %v", err)
			}
			// Keep turn 1 running briefly after event arrived
			time.Sleep(80 * time.Millisecond)
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	// Kick off turn 1
	_, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"task":"start build"}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	waitFor(t, 3*time.Second, "turn 2 triggered by level-triggered await", func() bool {
		return runner.turnCount("arch") >= 2
	})

	ins := runner.inputsFor("arch")
	if !strings.Contains(ins[0].Prompt, "<aed-kernel-orientation") {
		t.Fatalf("Turn #1 missing orientation block:\n%s", ins[0].Prompt)
	}
	if !strings.Contains(ins[1].Prompt, `type="await_triggered"`) || !strings.Contains(ins[1].Prompt, "bus/build/done") {
		t.Fatalf("Turn #2 missing await_triggered kernel frame:\n%s", ins[1].Prompt)
	}
}

// M1 Exit Criterion 2: 10 concurrent bus/test/failed events coalesce into 1 wake turn.
func TestM1DebounceCoalescesTenBurstsIntoOneTurn(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "bus/test/#", Wake: true}},
		},
	}
	_, hb, _, runner := setupReconcilerEnv(t, 250, agents)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		payload, _ := json.Marshal(map[string]int{"case": i})
		if _, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:       "bus/test/failed",
			Sender:      "ext:verilator",
			PayloadJSON: string(payload),
		}); err != nil {
			t.Fatal(err)
		}
	}

	waitFor(t, 3*time.Second, "coalesced wake turn", func() bool {
		return runner.turnCount("arch") == 1
	})
	time.Sleep(400 * time.Millisecond)
	if got := runner.turnCount("arch"); got != 1 {
		t.Fatalf("expected 1 coalesced turn, got %d", got)
	}
	in := runner.inputsFor("arch")[0]
	if len(in.TriggerSeqs) != 10 {
		t.Fatalf("expected 10 trigger seqs in single frame, got %d", len(in.TriggerSeqs))
	}
}

// M1 Exit Criterion 3: Two mock agents pinging each other halt at hop 8 with irq/warn/ttl_exhausted.
func TestM1GroundingTTLHaltsPingPongAtHop8(t *testing.T) {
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

	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		target := "inbox/lsu"
		if in.AgentID == "lsu" {
			target = "inbox/arch"
		}
		nextTTL := in.InheritedTTL - 1
		if nextTTL < 0 {
			nextTTL = 0
		}
		_, err := hb.Ingress(ctx, hub.IngressRequest{
			Topic:           target,
			Sender:          "agent:" + in.AgentID,
			CallerAgentID:   in.AgentID,
			CausationTurnID: &in.TurnID,
			GroundingTTL:    &nextTTL,
			PayloadJSON:     `{"ping":true}`,
		})
		if err != nil {
			t.Errorf("ping ingress: %v", err)
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	// Human injects full TTL=8 into inbox/arch
	_, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/arch",
		Sender:      "human:cli",
		PayloadJSON: `{"start":true}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Wait for irq/warn/ttl_exhausted
	waitFor(t, 5*time.Second, "irq/warn/ttl_exhausted event", func() bool {
		evs, _ := st.ListEventsSince(ctx, "irq/warn/ttl_exhausted", 0, 10)
		return len(evs) >= 1
	})

	// Ensure turns stopped: initial TTL=8 -> 8 agent turns total (TTLs 8,7,6,5,4,3,2,1 -> emits 7,6,5,4,3,2,1,0)
	time.Sleep(250 * time.Millisecond)
	totalTurns := runner.turnCount("arch") + runner.turnCount("lsu")
	if totalTurns != 8 {
		t.Fatalf("total ping-pong turns = %d, want exactly 8", totalTurns)
	}
}

// M1 Exit Criterion 4: Orphan open obligation triggers irq/critical/quiescent_deadlock after 2s and wakes master once.
func TestM1QuiescentDeadlockWakesMasterOnceAfter2s(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{
				{Filter: "inbox/arch", Wake: true},
				{Filter: "irq/critical/#", Wake: true},
			},
		},
		"lsu": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/lsu", Wake: true}},
		},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	// Insert an orphan open obligation directly without waking anyone
	if err := st.OpenObligation(ctx, store.Obligation{
		ID:         "obl_orphan_1",
		Issuer:     "arch",
		Assignee:   "lsu",
		Title:      "Orphaned work",
		SpecJSON:   `{}`,
		Status:     "open",
		CreatedSeq: 1,
		UpdatedSeq: 1,
	}); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()

	// Must fire after ~2s
	waitFor(t, 4*time.Second, "quiescent_deadlock alert and master wake", func() bool {
		evs, _ := st.ListEventsSince(ctx, "irq/critical/quiescent_deadlock", 0, 10)
		return len(evs) == 1 && runner.turnCount("arch") == 1
	})

	// Master did NOT close the obligation; wait another 2.5s and verify it does NOT loop-wake Master again
	time.Sleep(2500 * time.Millisecond)
	if got := runner.turnCount("arch"); got != 1 {
		t.Fatalf("expected Master woken only ONCE for same orphan batch, got %d turns", got)
	}
}

// Masking + NMI bypass + unmask flush + RAII turn lease release
func TestReconcilerMaskNonIRQNMIBypassAndTurnLeaseRAII(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{
				{Filter: "inbox/arch", Wake: true},
				{Filter: "bus/#", Wake: true},
				{Filter: "irq/critical/#", Wake: true},
			},
		},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	// Enable mask_non_irq
	if err := st.UpdateAgentMask(ctx, "arch", true); err != nil {
		t.Fatal(err)
	}

	// Non-IRQ event must be deferred while masked
	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "bus/info/ping", Sender: "ext:ci", PayloadJSON: `{"k":1}`})
	time.Sleep(150 * time.Millisecond)
	if runner.turnCount("arch") != 0 {
		t.Fatalf("expected non-IRQ event to be masked, got %d turns", runner.turnCount("arch"))
	}

	// NMI (irq/critical/#) MUST penetrate mask_non_irq; also acquire a scope="turn" lease inside the turn
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if in.TurnNumber == 1 {
			if _, granted, err := st.AcquireLease(ctx, "lock/tmp", "arch", "turn", &in.TurnID, 0, 0); err != nil || !granted {
				t.Errorf("AcquireLease turn failed: %v %v", granted, err)
			}
		}
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}
	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "irq/critical/halt", Sender: "ext:watchdog", PayloadJSON: `{"err":"boom"}`})

	waitFor(t, 2*time.Second, "NMI wake while masked", func() bool {
		return runner.turnCount("arch") == 1
	})
	// Wait briefly for OnTurnEnd RAII cleanup
	waitFor(t, 2*time.Second, "turn lease RAII release", func() bool {
		l, err := st.GetLease(ctx, "lock/tmp")
		return err == nil && l.Holder == ""
	})

	// Now unmask: deferred bus/info/ping MUST flush and trigger turn 2!
	if err := st.UpdateAgentMask(ctx, "arch", false); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()
	waitFor(t, 2*time.Second, "deferred non-IRQ flush after unmask", func() bool {
		return runner.turnCount("arch") == 2
	})
	if !strings.Contains(runner.inputsFor("arch")[1].Prompt, "bus/info/ping") {
		t.Fatalf("expected deferred bus/info/ping in turn 2 prompt:\n%s", runner.inputsFor("arch")[1].Prompt)
	}
}
