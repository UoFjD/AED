package reconcile_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func addDynamicAgent(t *testing.T, st *store.Store, id, parentID string, maxTurns int, subs []config.SubscriptionConfig) {
	t.Helper()
	ctx := context.Background()
	parent, err := st.GetAgent(ctx, parentID)
	if err != nil {
		t.Fatalf("get parent %s: %v", parentID, err)
	}
	if err := st.UpsertAgent(ctx, store.Agent{
		ID:           id,
		ParentID:     parentID,
		Preset:       "mock",
		Host:         "local",
		WorktreeMode: "shared",
		WorktreePath: parent.WorktreePath,
		State:        "idle",
		MaxTurns:     maxTurns,
		CreatedAt:    time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert dynamic agent %s: %v", id, err)
	}
	if err := st.ApplyWatch(ctx, id, subs, nil, nil); err != nil {
		t.Fatalf("watch dynamic agent %s: %v", id, err)
	}
}

func waitForStaticPause(t *testing.T, st *store.Store, rec *reconcile.Reconciler, agentID string, turnsUsed int) {
	t.Helper()
	waitFor(t, 3*time.Second, fmt.Sprintf("static agent %s paused at %d turns", agentID, turnsUsed), func() bool {
		ag, err := st.GetAgent(context.Background(), agentID)
		if err != nil {
			return false
		}
		_, _, _, running := rec.ActiveTurn(agentID)
		return ag.State == "idle" && ag.TurnsUsed == turnsUsed && !running
	})
}

func TestStaticMaxTurnsPausesWithArmedWaitAndResumesOnce(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			MaxTurns:      1,
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	var expired atomic.Int32
	rec.SetOnAgentExpired(func(ctx context.Context, ag store.Agent) {
		if ag.ID == "arch" {
			expired.Add(1)
		}
	})

	starts := make(chan reconcile.TurnInput, 8)
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		if in.TurnNumber == 1 {
			if err := st.CreateWait(ctx, store.Wait{
				ID:         "w_paused_armed",
				AgentID:    "arch",
				ArmedAtSeq: in.StartSeq,
				AnyFilters: []string{"bus/static/done"},
				Status:     "armed",
			}); err != nil {
				t.Errorf("CreateWait: %v", err)
			}
		}
		starts <- in
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"first":true}`,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-starts:
	case <-time.After(3 * time.Second):
		t.Fatal("initial static turn did not start")
	}
	waitForStaticPause(t, st, rec, "arch", 1)

	if got := expired.Load(); got != 0 {
		t.Fatalf("static max_turns exhaustion invoked expiry callback %d times", got)
	}
	waits, err := st.ListArmedWaits(ctx, "arch")
	if err != nil {
		t.Fatal(err)
	}
	if len(waits) != 1 || waits[0].ID != "w_paused_armed" {
		t.Fatalf("static pause did not preserve armed wait: %+v", waits)
	}

	// A wait-triggering event arrives while the static agent is paused.
	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "bus/static/done", Sender: "ext:ci", PayloadJSON: `{"after_pause":"armed_event"}`,
	}); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()
	select {
	case in := <-starts:
		t.Fatalf("static agent ran while paused: %+v", in)
	case <-time.After(200 * time.Millisecond):
	}
	waits, err = st.ListArmedWaits(ctx, "arch")
	if err != nil {
		t.Fatal(err)
	}
	if len(waits) != 1 || waits[0].ID != "w_paused_armed" {
		t.Fatalf("paused static agent consumed/cancelled armed wait: %+v", waits)
	}
	if got := expired.Load(); got != 0 {
		t.Fatalf("static paused reconcile invoked expiry callback %d times", got)
	}

	// Recredit the static agent's turn budget through the existing store API.
	if err := st.AdjustAgentTurns(ctx, "arch", 0, 1, nil); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()

	var resumed reconcile.TurnInput
	select {
	case resumed = <-starts:
	case <-time.After(3 * time.Second):
		t.Fatal("static agent did not resume after recredit")
	}
	if resumed.TurnNumber != 2 {
		t.Fatalf("resumed turn number = %d, want 2", resumed.TurnNumber)
	}
	if !strings.Contains(resumed.Prompt, `type="await_triggered"`) || !strings.Contains(resumed.Prompt, "armed_event") {
		t.Fatalf("resumed turn missing preserved armed wait event:\n%s", resumed.Prompt)
	}
	waitForStaticPause(t, st, rec, "arch", 2)

	waits, err = st.ListArmedWaits(ctx, "arch")
	if err != nil {
		t.Fatal(err)
	}
	if len(waits) != 0 {
		t.Fatalf("resumed turn did not consume armed wait: %+v", waits)
	}
	if got := expired.Load(); got != 0 {
		t.Fatalf("resumed static exhaustion invoked expiry callback %d times", got)
	}

	rec.TriggerReconcile()
	select {
	case in := <-starts:
		t.Fatalf("static agent resumed more than once: %+v", in)
	case <-time.After(200 * time.Millisecond):
	}
	if got := runner.turnCount("arch"); got != 2 {
		t.Fatalf("static agent turns = %d, want exactly 2", got)
	}
}

func TestStaticMaxTurnsPausesAndResumesQueuedSubscriptionEventOnce(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			MaxTurns:      1,
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	st, hb, rec, runner := setupReconcilerEnv(t, 20, agents)
	ctx := context.Background()

	var expired atomic.Int32
	rec.SetOnAgentExpired(func(ctx context.Context, ag store.Agent) {
		if ag.ID == "arch" {
			expired.Add(1)
		}
	})

	starts := make(chan reconcile.TurnInput, 8)
	runner.handler = func(ctx context.Context, in reconcile.TurnInput) (*reconcile.TurnOutput, error) {
		starts <- in
		return &reconcile.TurnOutput{StopReason: "end_turn"}, nil
	}

	if _, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"first":true}`,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-starts:
	case <-time.After(3 * time.Second):
		t.Fatal("initial static turn did not start")
	}
	waitForStaticPause(t, st, rec, "arch", 1)

	before, err := st.GetAgent(ctx, "arch")
	if err != nil {
		t.Fatal(err)
	}
	if got := expired.Load(); got != 0 {
		t.Fatalf("static max_turns exhaustion invoked expiry callback %d times", got)
	}

	// A new subscription event arrives while the static agent is paused.
	ev, err := hb.Ingress(ctx, hub.IngressRequest{
		Topic: "inbox/arch", Sender: "human:cli", PayloadJSON: `{"queued_while_paused":"paused_event"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()
	select {
	case in := <-starts:
		t.Fatalf("static agent ran while paused: %+v", in)
	case <-time.After(200 * time.Millisecond):
	}
	afterPaused, err := st.GetAgent(ctx, "arch")
	if err != nil {
		t.Fatal(err)
	}
	if afterPaused.State != "idle" || afterPaused.LastWakeEvalSeq != before.LastWakeEvalSeq || afterPaused.LastInboxAckSeq != before.LastInboxAckSeq {
		t.Fatalf("paused static agent state/cursors changed: before=%+v after=%+v", before, afterPaused)
	}
	delivered, err := st.ListWakeDeliveredSince(ctx, "arch", ev.Event.Seq-1)
	if err != nil {
		t.Fatal(err)
	}
	if delivered[ev.Event.Seq] {
		t.Fatalf("paused static agent consumed wake for seq %d", ev.Event.Seq)
	}
	if got := expired.Load(); got != 0 {
		t.Fatalf("static paused reconcile invoked expiry callback %d times", got)
	}

	if err := st.AdjustAgentTurns(ctx, "arch", 0, 1, nil); err != nil {
		t.Fatal(err)
	}
	rec.TriggerReconcile()

	var resumed reconcile.TurnInput
	select {
	case resumed = <-starts:
	case <-time.After(3 * time.Second):
		t.Fatal("static agent did not resume after recredit")
	}
	if resumed.TurnNumber != 2 {
		t.Fatalf("resumed turn number = %d, want 2", resumed.TurnNumber)
	}
	if !strings.Contains(resumed.Prompt, "paused_event") {
		t.Fatalf("resumed turn missing event received while paused:\n%s", resumed.Prompt)
	}
	waitForStaticPause(t, st, rec, "arch", 2)
	if got := expired.Load(); got != 0 {
		t.Fatalf("resumed static exhaustion invoked expiry callback %d times", got)
	}
	delivered, err = st.ListWakeDeliveredSince(ctx, "arch", ev.Event.Seq-1)
	if err != nil {
		t.Fatal(err)
	}
	if !delivered[ev.Event.Seq] {
		t.Fatalf("resumed turn did not deliver queued wake seq %d", ev.Event.Seq)
	}

	rec.TriggerReconcile()
	select {
	case in := <-starts:
		t.Fatalf("static agent resumed more than once: %+v", in)
	case <-time.After(200 * time.Millisecond):
	}
	if got := runner.turnCount("arch"); got != 2 {
		t.Fatalf("static agent turns = %d, want exactly 2", got)
	}
}
