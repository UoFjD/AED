package reconcile_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

// P0-2 + P0-3:
// 1. Recovery notice on turn > 1 re-injects <aed-kernel-orientation> AND <recovery-notice>.
// 2. Atomic CommitWakeTurn persists a pending turn; Reconciler.Start replays leftover pending turns after a crash.
func TestP02ReorientationAndP03PendingTurnCrashReplay(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Instructions:  "Coordinate the team cleanly.",
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	// Simulate an agent with turns_used=3 whose session was rebuilt after restart
	_ = st.AdjustAgentTurns(ctx, "arch", 3, 0, nil)
	rec.SetRecoveryNotice("arch", 3)

	// Simulate an atomic CommitWakeTurn persisted right before a daemon crash (status='pending')
	ev, err := st.InsertEvent(ctx, store.Event{
		Topic: "inbox/arch", EffectiveTarget: "arch", Sender: "human:cli", GroundingTTL: 8, PayloadJSON: `{"task":"replay_me"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.CommitWakeTurn(ctx, store.WakeCommitParams{
		AgentID:        "arch",
		TriggerSeqs:    []int64{ev.Seq},
		InheritedTTL:   8,
		AdvanceWakeSeq: ev.Seq,
		WakeType:       "subscription",
	})
	if err != nil {
		t.Fatalf("CommitWakeTurn: %v", err)
	}

	// Reconciler picks up and replays the pending turn cleanly!
	rec.TriggerReconcile()
	waitFor(t, 3*time.Second, "pending turn replayed after simulated crash", func() bool {
		return runner.turnCount("arch") >= 1
	})

	prompt := runner.inputsFor("arch")[0].Prompt
	if !strings.Contains(prompt, "replay_me") {
		t.Fatalf("replayed pending turn missing original trigger payload:\n%s", prompt)
	}
	if !strings.Contains(prompt, "<aed-kernel-orientation") || !strings.Contains(prompt, "<recovery-notice") {
		t.Fatalf("restarted/recovered agent turn > 1 missing orientation or recovery-notice:\n%s", prompt)
	}
}
func TestWaitAndDispatchSingleUse(t *testing.T) {
	s, _, r, _ := setupReconcilerEnv(t, 20, map[string]config.AgentConfig{"arch": {}})
	c := context.Background()
	r.Flatline(c)
	if e := s.CreateWait(c, store.Wait{ID: "w", AgentID: "arch", AnyFilters: []string{"bus/x"}}); e != nil {
		t.Fatal(e)
	}
	p := store.WakeCommitParams{AgentID: "arch", WaitID: "w", WakeType: "await_triggered", InheritedTTL: 3}
	a, e := s.CommitWakeTurn(c, p)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.CommitWakeTurn(c, p); e == nil {
		t.Error("duplicate wait accepted")
	}
	if e = s.MarkTurnRunning(c, a.ID, nil); e != nil {
		t.Fatal(e)
	}
	if e = s.MarkTurnRunning(c, a.ID, nil); e == nil {
		t.Error("double dispatch accepted")
	}
}

func TestRejectDispatchOnWriteFailure(t *testing.T) {
	var path string
	s, _, r, b := setupReconcilerEnv(t, 20, map[string]config.AgentConfig{"arch": {}}, &path)
	db, e := sql.Open("sqlite", path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	if _, e = db.Exec("CREATE TRIGGER test_abort BEFORE UPDATE OF status ON turns WHEN NEW.status='running' BEGIN SELECT RAISE(ABORT,'review'); END"); e != nil {
		t.Fatal(e)
	}
	c := context.Background()
	_, e = s.InsertEvent(c, store.Event{Topic: "inbox/arch", EffectiveTarget: "arch", Sender: "human:cli", GroundingTTL: 8, PayloadJSON: "{}"})
	if e != nil {
		t.Fatal(e)
	}
	r.TriggerReconcile()
	waitFor(t, 2*time.Second, "pending", func() bool { a, _ := s.ListPendingTurns(c, "arch"); return len(a) > 0 || b.turnCount("arch") > 0 })
	time.Sleep(300 * time.Millisecond)
	if b.turnCount("arch") != 0 {
		t.Fatal("ran despite failed write")
	}
	if _, e = db.Exec("DROP TRIGGER test_abort"); e != nil {
		t.Fatal(e)
	}
	r.TriggerReconcile()
	waitFor(t, 2*time.Second, "retry", func() bool { return b.turnCount("arch") == 1 })
}
func TestInterruptedLeaseAndExpiredFence(t *testing.T) {
	s, h, r, _ := setupReconcilerEnv(t, 20, map[string]config.AgentConfig{"arch": {}})
	c := context.Background()
	r.Flatline(c)
	a, e := s.CommitWakeTurn(c, store.WakeCommitParams{AgentID: "arch", WakeType: "subscription", InheritedTTL: 3})
	if e != nil {
		t.Fatal(e)
	}
	if e = s.MarkTurnRunning(c, a.ID, nil); e != nil {
		t.Fatal(e)
	}
	if _, ok, e := s.AcquireLease(c, "test", "arch", "turn", &a.ID, 0, time.Now().UnixMilli()); !ok || e != nil {
		t.Fatal(e)
	}
	m, e := s.MarkInterruptedRunningTurns(c)
	if e != nil || m["arch"] != a.ID {
		t.Fatal(e)
	}
	l, e := s.GetLease(c, "test")
	if e != nil || l.Holder != "" {
		t.Errorf("lease not released: %+v %v", l, e)
	}

	l, ok, e := s.AcquireLease(c, "test2", "arch", "ttl", nil, 1, time.Now().UnixMilli()-5000)
	if !ok || e != nil {
		t.Fatal(e)
	}
	_, e = h.Ingress(c, hub.IngressRequest{Topic: "bus/x", PayloadJSON: "{}", Sender: "agent:arch", CallerAgentID: "arch", FenceResource: "test2", FenceEpoch: &l.Epoch})
	if e == nil || !strings.Contains(e.Error(), "ESTALE") {
		t.Fatalf("expired fence: %v", e)
	}
}
