package reconcile_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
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
