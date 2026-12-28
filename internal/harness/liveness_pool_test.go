package harness_test

import (
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/reconcile"
)

func TestPromptUpdateVisibleBeforeTranscriptFlush(t *testing.T) {
	pool, st, _, _ := newRecoveryTestPool(t, "liveness")
	ctx := t.Context()
	if err := pool.StartAgent(ctx, "arch"); err != nil {
		t.Fatal(err)
	}
	turn, err := st.StartTurn(ctx, "arch", []int64{1}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}

	var snapshots []harness.AdapterStatus
	_, err = pool.RunTurn(ctx, reconcile.TurnInput{
		TurnID:     turn.ID,
		AgentID:    "arch",
		TurnNumber: 1,
		Prompt:     "hello",
		OnUpdate: func(any) {
			snapshots = append(snapshots, pool.AdapterStatuses()["arch"])
		},
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if len(snapshots) != 2 {
		t.Fatalf("OnUpdate calls = %d, want 2 (buffered thought + text)", len(snapshots))
	}
	for i, s := range snapshots {
		if s.ActiveTurnID != turn.ID || s.PromptStartedAt <= 0 || s.LastUpdateAt <= 0 {
			t.Fatalf("update %d liveness = %+v, want active turn %d with timestamps", i, s, turn.ID)
		}
		if s.LastUpdateAt < s.PromptStartedAt {
			t.Fatalf("update %d last update %d before prompt start %d", i, s.LastUpdateAt, s.PromptStartedAt)
		}
	}
	if snapshots[1].LastUpdateAt < snapshots[0].LastUpdateAt {
		t.Fatalf("last update regressed: %+v", snapshots)
	}

	after := pool.AdapterStatuses()["arch"]
	if after.ActiveTurnID != 0 || after.PromptStartedAt != 0 || after.LastUpdateAt != 0 {
		t.Fatalf("teardown left stale liveness: %+v", after)
	}
	if strings.Contains(strings.Join([]string{after.RequestedModel, after.Selection, after.FailureStage, after.Stderr}, " "), "hello") {
		t.Fatalf("diagnostics leaked prompt content: %+v", after)
	}
}
