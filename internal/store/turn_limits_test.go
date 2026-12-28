package store_test

import (
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestWakeCannotConsumeEventsAfterCapReduced(t *testing.T) {
	ctx, st := t.Context(), openTestStore(t)
	if err := st.UpsertAgent(ctx, store.Agent{ID: "arch", State: "idle", MaxTurns: 4, TurnsUsed: 3}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateWait(ctx, store.Wait{ID: "w", AgentID: "arch", Status: "armed"}); err != nil {
		t.Fatal(err)
	}
	// The scheduler evaluated a hit under the old cap just before the change.
	p := store.WakeCommitParams{AgentID: "arch", WaitID: "w", AdvanceWakeSeq: 7}
	if err := st.AdjustStaticTurnLimits(ctx, map[string]int{"arch": -1}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitWakeTurn(ctx, p); err == nil {
		t.Fatal("stale wake bypassed the cap")
	}
	ag, err := st.GetAgent(ctx, "arch")
	if err != nil || ag.LastWakeEvalSeq != 0 {
		t.Fatal(ag, err)
	}
	if err := st.AdjustStaticTurnLimits(ctx, map[string]int{"arch": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitWakeTurn(ctx, p); err != nil {
		t.Fatalf("wait was lost: %v", err)
	}
}

func TestStaticLimitsPreserveAllocationAndRollBackTogether(t *testing.T) {
	ctx, st := t.Context(), openTestStore(t)
	for _, a := range []store.Agent{
		{ID: "arch", State: "idle", MaxTurns: 16, TurnsUsed: 2},
		{ID: "worker", State: "idle", MaxTurns: 8, TurnsUsed: 8},
		{ID: "child", ParentID: "arch", State: "idle", MaxTurns: 3},
	} {
		if err := st.UpsertAgent(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.AllocateTurns(ctx, "arch", 3); err != nil {
		t.Fatal(err)
	}
	if err := st.AdjustStaticTurnLimits(ctx, map[string]int{"worker": 120, "arch": 112}); err != nil {
		t.Fatal(err)
	}
	if err := st.AdjustStaticTurnLimits(ctx, map[string]int{"worker": 1, "child": 1}); err == nil {
		t.Fatal("accepted dynamic agent")
	}
	for id, want := range map[string][2]int{"arch": {2, 125}, "worker": {8, 128}, "child": {0, 3}} {
		a, err := st.GetAgent(ctx, id)
		if err != nil || a.MaxTurns != want[1] || a.TurnsUsed != want[0] {
			t.Fatalf("%s: %+v %v", id, a, err)
		}
	}
}

// A restart with a smaller budget must not forget past child spend when
// a later online increase crosses that spend.
func TestRenewalAfterDescendantsSpentMoreThanNewLimit(t *testing.T) {
	ctx, st := t.Context(), openTestStore(t)
	for _, a := range []store.Agent{
		{ID: "arch", State: "idle", MaxTurns: 10},
		{ID: "dyn", ParentID: "arch", State: "stopped", MaxTurns: 5, TurnsUsed: 5},
		{ID: "arch", State: "idle", MaxTurns: 3},
	} {
		if err := st.UpsertAgent(ctx, a); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.AdjustStaticTurnLimits(ctx, map[string]int{"arch": 3}); err != nil {
		t.Fatal(err)
	}
	a, err := st.GetAgent(ctx, "arch")
	if err != nil || a.MaxTurns != 1 {
		t.Fatalf("configured 6 minus child spend 5: %+v %v", a, err)
	}
}
