package reconcile

import (
	"context"
	"github.com/aed-runtime/aed/internal/hub"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func openStallObligation(t *testing.T, st *store.Store, id, issuer, assignee string) {
	t.Helper()
	if err := st.OpenObligation(context.Background(), store.Obligation{
		ID:         id,
		Issuer:     issuer,
		Assignee:   assignee,
		Title:      "stalled work",
		SpecJSON:   `{}`,
		Status:     "open",
		CreatedSeq: 1,
		UpdatedSeq: 1,
	}); err != nil {
		t.Fatal(err)
	}
}

func armStallWait(t *testing.T, st *store.Store, id, agentID string, anyFilters, obligationIDs []string) {
	t.Helper()
	if err := st.CreateWait(context.Background(), store.Wait{
		ID:            id,
		AgentID:       agentID,
		ArmedAtSeq:    0,
		AnyFilters:    anyFilters,
		ObligationIDs: obligationIDs,
		Status:        "armed",
	}); err != nil {
		t.Fatal(err)
	}
}

func deadlockAlerts(t *testing.T, st *store.Store) []store.Event {
	t.Helper()
	evs, err := st.ListEventsSince(context.Background(), "irq/critical/quiescent_deadlock", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

func TestDeadlockWithOtherWaits(t *testing.T) {
	for _, tc := range []struct {
		name, assignee, waiter            string
		barrier, closeBeforeConfirm, want bool
	}{
		{"unrelated", "lsu", "arch", false, false, true},
		{"worker waiting", "lsu", "lsu", false, false, false},
		{"issuer awaiting closure", "lsu", "arch", true, false, true},
		{"closed before confirmation", "lsu", "arch", false, true, false},
		{"external", "ext:ci", "arch", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, r, _ := newWaitDeadlineFixture(t)
			ctx := t.Context()
			if err := st.UpsertAgent(ctx, store.Agent{ID: "lsu", Preset: "mock", State: "idle", MaxTurns: 10}); err != nil {
				t.Fatal(err)
			}
			h, err := hub.New(&config.Config{}, st, config.Paths{MQTTTokenFile: filepath.Join(t.TempDir(), "token")})
			if err != nil {
				t.Fatal(err)
			}
			r.baseCtx, r.hub = ctx, h
			if _, err := st.ForceSetMaster(ctx, "arch"); err != nil {
				t.Fatal(err)
			}
			openStallObligation(t, st, "work", "arch", tc.assignee)
			if tc.barrier {
				armStallWait(t, st, "w", tc.waiter, nil, []string{"work"})
			} else {
				armStallWait(t, st, "w", tc.waiter, []string{"bus/other"}, nil)
			}
			ids, waiting, n, err := st.DeadlockCandidates(ctx)
			if err != nil || !waiting || n != 1 || (len(ids) == 1) != (tc.want || tc.closeBeforeConfirm) {
				t.Fatalf("ids=%v waiting=%v total=%d err=%v", ids, waiting, n, err)
			}
			if tc.closeBeforeConfirm {
				if _, err := st.TransitionObligation(ctx, "work", "resolved", "{}", nil, 2); err != nil {
					t.Fatal(err)
				}
			}
			// Confirm the original snapshot twice, without waiting for a timer.
			for range 2 {
				r.confirmAndEmitDeadlock("work", []string{"work"})
			}
			evs := deadlockAlerts(t, st)
			if !tc.want {
				if len(evs) != 0 {
					t.Fatal(evs)
				}
				return
			}
			if len(evs) != 1 || evs[0].GroundingTTL != 0 || !strings.Contains(evs[0].PayloadJSON, "work") {
				t.Fatal(evs)
			}
			ag, err := st.GetAgent(ctx, "arch")
			if err != nil || r.evaluateAgent(ctx, *ag, 0) != nil {
				t.Fatalf("notice woke master: %v", err)
			}
		})
	}
}
