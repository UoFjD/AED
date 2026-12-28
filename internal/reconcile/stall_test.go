package reconcile_test

import (
	"context"
	"strings"
	"testing"
	"time"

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

// R02-B: an unrelated armed wait elsewhere must not suppress notice of a
// stalled obligation whose assignee is local and idle with no wait of its own.
func TestDeadlockReportsStalledObligationDespiteUnrelatedWait(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{
				{Filter: "inbox/arch", Wake: true},
				{Filter: "irq/critical/#", Wake: true},
			},
		},
		"lsu": {},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 50, agents)

	armStallWait(t, st, "w_unrelated", "arch", []string{"bus/unrelated/never"}, nil)
	openStallObligation(t, st, "obl_stalled", "arch", "lsu")
	rec.TriggerReconcile()

	waitFor(t, 4*time.Second, "stalled obligation alert despite unrelated wait", func() bool {
		return len(deadlockAlerts(t, st)) == 1
	})
	ev := deadlockAlerts(t, st)[0]
	if ev.GroundingTTL != 0 {
		t.Fatalf("stalled obligation alert TTL = %d, want 0", ev.GroundingTTL)
	}
	if !strings.Contains(ev.PayloadJSON, "obl_stalled") {
		t.Fatalf("alert payload missing stalled obligation: %s", ev.PayloadJSON)
	}
	if got := runner.turnCount("arch"); got != 0 {
		t.Fatalf("expected TTL 0 notice without automatic wake/redispatch, got %d turns", got)
	}
}

// R02-B: an obligation whose local idle assignee is itself waiting must not be
// reported as stalled while that wait remains armed.
func TestDeadlockSkipsObligationWhenAssignedWorkerIsWaiting(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "irq/critical/#", Wake: true}},
		},
		"lsu": {},
	}
	st, _, rec, _ := setupReconcilerEnv(t, 50, agents)

	armStallWait(t, st, "w_lsu", "lsu", []string{"bus/worker/never"}, nil)
	openStallObligation(t, st, "obl_waiting_worker", "arch", "lsu")
	rec.TriggerReconcile()

	time.Sleep(2300 * time.Millisecond)
	if evs := deadlockAlerts(t, st); len(evs) != 0 {
		t.Fatalf("expected no alert while assigned worker is waiting, got %d", len(evs))
	}
}

// R02-B: an issuer (observer master) waiting for the obligation's closure must
// not suppress notice when the local assignee is idle and has no wait.
func TestDeadlockReportsObligationWhenIssuerWaitsForClosure(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "irq/critical/#", Wake: true}},
		},
		"lsu": {},
	}
	st, _, rec, runner := setupReconcilerEnv(t, 50, agents)

	armStallWait(t, st, "w_issuer", "arch", nil, []string{"obl_observed"})
	openStallObligation(t, st, "obl_observed", "arch", "lsu")
	rec.TriggerReconcile()

	waitFor(t, 4*time.Second, "stalled obligation alert while issuer awaits closure", func() bool {
		return len(deadlockAlerts(t, st)) == 1
	})
	ev := deadlockAlerts(t, st)[0]
	if ev.GroundingTTL != 0 {
		t.Fatalf("stalled obligation alert TTL = %d, want 0", ev.GroundingTTL)
	}
	if got := runner.turnCount("arch"); got != 0 {
		t.Fatalf("expected TTL 0 notice without waking observer master, got %d turns", got)
	}
}

// R02-B: closing the stalled obligation during the confirmation grace period
// must cancel the alert; current IDs are rechecked at confirmation.
func TestDeadlockClosureBeforeConfirmSuppressesAlert(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "irq/critical/#", Wake: true}},
		},
		"lsu": {},
	}
	st, _, rec, _ := setupReconcilerEnv(t, 50, agents)
	ctx := context.Background()

	armStallWait(t, st, "w_unrelated", "arch", []string{"bus/unrelated/never"}, nil)
	openStallObligation(t, st, "obl_closed_early", "arch", "lsu")
	rec.TriggerReconcile()

	time.Sleep(250 * time.Millisecond)
	if _, err := st.TransitionObligation(ctx, "obl_closed_early", "resolved", `{"ok":true}`, nil, 2); err != nil {
		t.Fatal(err)
	}

	time.Sleep(2200 * time.Millisecond)
	if evs := deadlockAlerts(t, st); len(evs) != 0 {
		t.Fatalf("expected no alert after closure before confirmation, got %d", len(evs))
	}
}

// R02-B: the same stalled obligation set must alert only once despite repeated
// reconcile passes and active waits elsewhere.
func TestDeadlockStalledObligationDeduplicatesAlerts(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "irq/critical/#", Wake: true}},
		},
		"lsu": {},
	}
	st, _, rec, _ := setupReconcilerEnv(t, 50, agents)

	armStallWait(t, st, "w_unrelated", "arch", []string{"bus/unrelated/never"}, nil)
	openStallObligation(t, st, "obl_once", "arch", "lsu")
	rec.TriggerReconcile()

	waitFor(t, 4*time.Second, "stalled obligation alert", func() bool {
		return len(deadlockAlerts(t, st)) == 1
	})
	rec.TriggerReconcile()
	rec.TriggerReconcile()
	time.Sleep(2300 * time.Millisecond)
	if evs := deadlockAlerts(t, st); len(evs) != 1 {
		t.Fatalf("expected exactly one alert for same stalled obligation set, got %d", len(evs))
	}
}

// R02-B: external assignees are excluded when the system has active waits.
func TestDeadlockExcludesExternalAssigneeWhenSystemHasWaits(t *testing.T) {
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "irq/critical/#", Wake: true}},
		},
		"lsu": {},
	}
	st, _, rec, _ := setupReconcilerEnv(t, 50, agents)

	armStallWait(t, st, "w_unrelated", "arch", []string{"bus/unrelated/never"}, nil)
	openStallObligation(t, st, "obl_external", "arch", "ext:ci")
	rec.TriggerReconcile()

	time.Sleep(2300 * time.Millisecond)
	if evs := deadlockAlerts(t, st); len(evs) != 0 {
		t.Fatalf("expected external assignee to be excluded while waits exist, got %d alerts", len(evs))
	}
}
