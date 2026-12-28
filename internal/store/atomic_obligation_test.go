package store_test

import (
	"context"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestTransitionObligationWithEventGuardsStaleStatus(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.OpenObligation(ctx, store.Obligation{
		ID: "obl_stale", Issuer: "arch", Assignee: "worker", Title: "guard status",
		Status: "open", CreatedSeq: 1, UpdatedSeq: 1,
	}); err != nil {
		t.Fatal(err)
	}

	ev := store.Event{Topic: "sys/obligation/obl_stale", Sender: "agent:worker", PayloadJSON: `{"action":"resolve"}`}
	if _, _, err := st.TransitionObligationWithEvent(ctx, "obl_stale", "claimed", "resolved", `{"ok":true}`, nil, ev); err == nil {
		t.Fatal("expected stale expected status to fail")
	}
	obl, err := st.GetObligation(ctx, "obl_stale")
	if err != nil {
		t.Fatal(err)
	}
	if obl.Status != "open" || obl.ResultJSON != "" || obl.UpdatedSeq != 1 {
		t.Fatalf("failed stale transition mutated obligation: %+v", obl)
	}
	evs, err := st.ListAllEventsSince(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("failed stale transition left events: %+v", evs)
	}

	updated, inserted, err := st.TransitionObligationWithEvent(ctx, "obl_stale", "open", "resolved", `{"ok":true}`, nil, ev)
	if err != nil {
		t.Fatalf("valid transition failed: %v", err)
	}
	if inserted == nil || inserted.Seq <= 0 || updated.UpdatedSeq != inserted.Seq {
		t.Fatalf("updated=%+v inserted=%+v", updated, inserted)
	}
	evs, err = st.ListAllEventsSince(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != inserted.Seq {
		t.Fatalf("events = %+v, want seq %d", evs, inserted.Seq)
	}

	// Reusing the old expected status must not transition again or emit another event.
	if _, _, err := st.TransitionObligationWithEvent(ctx, "obl_stale", "open", "cancelled", "", nil, ev); err == nil {
		t.Fatal("expected second transition with stale status to fail")
	}
	obl, err = st.GetObligation(ctx, "obl_stale")
	if err != nil {
		t.Fatal(err)
	}
	if obl.Status != "resolved" || obl.UpdatedSeq != inserted.Seq {
		t.Fatalf("stale retry mutated obligation: %+v", obl)
	}
	evs, err = st.ListAllEventsSince(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("stale retry left extra events: %+v", evs)
	}
}
