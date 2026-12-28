package reconcile

import (
	"slices"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func TestHumanACPInboxMasterDoesNotTriggerBroadWait(t *testing.T) {
	f := newWatchFixture(t)
	ctx := t.Context()
	ev, err := f.st.InsertEvent(ctx, store.Event{
		Topic:           "inbox/master",
		EffectiveTarget: "a",
		Sender:          "human:acp",
		GroundingTTL:    8,
		PayloadJSON:     `{"prompt":"waited-acp"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.st.CreateWait(ctx, store.Wait{
		ID:         "w_broad",
		AgentID:    "a",
		ArmedAtSeq: 0,
		AnyFilters: []string{"#"},
		Status:     "armed",
	}); err != nil {
		t.Fatal(err)
	}
	ag, err := f.st.GetAgent(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if cand := f.rec.evaluateAgent(ctx, *ag, 0); cand != nil {
		t.Fatalf("broad wait woke on human:acp event: %+v", cand)
	}

	cli, err := f.st.InsertEvent(ctx, store.Event{
		Topic:           "inbox/master",
		EffectiveTarget: "a",
		Sender:          "human:cli",
		GroundingTTL:    8,
		PayloadJSON:     `{"prompt":"waited-cli"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	ag, err = f.st.GetAgent(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	cand := f.rec.evaluateAgent(ctx, *ag, 0)
	if cand == nil || cand.wakeType != "await_triggered" || len(cand.events) != 1 ||
		cand.events[0].Seq != cli.Seq || cand.events[0].Seq == ev.Seq {
		t.Fatalf("broad wait did not trigger on human:cli event: %+v", cand)
	}
}

func TestHumanACPInboxMasterCommittedBeforeAppendIsNotOrdinaryWake(t *testing.T) {
	f := newWatchFixture(t)
	ctx := t.Context()
	f.tool("aed_watch", `{"subscribe":[{"filter":"#","wake":true}]}`)
	if err := f.st.UpsertAgent(ctx, store.Agent{ID: "b", Preset: "mock", State: "idle"}); err != nil {
		t.Fatal(err)
	}
	if err := f.st.ApplyWatch(ctx, "b", []config.SubscriptionConfig{{Filter: "#", Wake: true}}, nil, nil); err != nil {
		t.Fatal(err)
	}

	ev, err := f.st.InsertEvent(ctx, store.Event{
		Topic:           "inbox/master",
		EffectiveTarget: "a",
		Sender:          "human:acp",
		GroundingTTL:    8,
		PayloadJSON:     `{"prompt":"before-append"}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{"a", "b"} {
		ag, err := f.st.GetAgent(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if cand := f.rec.evaluateAgent(ctx, *ag, 0); cand != nil {
			t.Fatalf("agent %s got ordinary wake candidate for human:acp event: %+v", id, cand)
		}
	}

	audit, err := f.st.GetEventsBySeqs(ctx, []int64{ev.Seq})
	if err != nil || len(audit) != 1 || audit[0].Sender != "human:acp" {
		t.Fatalf("audit event missing: %+v err=%v", audit, err)
	}
	inbox, err := f.st.ListInboxEvents(ctx, "a", 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(inbox, func(e store.Event) bool { return e.Seq == ev.Seq }) {
		t.Fatalf("human:acp event missing from unread inbox: %+v", inbox)
	}

	// human:cli inbox/master must keep ordinary wake semantics.
	cli, err := f.st.InsertEvent(ctx, store.Event{
		Topic:           "inbox/master",
		EffectiveTarget: "a",
		Sender:          "human:cli",
		GroundingTTL:    8,
		PayloadJSON:     `{"prompt":"from-cli"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	ag, err := f.st.GetAgent(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	cand := f.rec.evaluateAgent(ctx, *ag, 0)
	if cand == nil || len(cand.events) != 1 || cand.events[0].Seq != cli.Seq {
		t.Fatalf("human:cli event did not wake ordinarily: %+v", cand)
	}
}
