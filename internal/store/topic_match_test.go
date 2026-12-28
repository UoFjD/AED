package store_test

import (
	"context"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestListEventsSinceTopicMatchExcludesDollarRootWildcard(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// Deterministic order: excluded $-prefixed events first, ordinary marker last.
	if _, err := st.InsertEvent(ctx, store.Event{Topic: "$SYS/state", Sender: "agent:test", PayloadJSON: `{"kind":"sys"}`}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.InsertEvent(ctx, store.Event{Topic: "$private/value", Sender: "agent:test", PayloadJSON: `{"kind":"private"}`}); err != nil {
		t.Fatal(err)
	}
	marker, err := st.InsertEvent(ctx, store.Event{Topic: "bus/marker", Sender: "agent:test", PayloadJSON: `{"kind":"marker"}`})
	if err != nil {
		t.Fatal(err)
	}

	root, err := st.ListEventsSince(ctx, "#", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(root) != 1 || root[0].Seq != marker.Seq || root[0].Topic != "bus/marker" {
		t.Fatalf("ListEventsSince(#) = %+v, want only ordinary marker %+v", root, marker)
	}
	rootLimited, err := st.ListEventsSince(ctx, "#", 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(rootLimited) != 1 || rootLimited[0].Seq != marker.Seq {
		t.Fatalf("ListEventsSince(#, limit=1) = %+v, want marker %+v", rootLimited, marker)
	}

	sys, err := st.ListEventsSince(ctx, "$SYS/#", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(sys) != 1 || sys[0].Topic != "$SYS/state" {
		t.Fatalf("ListEventsSince($SYS/#) = %+v, want only $SYS/state", sys)
	}

	bus, err := st.ListEventsSince(ctx, "bus/#", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(bus) != 1 || bus[0].Seq != marker.Seq {
		t.Fatalf("ListEventsSince(bus/#) = %+v, want only marker", bus)
	}

	all, err := st.ListEventsSince(ctx, "", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || all[0].Topic != "$SYS/state" || all[1].Topic != "$private/value" || all[2].Topic != "bus/marker" {
		t.Fatalf("ListEventsSince(empty) = %+v, want all three events in order", all)
	}
}
