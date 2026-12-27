package store

import (
	"path/filepath"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
)

func TestLegacySubscriptionMigration(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = st.UpsertAgent(ctx, Agent{ID: "a", Preset: "mock", State: "idle"}); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if _, err = st.InsertEvent(ctx, Event{Topic: "bus/x", Sender: "ext:test", GroundingTTL: 8}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = st.wdb.Exec(`
		DROP TABLE subscriptions;
		CREATE TABLE subscriptions(
		  agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
		  topic_filter TEXT NOT NULL, wake INTEGER NOT NULL DEFAULT 0,
		  created_seq INTEGER NOT NULL, PRIMARY KEY(agent_id,topic_filter));
		INSERT INTO subscriptions VALUES ('a','bus/#',1,5),('a','other',0,3);`)
	if err != nil {
		t.Fatal(err)
	}
	if err = st.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		subs, err := s.ListSubscriptions(ctx, "a")
		if err != nil || len(subs) != 2 {
			t.Fatalf("open %d: %+v %v", i, subs, err)
		}
		wake, passive := subs[0], subs[1]
		if !wake.Wake || wake.CreatedSeq != 5 || wake.WakeSinceSeq == nil || *wake.WakeSinceSeq != 5 ||
			passive.CreatedSeq != 3 || passive.Wake || passive.WakeSinceSeq != nil {
			t.Fatalf("open %d: %+v %v", i, subs, err)
		}
		evs, err := s.ListInboxEvents(ctx, "a", 50, false)
		if err != nil || len(evs) != 1 || evs[0].Seq != 6 {
			t.Fatalf("migrated inbox: %+v %v", evs, err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWatchReadSnapshotAcrossRegistration(t *testing.T) {
	ctx := t.Context()
	s, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.UpsertAgent(ctx, Agent{ID: "a", State: "idle", Preset: "mock"}); err != nil {
		t.Fatal(err)
	}
	tx, err := s.rdb.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	before, err := readWatch(ctx, tx, "a")
	if err != nil || len(before.Subscriptions) != 0 {
		t.Fatalf("initial watch: %+v %v", before, err)
	}
	// Commit a registration and an event between the two reads, with no timer.
	if err = s.ApplyWatch(ctx, "a", []config.SubscriptionConfig{{Filter: "bus/#", Wake: true}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	ev, err := s.InsertEvent(ctx, Event{Topic: "bus/x", Sender: "ext:test", GroundingTTL: 8})
	if err != nil {
		t.Fatal(err)
	}
	old, err := listAllEventsSince(ctx, tx, 0)
	if err != nil || len(old) != 0 {
		t.Fatalf("old snapshot saw new event: %+v %v", old, err)
	}
	w, events, _, err := s.ReadWakeScan(ctx, "a", 0)
	if err != nil || len(w.Subscriptions) != 1 || len(events) != 1 || events[0].Seq != ev.Seq {
		t.Fatalf("new snapshot: %+v %+v %v", w, events, err)
	}
}
