package reconcile

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func newWaitDeadlineFixture(t *testing.T) (*store.Store, *Reconciler, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.UpsertAgent(t.Context(), store.Agent{
		ID:           "arch",
		Preset:       "mock",
		State:        "idle",
		MaxTurns:     100,
		Capabilities: []string{"sub:#", "wake:#"},
	}); err != nil {
		t.Fatal(err)
	}
	rec := &Reconciler{
		store:       st,
		activeTurns: map[string]*activeTurnState{},
		trigger:     make(chan struct{}, 1),
	}
	return st, rec, path
}

func insertTimedEvent(t *testing.T, st *store.Store, topic, sender string, ttl int, createdAt int64) store.Event {
	t.Helper()
	ev, err := st.InsertEvent(t.Context(), store.Event{
		Topic:        topic,
		Sender:       sender,
		GroundingTTL: ttl,
		PayloadJSON:  `{}`,
		CreatedAt:    createdAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	return *ev
}

func TestEvalWaitPredicateDeadlinePrefersEventsAtOrBeforeCutoff(t *testing.T) {
	const deadline int64 = 10_000
	tests := []struct {
		name       string
		createdAt  int64
		wantEvents int
		wantTimed  bool
	}{
		{name: "late tick with event before deadline", createdAt: deadline - 500, wantEvents: 1},
		{name: "exact deadline boundary", createdAt: deadline, wantEvents: 1},
		{name: "event after deadline times out", createdAt: deadline + 1, wantEvents: 0, wantTimed: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, rec, _ := newWaitDeadlineFixture(t)
			insertTimedEvent(t, st, "bus/done", "ext:ci", 8, tc.createdAt)
			dl := deadline
			w := store.Wait{
				ID:         "w_deadline",
				AgentID:    "arch",
				AnyFilters: []string{"bus/done"},
				DeadlineMS: &dl,
				Status:     "armed",
			}
			matched, evs, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+5_000)
			if !matched {
				t.Fatalf("matched=false, want true (timedOut=%v)", timedOut)
			}
			if timedOut != tc.wantTimed {
				t.Fatalf("timedOut=%v, want %v", timedOut, tc.wantTimed)
			}
			if len(evs) != tc.wantEvents {
				t.Fatalf("len(events)=%d, want %d", len(evs), tc.wantEvents)
			}
		})
	}
}

func TestEvalWaitPredicateDeadlineHonorsFilterSemantics(t *testing.T) {
	const deadline int64 = 10_000
	dl := deadline

	tests := []struct {
		name      string
		wait      store.Wait
		setup     func(t *testing.T, st *store.Store)
		wantMatch bool
		wantTimed bool
	}{
		{
			name: "self event ignored",
			wait: store.Wait{AnyFilters: []string{"bus/done"}},
			setup: func(t *testing.T, st *store.Store) {
				insertTimedEvent(t, st, "bus/done", "agent:arch", 8, deadline-10)
			},
			wantTimed: true,
		},
		{
			name: "ttl exhausted ignored",
			wait: store.Wait{AnyFilters: []string{"bus/done"}},
			setup: func(t *testing.T, st *store.Store) {
				insertTimedEvent(t, st, "bus/done", "ext:ci", 0, deadline-10)
			},
			wantTimed: true,
		},
		{
			name: "all clauses require each event before deadline",
			wait: store.Wait{AllFilters: []string{"bus/a", "bus/b"}},
			setup: func(t *testing.T, st *store.Store) {
				insertTimedEvent(t, st, "bus/a", "ext:ci", 8, deadline-20)
				insertTimedEvent(t, st, "bus/b", "ext:ci", 8, deadline+1)
			},
			wantTimed: true,
		},
		{
			name: "all clauses satisfied before deadline",
			wait: store.Wait{AllFilters: []string{"bus/a", "bus/b"}},
			setup: func(t *testing.T, st *store.Store) {
				insertTimedEvent(t, st, "bus/a", "ext:ci", 8, deadline-20)
				insertTimedEvent(t, st, "bus/b", "ext:ci", 8, deadline)
			},
			wantMatch: true,
		},
		{
			name: "explicit armed_at_seq excludes earlier events",
			wait: store.Wait{AnyFilters: []string{"bus/done"}, ArmedAtSeq: 1},
			setup: func(t *testing.T, st *store.Store) {
				insertTimedEvent(t, st, "bus/done", "ext:ci", 8, deadline-20)
			},
			wantTimed: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, rec, _ := newWaitDeadlineFixture(t)
			tc.setup(t, st)
			w := tc.wait
			w.ID = "w_filter"
			w.AgentID = "arch"
			w.DeadlineMS = &dl
			w.Status = "armed"
			matched, evs, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+1_000)
			if matched != (tc.wantMatch || tc.wantTimed) {
				t.Fatalf("matched=%v, want %v (timedOut=%v, evs=%d)", matched, tc.wantMatch || tc.wantTimed, timedOut, len(evs))
			}
			if timedOut != tc.wantTimed {
				t.Fatalf("timedOut=%v, want %v", timedOut, tc.wantTimed)
			}
			if tc.wantMatch && len(evs) == 0 {
				t.Fatal("expected collected matching events")
			}
		})
	}
}

func TestEvalWaitPredicateDeadlineObligationUsesUpdatedEventTimestamp(t *testing.T) {
	const deadline int64 = 10_000

	t.Run("timely resolve matches", func(t *testing.T) {
		st, rec, _ := newWaitDeadlineFixture(t)
		if err := st.OpenObligation(t.Context(), store.Obligation{
			ID: "obl_1", Issuer: "arch", Assignee: "worker", Title: "t", Status: "open",
		}); err != nil {
			t.Fatal(err)
		}
		claim := insertTimedEvent(t, st, "sys/obligation/obl_1", "agent:worker", 8, deadline-200)
		resolve := insertTimedEvent(t, st, "sys/obligation/obl_1", "agent:worker", 8, deadline-50)
		if _, err := st.TransitionObligation(t.Context(), "obl_1", "resolved", `{"ok":true}`, nil, resolve.Seq); err != nil {
			t.Fatal(err)
		}
		_ = claim
		dl := deadline
		w := store.Wait{
			ID: "w_obl", AgentID: "arch", ObligationIDs: []string{"obl_1"},
			DeadlineMS: &dl, Status: "armed",
		}
		matched, evs, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+1_000)
		if !matched || timedOut {
			t.Fatalf("matched=%v timedOut=%v, want triggered", matched, timedOut)
		}
		found := false
		for _, ev := range evs {
			if ev.Seq == resolve.Seq {
				found = true
			}
			if ev.CreatedAt > deadline {
				t.Fatalf("collected post-deadline event %+v", ev)
			}
		}
		if !found {
			t.Fatal("timely resolve event missing from collected events")
		}
	})

	t.Run("claim before deadline and resolve after deadline times out", func(t *testing.T) {
		st, rec, _ := newWaitDeadlineFixture(t)
		if err := st.OpenObligation(t.Context(), store.Obligation{
			ID: "obl_2", Issuer: "arch", Assignee: "worker", Title: "t", Status: "open",
		}); err != nil {
			t.Fatal(err)
		}
		claim := insertTimedEvent(t, st, "sys/obligation/obl_2", "agent:worker", 8, deadline-200)
		if _, err := st.TransitionObligation(t.Context(), "obl_2", "claimed", `{}`, nil, claim.Seq); err != nil {
			t.Fatal(err)
		}
		resolve := insertTimedEvent(t, st, "sys/obligation/obl_2", "agent:worker", 8, deadline+200)
		if _, err := st.TransitionObligation(t.Context(), "obl_2", "resolved", `{"ok":true}`, nil, resolve.Seq); err != nil {
			t.Fatal(err)
		}
		dl := deadline
		w := store.Wait{
			ID: "w_obl", AgentID: "arch", ObligationIDs: []string{"obl_2"},
			DeadlineMS: &dl, Status: "armed",
		}
		matched, evs, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+1_000)
		if !matched || !timedOut || len(evs) != 0 {
			t.Fatalf("matched=%v timedOut=%v evs=%d, want timeout with no events", matched, timedOut, len(evs))
		}
	})

	t.Run("terminal obligation exact deadline timestamp matches", func(t *testing.T) {
		st, rec, _ := newWaitDeadlineFixture(t)
		if err := st.OpenObligation(t.Context(), store.Obligation{
			ID: "obl_3", Issuer: "arch", Assignee: "worker", Title: "t", Status: "open",
		}); err != nil {
			t.Fatal(err)
		}
		resolve := insertTimedEvent(t, st, "sys/obligation/obl_3", "agent:worker", 8, deadline)
		if _, err := st.TransitionObligation(t.Context(), "obl_3", "resolved", `{"ok":true}`, nil, resolve.Seq); err != nil {
			t.Fatal(err)
		}
		dl := deadline
		w := store.Wait{
			ID: "w_obl", AgentID: "arch", ObligationIDs: []string{"obl_3"},
			DeadlineMS: &dl, Status: "armed",
		}
		matched, _, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+1_000)
		if !matched || timedOut {
			t.Fatalf("matched=%v timedOut=%v, want triggered", matched, timedOut)
		}
	})
}

func TestEvalWaitPredicateDeadlineMixedClauses(t *testing.T) {
	const deadline int64 = 10_000
	for _, resolveAt := range []int64{deadline - 10, deadline + 10} {
		name := "obligation timely"
		wantTimeout := false
		if resolveAt > deadline {
			name = "obligation late"
			wantTimeout = true
		}
		t.Run(name, func(t *testing.T) {
			st, rec, _ := newWaitDeadlineFixture(t)
			insertTimedEvent(t, st, "bus/any", "ext:ci", 8, deadline-30)
			insertTimedEvent(t, st, "bus/all", "ext:ci", 8, deadline-20)
			if err := st.OpenObligation(t.Context(), store.Obligation{
				ID: "obl_m", Issuer: "arch", Assignee: "worker", Title: "t", Status: "open",
			}); err != nil {
				t.Fatal(err)
			}
			resolve := insertTimedEvent(t, st, "sys/obligation/obl_m", "agent:worker", 8, resolveAt)
			if _, err := st.TransitionObligation(t.Context(), "obl_m", "resolved", `{"ok":true}`, nil, resolve.Seq); err != nil {
				t.Fatal(err)
			}
			dl := deadline
			w := store.Wait{
				ID: "w_mix", AgentID: "arch",
				AnyFilters: []string{"bus/any"}, AllFilters: []string{"bus/all"},
				ObligationIDs: []string{"obl_m"},
				DeadlineMS:    &dl, Status: "armed",
			}
			matched, evs, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+1_000)
			if !matched {
				t.Fatalf("matched=false, want timeout/trigger wake")
			}
			if timedOut != wantTimeout {
				t.Fatalf("timedOut=%v, want %v", timedOut, wantTimeout)
			}
			if wantTimeout && len(evs) != 0 {
				t.Fatalf("timeout returned %d events", len(evs))
			}
			if !wantTimeout && len(evs) == 0 {
				t.Fatal("triggered wait returned no events")
			}
		})
	}
}

func TestEvalWaitPredicateDoesNotSwallowDBErrorsAsTimeout(t *testing.T) {
	const deadline int64 = 10_000
	dl := deadline

	t.Run("event query error", func(t *testing.T) {
		st, rec, _ := newWaitDeadlineFixture(t)
		insertTimedEvent(t, st, "bus/done", "ext:ci", 8, deadline-10)
		w := store.Wait{
			ID: "w_err", AgentID: "arch", AnyFilters: []string{"bus/done"},
			DeadlineMS: &dl, Status: "armed",
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		matched, evs, timedOut := rec.evalWaitPredicate(ctx, w, deadline+1_000)
		if matched || timedOut || len(evs) != 0 {
			t.Fatalf("matched=%v timedOut=%v evs=%d, want silent no-wake on DB error", matched, timedOut, len(evs))
		}
	})

	t.Run("obligation query error", func(t *testing.T) {
		st, rec, path := newWaitDeadlineFixture(t)
		if err := st.OpenObligation(t.Context(), store.Obligation{
			ID: "obl_err", Issuer: "arch", Assignee: "worker", Title: "t", Status: "resolved",
		}); err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.Exec(`DROP TABLE obligations`); err != nil {
			t.Fatal(err)
		}
		w := store.Wait{
			ID: "w_err", AgentID: "arch", ObligationIDs: []string{"obl_err"},
			DeadlineMS: &dl, Status: "armed",
		}
		matched, evs, timedOut := rec.evalWaitPredicate(t.Context(), w, deadline+1_000)
		if matched || timedOut || len(evs) != 0 {
			t.Fatalf("matched=%v timedOut=%v evs=%d, want silent no-wake on DB error", matched, timedOut, len(evs))
		}
	})
}

func TestMissingObligationStillTimesOut(t *testing.T) {
	_, rec, _ := newWaitDeadlineFixture(t)
	dl := int64(100)
	w := store.Wait{AgentID: "arch", ObligationIDs: []string{"missing"}, DeadlineMS: &dl}
	for _, now := range []int64{99, 100} {
		matched, _, timedOut := rec.evalWaitPredicate(t.Context(), w, now)
		if matched != (now >= dl) || timedOut != matched {
			t.Fatalf("now=%d matched=%t timeout=%t", now, matched, timedOut)
		}
	}
}

func TestAwaitOverlappingEvidenceInSequence(t *testing.T) {
	s, r, _ := newWaitDeadlineFixture(t)
	insertTimedEvent(t, s, "bus/test", "ext:ci", 8, 1)
	insertTimedEvent(t, s, "inbox/master", "human:acp", 8, 2)
	insertTimedEvent(t, s, "sys/obligation/x", "agent:arch", 8, 3)
	insertTimedEvent(t, s, "sys/obligation/x", "agent:w", 0, 4)
	insertTimedEvent(t, s, "bus/zero", "ext:ci", 0, 5)
	insertTimedEvent(t, s, "bus/test", "ext:ci", 8, 6)
	if e := s.OpenObligation(t.Context(), store.Obligation{ID: "x", Issuer: "arch", Assignee: "w", Status: "blocked", UpdatedSeq: 4}); e != nil {
		t.Fatal(e)
	}
	ok, evs, to := r.evalWaitPredicate(t.Context(), store.Wait{AgentID: "arch", AnyFilters: []string{"#"}, AllFilters: []string{"bus/#", "bus/test"}, ObligationIDs: []string{"x", "x"}}, 7)
	if !ok || to || len(evs) != 3 || evs[0].Seq != 1 || evs[1].Seq != 4 || evs[2].Seq != 6 {
		t.Fatal(evs, ok, to)
	}
}
