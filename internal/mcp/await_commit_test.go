package mcp_test

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func TestAwaitEmitFailurePreservesWait(t *testing.T) {
	for _, tc := range []struct{ name, table, reason string }{
		{"reject_event", "events", "reject_events"},
		{"reject_wait", "waits", "reject_waits"},
		{"reject_commit", "", "FOREIGN KEY constraint failed"},
		{"stale_fence", "", "ESTALE"},
		{"forbidden_topic", "", "EPERM"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			srv, st, hb, tcx, _, ws := setupMCP(t)
			if err := st.CreateWait(ctx, store.Wait{ID: "previous", AgentID: "arch", AnyFilters: []string{"bus/previous"}}); err != nil {
				t.Fatal(err)
			}
			emit := map[string]any{"topic": "bus/job/run", "payload": map[string]any{"job": 1}}
			switch tc.name {
			case "stale_fence":
				emit["fence_resource"] = "unheld"
				emit["fence_epoch"] = 1
			case "forbidden_topic":
				emit["topic"] = "sys/reserved"
			default:
				paths, err := config.ResolvePaths(ws)
				if err != nil {
					t.Fatal(err)
				}
				db, err := sql.Open("sqlite", paths.StateDB)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				ddl := "CREATE TRIGGER inject_failure BEFORE INSERT ON " + tc.table + " BEGIN SELECT RAISE(ABORT,'" + tc.reason + "'); END"
				if tc.name == "reject_commit" {
					ddl = `CREATE TABLE deferred_check(agent TEXT REFERENCES agents(id) DEFERRABLE INITIALLY DEFERRED);
						CREATE TRIGGER reject_commit AFTER INSERT ON waits WHEN NEW.id != 'recovery'
						BEGIN INSERT INTO deferred_check VALUES ('absent'); END`
				}
				if _, err = db.Exec(ddl); err != nil {
					t.Fatal(err)
				}
			}
			ch, stop := hb.SubscribeEvents("#")
			defer stop()
			_, err := callJSON(t, srv, "arch", "aed_await", map[string]any{"any_topics": []string{"bus/result"}, "timeout_sec": 30, "emit": emit})
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("expected %s, got %v", tc.reason, err)
			}
			waits, err := st.ListArmedWaits(ctx, "arch")
			if err != nil || len(waits) != 1 || waits[0].ID != "previous" {
				t.Fatalf("previous wait lost: %+v %v", waits, err)
			}
			evs, err := st.ListAllEventsSince(ctx, 0)
			if err != nil || len(evs) != 0 {
				t.Errorf("unexpected events: %+v %v", evs, err)
			}
			select {
			case ev := <-ch:
				t.Errorf("notified before commit: %+v", ev)
			default:
			}
			if tc.name == "reject_commit" {
				if err := st.CreateWait(ctx, store.Wait{ID: "recovery", AgentID: "arch"}); err != nil {
					t.Errorf("writer not reusable: %v", err)
				}
			}
			if tcx.reconciles != 0 {
				t.Error("reconciled a failed call")
			}
		})
	}
}

func TestAwaitEmitVisibleBeforeNotify(t *testing.T) {
	for _, explicitZero := range []bool{false, true} {
		name := "default"
		if explicitZero {
			name = "explicit_zero"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			srv, st, hb, _, _, _ := setupMCP(t)
			if err := st.CreateWait(ctx, store.Wait{ID: "previous", AgentID: "arch"}); err != nil {
				t.Fatal(err)
			}
			var seen int
			hb.OnIngressEvent(func(ev store.Event) {
				if ev.Topic != "inbox/master" {
					return
				}
				seen++
				if ev.EffectiveTarget != "arch" || ev.GroundingTTL != 7 || ev.CausationTurnID == nil || *ev.CausationTurnID != 1 {
					t.Errorf("unexpected routing or cause: %+v", ev)
				}
				waits, err := st.ListArmedWaits(ctx, "arch")
				want := ev.Seq
				if explicitZero {
					want = 0
				}
				if err != nil || len(waits) != 1 || waits[0].ID == "previous" || waits[0].ArmedAtSeq != want || waits[0].ArmedTTL != 8 {
					t.Errorf("wait not ready at notification: %+v %v", waits, err)
				}
			})
			args := map[string]any{"any_topics": []string{"bus/result"}, "timeout_sec": 30, "emit": map[string]any{"topic": "inbox/master", "payload": "job"}}
			if explicitZero {
				args["since_seq"] = 0
			}
			res, err := callJSON(t, srv, "arch", "aed_await", args)
			if err != nil || seen != 1 {
				t.Fatalf("notified %d times: %v", seen, err)
			}
			r := res.(map[string]any)
			want := r["emitted_seq"].(int64)
			if explicitZero {
				want = 0
			}
			if r["armed_at_seq"] != want {
				t.Fatalf("unexpected boundary: %+v", r)
			}
		})
	}
}

func TestAwaitWithoutTurnPreservesWaitOnSeqError(t *testing.T) {
	ctx := t.Context()
	srv, st, _, tc, _, ws := setupMCP(t)
	delete(tc.turns, "arch")
	if err := st.CreateWait(ctx, store.Wait{ID: "prior", AgentID: "arch"}); err != nil {
		t.Fatal(err)
	}
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Break only LatestSeq in the temporary fixture. Wait writes still work.
	if _, err = db.Exec("ALTER TABLE events RENAME TO unavailable_events"); err != nil {
		t.Fatal(err)
	}
	args := map[string]any{"any_topics": []string{"bus/result"}, "timeout_sec": 30}
	if _, err = callJSON(t, srv, "arch", "aed_await", args); err == nil {
		t.Error("silently armed at zero")
	}
	waits, err := st.ListArmedWaits(ctx, "arch")
	if err != nil || len(waits) != 1 || waits[0].ID != "prior" || tc.reconciles != 0 {
		t.Fatalf("changed wait on error: %+v %v", waits, err)
	}
	args["since_seq"] = 0
	if _, err = callJSON(t, srv, "arch", "aed_await", args); err != nil {
		t.Fatal(err)
	}
}
