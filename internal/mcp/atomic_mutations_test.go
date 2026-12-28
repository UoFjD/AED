package mcp_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func openStateDB(t *testing.T, ws string) *sql.DB {
	t.Helper()
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	db, err := sql.Open("sqlite", "file:"+paths.StateDB+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open state db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func installEventFailureTrigger(t *testing.T, db *sql.DB, topicPattern string) {
	t.Helper()
	stmt := fmt.Sprintf(`CREATE TRIGGER inject_event_failure BEFORE INSERT ON events
		WHEN NEW.topic LIKE '%s'
		BEGIN SELECT RAISE(ABORT, 'injected event failure'); END`, topicPattern)
	if _, err := db.Exec(stmt); err != nil {
		t.Fatalf("install trigger: %v", err)
	}
}

func dropEventFailureTrigger(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec(`DROP TRIGGER IF EXISTS inject_event_failure`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
}

func assertNoNotification(t *testing.T, ch <-chan store.Event) {
	t.Helper()
	select {
	case ev := <-ch:
		t.Fatalf("unexpected notification after failed mutation: %+v", ev)
	default:
	}
}

func assertNotification(t *testing.T, ch <-chan store.Event) store.Event {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	default:
		t.Fatal("expected notification after committed mutation")
		return store.Event{}
	}
}

func TestObligationOpenCommitsRowAndEventAtomically(t *testing.T) {
	srv, st, hb, _, _, ws := setupMCP(t)
	ctx := context.Background()
	db := openStateDB(t, ws)

	eventsCh, cancel := hb.SubscribeEvents("sys/obligation/#")
	defer cancel()

	installEventFailureTrigger(t, db, "sys/obligation/%")
	_, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "open", "assignee": "worker", "title": "must roll back",
	})
	if err == nil {
		t.Fatal("expected open to fail when event insert is rejected")
	}
	dropEventFailureTrigger(t, db)

	obls, err := st.ListObligations(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(obls) != 0 {
		t.Fatalf("failed open left obligation rows: %+v", obls)
	}
	evs, err := st.ListAllEventsSince(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("failed open left events: %+v", evs)
	}
	assertNoNotification(t, eventsCh)

	opened, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "open", "assignee": "worker", "title": "committed together",
	})
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	oid, _ := opened.(map[string]any)["id"].(string)
	seq, _ := opened.(map[string]any)["seq"].(int64)
	if oid == "" || seq <= 0 {
		t.Fatalf("unexpected open response: %+v", opened)
	}

	obl, err := st.GetObligation(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	if obl.CreatedSeq != seq || obl.UpdatedSeq != seq {
		t.Fatalf("obligation seqs = created=%d updated=%d, want event seq %d", obl.CreatedSeq, obl.UpdatedSeq, seq)
	}
	evs, err = st.ListEventsSince(ctx, "sys/obligation/"+oid, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != seq {
		t.Fatalf("events = %+v, want one event with seq %d", evs, seq)
	}
	notified := assertNotification(t, eventsCh)
	if notified.Seq != seq || notified.Topic != "sys/obligation/"+oid {
		t.Fatalf("unexpected open notification: %+v", notified)
	}
}

func TestObligationOpenExtSecondaryEventFailureRollsBackEverything(t *testing.T) {
	srv, st, hb, _, _, ws := setupMCP(t)
	ctx := context.Background()
	db := openStateDB(t, ws)

	eventsCh, cancel := hb.SubscribeEvents("#")
	defer cancel()

	installEventFailureTrigger(t, db, "bus/obligation/ext/%")
	_, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "open", "assignee": "ext:ci", "title": "external task",
	})
	if err == nil {
		t.Fatal("expected open to fail when secondary ext event insert is rejected")
	}
	dropEventFailureTrigger(t, db)

	obls, err := st.ListObligations(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(obls) != 0 {
		t.Fatalf("failed ext open left obligation rows: %+v", obls)
	}
	evs, err := st.ListAllEventsSince(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("failed ext open left events: %+v", evs)
	}
	assertNoNotification(t, eventsCh)

	opened, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "open", "assignee": "ext:ci", "title": "external task ok",
	})
	if err != nil {
		t.Fatalf("ext open failed: %v", err)
	}
	oid, _ := opened.(map[string]any)["id"].(string)
	seq, _ := opened.(map[string]any)["seq"].(int64)
	obl, err := st.GetObligation(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	if obl.CreatedSeq != seq || obl.UpdatedSeq != seq {
		t.Fatalf("obligation seqs = created=%d updated=%d, want primary event seq %d", obl.CreatedSeq, obl.UpdatedSeq, seq)
	}
	primary, err := st.ListEventsSince(ctx, "sys/obligation/"+oid, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	ext, err := st.ListEventsSince(ctx, "bus/obligation/ext/ci", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(primary) != 1 || primary[0].Seq != seq {
		t.Fatalf("primary events = %+v, want seq %d", primary, seq)
	}
	if len(ext) != 1 || ext[0].Seq <= seq {
		t.Fatalf("secondary ext events = %+v, want seq > %d", ext, seq)
	}
	first := assertNotification(t, eventsCh)
	second := assertNotification(t, eventsCh)
	if first.Seq != seq || second.Seq != ext[0].Seq {
		t.Fatalf("unexpected notification order: first=%+v second=%+v", first, second)
	}
}

func TestObligationTransitionAtomicEventFailureAndSuccessSeq(t *testing.T) {
	srv, st, hb, _, _, ws := setupMCP(t)
	ctx := context.Background()
	db := openStateDB(t, ws)

	opened, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "open", "assignee": "worker", "title": "transition target", "require_clean_git": false,
	})
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	oid := opened.(map[string]any)["id"].(string)
	before, err := st.GetObligation(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}

	eventsCh, cancel := hb.SubscribeEvents("sys/obligation/#")
	defer cancel()

	installEventFailureTrigger(t, db, "sys/obligation/%")
	_, err = callJSON(t, srv, "worker", "aed_obligation", map[string]any{
		"action": "resolve", "id": oid, "result": map[string]any{"ok": true},
	})
	if err == nil {
		t.Fatal("expected resolve to fail when event insert is rejected")
	}
	dropEventFailureTrigger(t, db)

	afterFail, err := st.GetObligation(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	if afterFail.Status != "open" || afterFail.UpdatedSeq != before.UpdatedSeq || afterFail.ResultJSON != before.ResultJSON {
		t.Fatalf("failed transition mutated obligation: before=%+v after=%+v", before, afterFail)
	}
	evs, err := st.ListEventsSince(ctx, "sys/obligation/"+oid, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("failed transition left events: %+v", evs)
	}
	assertNoNotification(t, eventsCh)

	updatedAny, err := callJSON(t, srv, "worker", "aed_obligation", map[string]any{
		"action": "resolve", "id": oid, "result": map[string]any{"ok": true},
	})
	if err != nil {
		t.Fatalf("resolve failed: %v", err)
	}
	if _, ok := updatedAny.(*store.Obligation); !ok {
		t.Fatalf("resolve response type = %T, want *store.Obligation", updatedAny)
	}
	after, err := st.GetObligation(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != "resolved" {
		t.Fatalf("status = %q, want resolved", after.Status)
	}
	evs, err = st.ListEventsSince(ctx, "sys/obligation/"+oid, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 {
		t.Fatalf("expected open + resolve events, got %+v", evs)
	}
	last := evs[len(evs)-1]
	if after.UpdatedSeq != last.Seq {
		t.Fatalf("updated_seq = %d, want resolve event seq %d", after.UpdatedSeq, last.Seq)
	}
	notified := assertNotification(t, eventsCh)
	if notified.Seq != last.Seq {
		t.Fatalf("notification seq = %d, want %d", notified.Seq, last.Seq)
	}
}

func TestSlotCASAndUpdatedEventCommitAtomically(t *testing.T) {
	srv, st, hb, _, _, ws := setupMCP(t)
	ctx := context.Background()
	db := openStateDB(t, ws)

	eventsCh, cancel := hb.SubscribeEvents("bus/slot/#")
	defer cancel()

	installEventFailureTrigger(t, db, "bus/slot/%")
	_, err := callJSON(t, srv, "worker", "aed_slot", map[string]any{
		"key": "rtl/lsu/if", "expected_version": 0,
		"value": map[string]any{"w": 64}, "summary": "v1",
	})
	if err == nil {
		t.Fatal("expected slot create to fail when event insert is rejected")
	}
	dropEventFailureTrigger(t, db)

	if _, err := st.GetSlot(ctx, "rtl/lsu/if"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("failed slot create left a slot: err=%v", err)
	}
	evs, err := st.ListAllEventsSince(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("failed slot create left events: %+v", evs)
	}
	assertNoNotification(t, eventsCh)

	created, err := callJSON(t, srv, "worker", "aed_slot", map[string]any{
		"key": "rtl/lsu/if", "expected_version": 0,
		"value": map[string]any{"w": 64}, "summary": "v1",
	})
	if err != nil {
		t.Fatalf("slot v1 failed: %v", err)
	}
	if created.(map[string]any)["version"] != 1 {
		t.Fatalf("created response = %+v", created)
	}
	evs, err = st.ListEventsSince(ctx, "bus/slot/rtl/lsu/if/updated", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || !strings.Contains(evs[0].PayloadJSON, `"version":1`) {
		t.Fatalf("slot create events = %+v", evs)
	}
	firstEventSeq := evs[0].Seq
	firstNotify := assertNotification(t, eventsCh)
	if firstNotify.Seq != firstEventSeq {
		t.Fatalf("slot notification seq = %d, want %d", firstNotify.Seq, firstEventSeq)
	}

	installEventFailureTrigger(t, db, "bus/slot/%")
	_, err = callJSON(t, srv, "worker", "aed_slot", map[string]any{
		"key": "rtl/lsu/if", "expected_version": 1,
		"value": map[string]any{"w": 128}, "summary": "v2",
	})
	if err == nil {
		t.Fatal("expected slot update to fail when event insert is rejected")
	}
	dropEventFailureTrigger(t, db)

	cur, err := st.GetSlot(ctx, "rtl/lsu/if")
	if err != nil {
		t.Fatal(err)
	}
	if cur.Version != 1 || !strings.Contains(cur.ContentJSON, `"w":64`) {
		t.Fatalf("failed slot update mutated slot: %+v", cur)
	}
	evs, err = st.ListEventsSince(ctx, "bus/slot/rtl/lsu/if/updated", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != firstEventSeq {
		t.Fatalf("failed slot update left extra events: %+v", evs)
	}
	assertNoNotification(t, eventsCh)

	updated, err := callJSON(t, srv, "worker", "aed_slot", map[string]any{
		"key": "rtl/lsu/if", "expected_version": 1,
		"value": map[string]any{"w": 128}, "summary": "v2",
	})
	if err != nil {
		t.Fatalf("slot v2 failed: %v", err)
	}
	if updated.(map[string]any)["version"] != 2 {
		t.Fatalf("updated response = %+v", updated)
	}
	evs, err = st.ListEventsSince(ctx, "bus/slot/rtl/lsu/if/updated", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || !strings.Contains(evs[1].PayloadJSON, `"version":2`) {
		t.Fatalf("slot update events = %+v", evs)
	}
	secondNotify := assertNotification(t, eventsCh)
	if secondNotify.Seq != evs[1].Seq {
		t.Fatalf("slot update notification seq = %d, want %d", secondNotify.Seq, evs[1].Seq)
	}

	// CAS conflict must not insert a slot event or notify.
	_, err = callJSON(t, srv, "worker", "aed_slot", map[string]any{
		"key": "rtl/lsu/if", "expected_version": 1,
		"value": map[string]any{"w": 32}, "summary": "stale",
	})
	if err == nil || !strings.Contains(err.Error(), "[ECAS_CONFLICT]") {
		t.Fatalf("expected [ECAS_CONFLICT], got %v", err)
	}
	evs, err = st.ListEventsSince(ctx, "bus/slot/rtl/lsu/if/updated", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 {
		t.Fatalf("CAS conflict inserted event: %+v", evs)
	}
	assertNoNotification(t, eventsCh)
}
