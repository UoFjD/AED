package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestStoreSlotCASAndTopLevelDiff(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	const key = "rtl/lsu/ports"
	write := func(version int, value, summary, sender string) (*store.Slot, store.SlotDiff, *store.Event, error) {
		return st.UpsertSlotCASWithEvent(ctx, key, version, value, summary, sender, nil,
			store.Event{Topic: "bus/slot/" + key + "/updated", Sender: sender})
	}
	slot, diff, _, err := write(0, `{"width":64,"stages":2}`, "init ports", "agent:lsu")
	if err != nil {
		t.Fatalf("initial slot CAS failed: %v", err)
	}
	if slot.Version != 1 {
		t.Fatalf("version = %d, want 1", slot.Version)
	}
	if len(diff.Added) != 2 {
		t.Fatalf("diff.Added = %v, want 2 keys", diff.Added)
	}

	// Wrong expected_version must return ErrCASConflict with latest slot
	cur, _, _, err := write(0, `{"width":32}`, "stale write", "agent:arch")
	if !errors.Is(err, store.ErrCASConflict) {
		t.Fatalf("err = %v, want ErrCASConflict", err)
	}
	if cur == nil || cur.Version != 1 || cur.UpdatedBy != "agent:lsu" {
		t.Fatalf("conflict returned wrong current slot: %+v", cur)
	}

	// Valid CAS update computes added/changed/removed
	slot2, diff2, _, err := write(1, `{"width":128,"bypass":true}`, "widen to 128", "agent:lsu")
	if err != nil {
		t.Fatalf("second slot CAS failed: %v", err)
	}
	if slot2.Version != 2 {
		t.Fatalf("version = %d, want 2", slot2.Version)
	}
	if len(diff2.Changed) != 1 || diff2.Changed[0] != "width" ||
		len(diff2.Added) != 1 || diff2.Added[0] != "bypass" ||
		len(diff2.Removed) != 1 || diff2.Removed[0] != "stages" {
		t.Fatalf("unexpected diff2: %+v", diff2)
	}
}

func TestStoreLeasesMonotonicEpochAndTurnRAII(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Now().UnixMilli()

	// Acquire turn lease
	if err := st.UpsertAgent(ctx, store.Agent{ID: "lsu", State: "running", MaxTurns: 10}); err != nil {
		t.Fatal(err)
	}
	turn, err := st.StartTurn(ctx, "lsu", nil, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	turnID := turn.ID
	l1, granted, err := st.AcquireLease(ctx, "lock/rtl/lsu", "lsu", "turn", &turnID, 0, now)
	if err != nil || !granted {
		t.Fatalf("AcquireLease 1 failed: granted=%v err=%v", granted, err)
	}
	if l1.Epoch != 1 {
		t.Fatalf("epoch = %d, want 1", l1.Epoch)
	}

	// Competing agent denied while held
	cur, granted, err := st.AcquireLease(ctx, "lock/rtl/lsu", "arch", "ttl", nil, 60, now)
	if err != nil || granted {
		t.Fatalf("expected arch acquire to be denied: granted=%v err=%v", granted, err)
	}
	if cur.Holder != "lsu" || cur.Epoch != 1 {
		t.Fatalf("unexpected current holder: %+v", cur)
	}

	// RAII turn release clears holder but preserves monotonic epoch
	if _, err := st.EndTurn(ctx, turnID, nil, 0, 0, 0, "end_turn"); err != nil {
		t.Fatal(err)
	}
	released, err := st.GetLease(ctx, "lock/rtl/lsu")
	if err != nil || released.Holder != "" || released.Epoch != 1 {
		t.Fatalf("release = %+v, %v", released, err)
	}

	// Next acquire must get epoch == 2
	l2, granted, err := st.AcquireLease(ctx, "lock/rtl/lsu", "arch", "ttl", nil, 1, now)
	if err != nil || !granted || l2.Epoch != 2 {
		t.Fatalf("re-acquire failed: l2=%+v granted=%v err=%v", l2, granted, err)
	}

	// Expired TTL lease can be acquired by another agent with epoch == 3
	l3, granted, err := st.AcquireLease(ctx, "lock/rtl/lsu", "lsu", "ttl", nil, 60, now+5000)
	if err != nil || !granted || l3.Epoch != 3 || l3.Holder != "lsu" {
		t.Fatalf("expired acquire failed: l3=%+v granted=%v err=%v", l3, granted, err)
	}

	// Master lease force set & transfer
	m1, err := st.ForceSetMaster(ctx, "arch")
	if err != nil || m1.Holder != "arch" || m1.Epoch != 1 {
		t.Fatalf("ForceSetMaster failed: %+v %v", m1, err)
	}
	m2, err := st.TransferLease(ctx, "role/master", "arch", "lsu")
	if err != nil || m2.Holder != "lsu" || m2.Epoch != 2 {
		t.Fatalf("TransferLease failed: %+v %v", m2, err)
	}
}

func TestStoreDoubleCursorInboxExcludesWakeDelivered(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.UpsertAgent(ctx, store.Agent{
		ID:           "lsu",
		Preset:       "codex",
		Host:         "local",
		WorktreeMode: "isolated",
		WorktreePath: "/tmp/wt",
		State:        "idle",
		Capabilities: []string{"sub:bus/#", "sub:inbox/lsu"},
		MaxTurns:     100,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.ApplyWatch(ctx, "lsu", []config.SubscriptionConfig{{Filter: "bus/#"}, {Filter: "inbox/lsu", Wake: true}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	e1, err := st.InsertEvent(ctx, store.Event{Topic: "bus/rtl/a", Sender: "ext:ci", GroundingTTL: 8, PayloadJSON: `{"v":1}`})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := st.InsertEvent(ctx, store.Event{Topic: "inbox/lsu", EffectiveTarget: "lsu", Sender: "agent:arch", GroundingTTL: 7, PayloadJSON: `{"v":2}`})
	if err != nil {
		t.Fatal(err)
	}
	e3, err := st.InsertEvent(ctx, store.Event{Topic: "bus/rtl/b", Sender: "ext:ci", GroundingTTL: 8, PayloadJSON: `{"v":3}`})
	if err != nil {
		t.Fatal(err)
	}

	// Mark e2 as already delivered in a wake kernel frame
	if err := st.RecordWakeDelivered(ctx, "lsu", []int64{e2.Seq}); err != nil {
		t.Fatal(err)
	}

	inbox, err := st.ListInboxEvents(ctx, "lsu", 50, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(inbox) != 2 || inbox[0].Seq != e1.Seq || inbox[1].Seq != e3.Seq {
		t.Fatalf("inbox seqs = %+v, want [%d, %d]", inbox, e1.Seq, e3.Seq)
	}

	// Second read after ack=true must return empty
	inbox2, err := st.ListInboxEvents(ctx, "lsu", 50, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(inbox2) != 0 {
		t.Fatalf("expected empty inbox after ack, got %d", len(inbox2))
	}
}

func TestStoreTranscriptFTS5AndFileTouches(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "lsu", Preset: "codex", Host: "local", WorktreeMode: "isolated", WorktreePath: "/tmp/wt", State: "idle", MaxTurns: 50,
	}); err != nil {
		t.Fatal(err)
	}

	turn, err := st.StartTurn(ctx, "lsu", []int64{1}, 8, &store.GitAnchor{Host: "local", Branch: "aed/lsu", HeadSHA: "abc1234"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AppendTranscript(ctx, store.TranscriptItem{
		TurnID:      turn.ID,
		AgentID:     "lsu",
		ItemSeq:     1,
		Kind:        "tool_result",
		ToolName:    "bash",
		ContentText: "verilator failed on store_forwarding_hazard at cycle 1840",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordFileTouch(ctx, turn.ID, "lsu", "rtl/lsu/fwd.sv", "edit"); err != nil {
		t.Fatal(err)
	}

	hits, err := st.SearchTranscript(ctx, "lsu", nil, "store_forwarding_hazard", 10)
	if err != nil {
		t.Fatalf("SearchTranscript failed: %v", err)
	}
	if len(hits) != 1 || hits[0].TurnID != turn.ID {
		t.Fatalf("hits = %+v, want 1 hit in turn %d", hits, turn.ID)
	}

	touches, err := st.QueryFileTouches(ctx, "rtl/lsu/fwd.sv", 10)
	if err != nil {
		t.Fatalf("QueryFileTouches failed: %v", err)
	}
	if len(touches) != 1 || touches[0].AgentID != "lsu" || touches[0].Op != "edit" {
		t.Fatalf("touches = %+v", touches)
	}
}

func TestStoreConcurrentWritersAndReaders(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			payload, _ := json.Marshal(map[string]int{"w": id})
			for j := 0; j < 10; j++ {
				if _, err := st.InsertEvent(ctx, store.Event{
					Topic:        "bus/perf/ping",
					Sender:       "ext:bench",
					GroundingTTL: 8,
					PayloadJSON:  string(payload),
				}); err != nil {
					t.Errorf("concurrent InsertEvent failed: %v", err)
					return
				}
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if _, err := st.ListEventsSince(ctx, "bus/#", 0, 20); err != nil {
					t.Errorf("concurrent ListEventsSince failed: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	all, err := st.ListEventsSince(ctx, "bus/#", 0, 200)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 100 {
		t.Fatalf("got %d events, want 100", len(all))
	}
}

func TestRecoverLeaseAfterCrashBetweenEndAndRelease(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	if err := s.UpsertAgent(ctx, store.Agent{ID: "arch", State: "idle", Host: "local", Preset: "mock"}); err != nil {
		t.Fatal(err)
	}
	turn, err := s.StartTurn(ctx, "arch", nil, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ForceSetMaster(ctx, "arch"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.EndTurn(ctx, turn.ID, nil, 0, 0, 0, "end_turn"); err != nil {
		t.Fatal(err)
	}
	// Recreate the legacy crash window after completion.
	if _, ok, err := s.AcquireLease(ctx, "slot", "arch", "turn", &turn.ID, 0, time.Now().UnixMilli()); err != nil || !ok {
		t.Fatal(err)
	}
	if _, err := s.MarkInterruptedRunningTurns(ctx); err != nil {
		t.Fatal(err)
	}
	l, err := s.GetLease(ctx, "slot")
	if err != nil || l.Holder != "" {
		t.Errorf("completed turn still owns slot: %+v %v", l, err)
	}
	m, err := s.GetLease(ctx, "role/master")
	if err != nil || m.Holder != "arch" {
		t.Errorf("lost master: %+v %v", m, err)
	}
}

func TestLastInstanceTurnOnlyReservedOnce(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	for _, id := range []string{"a", "b"} {
		if err := st.UpsertAgent(ctx, store.Agent{ID: id, State: "idle", MaxTurns: 10}); err != nil {
			t.Fatal(err)
		}
		if err := st.CheckTurnLimit(ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	// Both dispatchers saw one free slot. Only the transaction can reserve it.
	results := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			_, err := st.CommitWakeTurn(ctx, store.WakeCommitParams{AgentID: id, MaxTotalTurns: 1, AdvanceWakeSeq: 7})
			results <- err
		}()
	}
	a, b := <-results, <-results
	if (a == nil) == (b == nil) {
		t.Fatalf("expected one refusal, got %v and %v", a, b)
	}
	turns, err := st.ListPendingTurns(ctx, "")
	if err != nil || len(turns) != 1 {
		t.Fatalf("turns=%v err=%v", turns, err)
	}
	for _, id := range []string{"a", "b"} {
		ag, err := st.GetAgent(ctx, id)
		if err != nil || (ag.LastWakeEvalSeq == 7) != (turns[0].AgentID == id) {
			t.Fatalf("wrong cursor for %s: %+v %v", id, ag, err)
		}
	}
}
