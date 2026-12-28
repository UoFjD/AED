package store_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestListAndAcknowledgeInterruptedTurns(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "mock", Host: "local", WorktreeMode: "shared",
		WorktreePath: "/tmp", State: "idle", MaxTurns: 20,
	}); err != nil {
		t.Fatal(err)
	}

	t1, err := st.StartTurn(ctx, "arch", []int64{3, 7}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkInterruptedRunningTurns(ctx); err != nil {
		t.Fatal(err)
	}
	t2, err := st.StartTurn(ctx, "arch", []int64{9}, 7, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkInterruptedRunningTurns(ctx); err != nil {
		t.Fatal(err)
	}
	completed, err := st.StartTurn(ctx, "arch", []int64{11}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.EndTurn(ctx, completed.ID, nil, 0, 0, 0, "end_turn"); err != nil {
		t.Fatal(err)
	}
	running, err := st.StartTurn(ctx, "arch", []int64{12}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}

	pending, err := st.ListPendingInterruptedTurns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 2 || pending[0].ID != t1.ID || pending[1].ID != t2.ID {
		t.Fatalf("pending interrupted turns = %+v, want [%d, %d]", pending, t1.ID, t2.ID)
	}
	if pending[0].AgentID != "arch" || len(pending[0].TriggerSeqs) != 2 || pending[0].TriggerSeqs[0] != 3 || pending[0].TriggerSeqs[1] != 7 {
		t.Fatalf("unexpected interrupted turn metadata: %+v", pending[0])
	}
	if pending[0].Status != "interrupted" || pending[0].AcknowledgedAt != nil {
		t.Fatalf("interrupted turn status/ack = %q/%v, want interrupted/nil", pending[0].Status, pending[0].AcknowledgedAt)
	}
	beforeAck, err := st.GetTurn(ctx, t1.ID)
	if err != nil {
		t.Fatal(err)
	}
	turnsBefore, err := st.ListTurns(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}

	acked, err := st.AcknowledgeInterruptedTurn(ctx, t1.ID)
	if err != nil {
		t.Fatalf("AcknowledgeInterruptedTurn failed: %v", err)
	}
	if acked.AcknowledgedAt == nil || *acked.AcknowledgedAt == 0 {
		t.Fatalf("AcknowledgedAt = %v, want durable timestamp", acked.AcknowledgedAt)
	}
	if acked.Status != "interrupted" || acked.StopReason != "interrupted" {
		t.Fatalf("ack changed interrupted outcome: status=%q stop_reason=%q", acked.Status, acked.StopReason)
	}
	if beforeAck.EndedAt == nil || acked.EndedAt == nil || *acked.EndedAt != *beforeAck.EndedAt {
		t.Fatalf("ack changed ended_at: before=%v after=%v", beforeAck.EndedAt, acked.EndedAt)
	}

	// Non-interrupted turns must be refused.
	for _, id := range []int64{completed.ID, running.ID} {
		if _, err := st.AcknowledgeInterruptedTurn(ctx, id); err == nil || !strings.Contains(err.Error(), "not interrupted") {
			t.Fatalf("AcknowledgeInterruptedTurn(%d) = %v, want not interrupted refusal", id, err)
		}
	}
	if _, err := st.AcknowledgeInterruptedTurn(ctx, t1.ID); err == nil || !strings.Contains(err.Error(), "already acknowledged") {
		t.Fatalf("second AcknowledgeInterruptedTurn = %v, want already acknowledged refusal", err)
	}
	if _, err := st.AcknowledgeInterruptedTurn(ctx, 99999); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing turn ack error = %v, want ErrNotFound", err)
	}

	// Ack must not replay or create turns.
	turnsAfter, err := st.ListTurns(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(turnsAfter) != len(turnsBefore) {
		t.Fatalf("turn count changed after ack: before=%d after=%d", len(turnsBefore), len(turnsAfter))
	}

	pending, err = st.ListPendingInterruptedTurns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != t2.ID {
		t.Fatalf("pending interrupted turns after ack = %+v, want only %d", pending, t2.ID)
	}

	// Ack and list state must survive a store reopen (restart).
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = store.Open(dbPath)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer st.Close()

	persisted, err := st.GetTurn(ctx, t1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Status != "interrupted" || persisted.AcknowledgedAt == nil || *persisted.AcknowledgedAt != *acked.AcknowledgedAt {
		t.Fatalf("persisted ack = %+v, want status interrupted ack=%d", persisted, *acked.AcknowledgedAt)
	}
	pending, err = st.ListPendingInterruptedTurns(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != t2.ID {
		t.Fatalf("pending after reopen = %+v, want only %d", pending, t2.ID)
	}
}
