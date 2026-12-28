package store_test

import (
	"context"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestSearchTranscriptHandlesPathsDotsAndFTSKeywords(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "lsu", Preset: "codex", Host: "local", WorktreeMode: "shared", WorktreePath: "/tmp", State: "idle", MaxTurns: 10,
	}); err != nil {
		t.Fatal(err)
	}
	turn, _ := st.StartTurn(ctx, "lsu", nil, 8, nil)
	_, _ = st.AppendTranscript(ctx, store.TranscriptItem{
		TurnID: turn.ID, AgentID: "lsu", ItemSeq: 1, Kind: "tool_result",
		ContentText: "error in rtl/lsu/fwd.sv: NOT valid AND build.log failed with a+b",
	})

	for _, q := range []string{"rtl/lsu/fwd.sv", "build.log", "NOT", "AND", "a+b"} {
		hits, err := st.SearchTranscript(ctx, "lsu", nil, q, 10)
		if err != nil {
			t.Fatalf("SearchTranscript(%q) returned syntax error: %v", q, err)
		}
		if len(hits) == 0 {
			t.Fatalf("SearchTranscript(%q) returned 0 hits, want >= 1", q)
		}
	}
}

func TestAllocateTurnsAtomicAndListWakeDeliveredSince(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "codex", Host: "local", WorktreeMode: "shared", WorktreePath: "/tmp", State: "idle", MaxTurns: 10,
	}); err != nil {
		t.Fatal(err)
	}
	// Allocate 7 succeeds, second allocate 5 must fail atomically without going negative
	if err := st.AllocateTurns(ctx, "arch", 7); err != nil {
		t.Fatalf("AllocateTurns(7) failed: %v", err)
	}
	if err := st.AllocateTurns(ctx, "arch", 5); err == nil {
		t.Fatalf("expected AllocateTurns(5) to fail when only 3 remain")
	}
	ag, _ := st.GetAgent(ctx, "arch")
	if ag.MaxTurns != 3 {
		t.Fatalf("MaxTurns = %d, want 3", ag.MaxTurns)
	}

	if err := st.RecordWakeDelivered(ctx, "arch", []int64{10, 25, 40}); err != nil {
		t.Fatal(err)
	}
	got, err := st.ListWakeDeliveredSince(ctx, "arch", 15)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !got[25] || !got[40] {
		t.Fatalf("ListWakeDeliveredSince = %v, want {25, 40}", got)
	}
}
