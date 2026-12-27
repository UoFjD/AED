package mcp_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

// Findings #6, #7, #8, #14:
// - role/master release rejected with [EPERM]
// - terminal obligation cannot be re-transitioned; non-assignee cannot resolve another's obligation
// - aed_spawn accounts for delegated child spawn slots & does not mint TTL=1 from TTL=0 parent
// - aed://transcript/<agent>/turn/<id> verifies turn.AgentID == <agent>
func TestMCPReviewSecurityAndInvariantFixes(t *testing.T) {
	srv, st, _, tc, _, _ := setupMCP(t)
	ctx := context.Background()

	// #7: role/master release must be rejected with [EPERM]
	_, err := callJSON(t, srv, "arch", "aed_lease", map[string]any{"action": "release", "resource": "role/master"})
	if err == nil || !strings.Contains(err.Error(), "[EPERM]") {
		t.Fatalf("expected [EPERM] releasing role/master, got %v", err)
	}

	// #6: obligation actor guard & terminal status guard
	openRes, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "open", "assignee": "worker", "title": "t1", "require_clean_git": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	oblID := openRes.(map[string]any)["id"].(string)

	// arch (not assignee!) must NOT be allowed to resolve worker's obligation
	_, err = callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action": "resolve", "id": oblID, "result": map[string]any{"hijack": true},
	})
	if err == nil || !strings.Contains(err.Error(), "[EPERM]") {
		t.Fatalf("expected [EPERM] when non-assignee resolves obligation, got %v", err)
	}

	// worker resolves -> terminal
	if _, err := callJSON(t, srv, "worker", "aed_obligation", map[string]any{
		"action": "resolve", "id": oblID, "result": map[string]any{"ok": true},
	}); err != nil {
		t.Fatalf("worker resolve: %v", err)
	}
	// Attempting to cancel or block an already-resolved obligation must fail with [EINVAL]
	if _, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{"action": "cancel", "id": oblID}); err == nil {
		t.Fatalf("expected error cancelling already-resolved obligation")
	}

	// #8a: delegated child max_children slots count toward parent's max_children=2
	// Insert an existing active child of arch that already holds spawn:max_children=1 (total used = 1 child + 1 delegated slot = 2)
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "c1", ParentID: "arch", Preset: "codex", Host: "local", WorktreeMode: "shared", WorktreePath: "/tmp",
		State: "idle", Capabilities: []string{"spawn:max_children=1"}, MaxTurns: 10,
	}); err != nil {
		t.Fatal(err)
	}
	// Spawning a second child now exceeds arch's max_children=2 (1 active + 1 delegated + 1 new = 3 > 2)!
	_, err = callJSON(t, srv, "arch", "aed_spawn", map[string]any{
		"name": "c2", "mode": "codex", "capabilities": []string{"emit:bus/#"}, "max_turns": 5, "worktree": "shared",
	})
	if err == nil || !strings.Contains(err.Error(), "[EQUOTA]") {
		t.Fatalf("expected [EQUOTA] accounting for delegated child spawn slots, got %v", err)
	}

	// #8b: TTL-0 parent spawning with initial_prompt must NOT mint TTL=1
	_ = st.UpdateAgentState(ctx, "c1", "stopped")
	tc.turns["arch"] = struct{ id, startSeq int64; ttl int }{id: 99, startSeq: 1, ttl: 0}
	if _, err := callJSON(t, srv, "arch", "aed_spawn", map[string]any{
		"name": "c_ttl0", "mode": "codex", "capabilities": []string{"emit:bus/#"}, "max_turns": 5, "worktree": "shared", "initial_prompt": "hello",
	}); err != nil {
		t.Fatalf("spawn with ttl=0 failed: %v", err)
	}
	evs, _ := st.ListEventsSince(ctx, "inbox/c_ttl0", 0, 5)
	if len(evs) != 1 || evs[0].GroundingTTL != 0 {
		t.Fatalf("expected initial_prompt from TTL-0 parent to have GroundingTTL=0, got %+v", evs)
	}

	// #14: aed://transcript/arch/turn/<workerTurnID> must reject mismatched agent
	wTurn, _ := st.StartTurn(ctx, "worker", nil, 6, nil)
	_, err = callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri": "aed://transcript/arch/turn/" + jsonNumber(wTurn.ID),
	})
	if err == nil || !strings.Contains(err.Error(), "[EINVAL]") {
		t.Fatalf("expected [EINVAL] when turn does not belong to requested agent, got %v", err)
	}
	_ = json.Marshal
}

func TestObligationResolveNormalizesPlainStringResult(t *testing.T) {
	srv, st, _, _, _, _ := setupMCP(t)
	ctx := context.Background()

	opened, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action":   "open",
		"assignee": "worker",
		"title":    "write widget",
		"spec":     map[string]any{"file": "widget.go"},
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	oid := opened.(map[string]any)["id"].(string)

	if _, err := callJSON(t, srv, "worker", "aed_obligation", map[string]any{
		"action": "resolve",
		"id":     oid,
		"result": "implemented widget.go cleanly",
	}); err != nil {
		t.Fatalf("resolve with plain string result failed: %v", err)
	}

	obl, err := st.GetObligation(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(obl.ResultJSON), &got); err != nil {
		t.Fatalf("expected normalized JSON object in result_json, got %q (%v)", obl.ResultJSON, err)
	}
	if got["summary"] != "implemented widget.go cleanly" {
		t.Fatalf("unexpected normalized result: %+v", got)
	}
}

func TestObligationOpenInlinesSpecInEvent(t *testing.T) {
	srv, st, _, _, _, _ := setupMCP(t)
	ctx := context.Background()

	opened, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action":   "open",
		"assignee": "worker",
		"title":    "build varint",
		"spec":     map[string]any{"package": "varint", "exports": []string{"EncodeUvarint"}},
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	oid := opened.(map[string]any)["id"].(string)

	evs, err := st.ListEventsSince(ctx, "sys/obligation/"+oid, 0, 5)
	if err != nil || len(evs) != 1 {
		t.Fatalf("expected 1 open event, got %d err=%v", len(evs), err)
	}
	if !strings.Contains(evs[0].PayloadJSON, `"EncodeUvarint"`) {
		t.Fatalf("expected open event to inline spec, got %s", evs[0].PayloadJSON)
	}

	// Oversized spec (>4KiB) must be truncated with inspect_uri instead of bloating wake frame.
	bigSpec := map[string]any{"blob": strings.Repeat("x", 5000)}
	openedBig, err := callJSON(t, srv, "arch", "aed_obligation", map[string]any{
		"action":   "open",
		"assignee": "worker",
		"title":    "big task",
		"spec":     bigSpec,
	})
	if err != nil {
		t.Fatalf("open big: %v", err)
	}
	bigID := openedBig.(map[string]any)["id"].(string)
	bigEvs, _ := st.ListEventsSince(ctx, "sys/obligation/"+bigID, 0, 5)
	if len(bigEvs) != 1 || !strings.Contains(bigEvs[0].PayloadJSON, `"spec_truncated":true`) {
		t.Fatalf("expected spec_truncated:true for >4KiB spec, got %+v", bigEvs)
	}
}

func TestAwaitAtomicEmitSetsArmedAtSeq(t *testing.T) {
	srv, st, _, _, _, _ := setupMCP(t)
	ctx := context.Background()

	// Invalid sub capability must fail BEFORE emitting the event.
	if _, err := callJSON(t, srv, "worker", "aed_await", map[string]any{
		"any_topics":  []string{"inbox/arch"},
		"timeout_sec": 30,
		"emit": map[string]any{
			"topic":   "bus/job/run",
			"payload": map[string]any{"should_not_emit": true},
		},
	}); err == nil {
		t.Fatal("expected EPERM when worker lacks sub capability for inbox/arch")
	}
	if evs, _ := st.ListEventsSince(ctx, "bus/job/run", 0, 5); len(evs) != 0 {
		t.Fatalf("emit must not execute when await validation fails; got %+v", evs)
	}

	// Valid atomic emit + await: emits event and sets armed_at_seq = emitted_seq.
	res, err := callJSON(t, srv, "arch", "aed_await", map[string]any{
		"any_topics":  []string{"bus/job/result"},
		"timeout_sec": 30,
		"emit": map[string]any{
			"topic":   "bus/job/run",
			"payload": map[string]any{"commit": "abc123"},
		},
	})
	if err != nil {
		t.Fatalf("atomic emit+await failed: %v", err)
	}
	m := res.(map[string]any)
	emittedSeq, ok := m["emitted_seq"].(int64)
	if !ok || emittedSeq <= 0 {
		t.Fatalf("expected positive emitted_seq, got %+v", m)
	}
	armedAt, _ := m["armed_at_seq"].(int64)
	if armedAt != emittedSeq {
		t.Fatalf("expected armed_at_seq=%v to match emitted_seq=%v", armedAt, emittedSeq)
	}
	evs, _ := st.ListEventsSince(ctx, "bus/job/run", 0, 5)
	if len(evs) != 1 || evs[0].Seq != emittedSeq {
		t.Fatalf("expected emitted bus/job/run at seq=%v, got %+v", emittedSeq, evs)
	}
}
