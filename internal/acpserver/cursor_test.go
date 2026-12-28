package acpserver_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/store"
)

func historyRequest(t *testing.T, c *acpPipeClient, id int, method string) string {
	t.Helper()
	c.send(t, map[string]any{"id": id, "method": "session/" + method, "params": map[string]any{"sessionId": "aed-master", "prompt": []map[string]string{{"type": "text", "text": "next"}}}})
	resp, updates := c.readUntilID(t, id)
	if resp["error"] != nil {
		t.Fatal(resp)
	}
	return strings.Join(updates, "\n")
}

// The test owns the writer. Wait for the actual ACP response before
// appending the rest of this turn, with no timing assumptions.
func TestHistoryCursor(t *testing.T) {
	paths, ctl := startLiveDaemon(t, "echo", "auto_worktree")
	ctx := t.Context()
	s, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, mode := range []string{"new", "load", "partial", "pivot"} {
		t.Run(mode, func(t *testing.T) {
			tr, e := s.StartTurn(ctx, "arch", nil, 8, nil)
			if e != nil {
				t.Fatal(e)
			}
			text := func(msg string, idx int) {
				if _, e := s.AppendTranscript(ctx, store.TranscriptItem{AgentID: "arch", TurnID: tr.ID, ItemSeq: idx, Kind: "agent_text", ContentText: msg}); e != nil {
					t.Fatal(e)
				}
			}
			if mode == "partial" {
				text("early-fragment", 1)
			}
			c, stop := startACPFrontend(t, paths.RunSock)
			defer stop()
			method := "load"
			if mode == "new" {
				method = "new"
			}
			initial := historyRequest(t, c, 1, method)
			if mode == "partial" && strings.Count(initial, "early-fragment") != 1 {
				t.Fatal(initial)
			}
			mark := fmt.Sprintf("turn#%d(", tr.ID)
			if mode == "pivot" {
				if _, e = ctl.MasterSet(ctx, "lsu"); e != nil {
					t.Fatal(e)
				}
				first := historyRequest(t, c, 2, "prompt")
				if strings.Contains(first, mark) || !strings.Contains(first, "echo:ok") {
					t.Error(first)
				}
			}
			text("late-"+mode, 2)
			if _, e = s.EndTurn(ctx, tr.ID, nil, 0, 0, 0, "end_turn"); e != nil {
				t.Fatal(e)
			}
			next := historyRequest(t, c, 3, "prompt")
			again := historyRequest(t, c, 4, "prompt")
			replay := historyRequest(t, c, 5, "load")
			if strings.Count(next, mark) != 1 || strings.Contains(next, "late-"+mode) || strings.Contains(again, "Background turns") || strings.Count(replay, "late-"+mode) != 1 {
				t.Fatalf("turn=%d next=%s again=%s full matches=%d", tr.ID, next, again, strings.Count(replay, "late-"+mode))
			}
		})
	}
}

// A real background prompt stops on a permission request. Unlike a timer,
// the request and turn_done events identify exact dispatch boundaries.
func TestBackgroundCompletionDuringPrompt(t *testing.T) {
	for _, pivot := range []bool{false, true} {
		t.Run(fmt.Sprint("pivot=", pivot), func(t *testing.T) {
			paths, ctl := startLiveDaemon(t, "history_gate", "delegate")
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			must := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			requests, e := ctl.ACPWatchPermissions(ctx)
			must(e)
			done, e := ctl.Sub(ctx, "sys/agent/arch/turn_done")
			must(e)
			_, _, e = ctl.Pub(ctx, "bus/bg/hold", "{}")
			must(e)
			var id string
			select {
			case req := <-requests:
				id = req.ReqID
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			hist, e := ctl.ACPHistory(ctx, 0, false)
			must(e)
			if len(hist) != 1 || hist[0].Turn.Status != "running" {
				t.Fatal(hist)
			}
			c, stop := startACPFrontend(t, paths.RunSock)
			defer stop()
			historyRequest(t, c, 1, "new")
			if pivot {
				_, e = ctl.MasterSet(ctx, "lsu")
				must(e)
			}
			queued, e := ctl.Sub(ctx, "inbox/master")
			must(e)
			c.send(t, map[string]any{"id": 2, "method": "session/prompt", "params": map[string]any{"sessionId": "aed-master", "prompt": []map[string]string{{"type": "text", "text": "queued"}}}})
			select {
			case <-queued:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			read := func() string {
				resp, updates := c.readUntilID(t, 2)
				if resp["error"] != nil {
					t.Fatal(resp)
				}
				return strings.Join(updates, "\n")
			}
			if pivot {
				first := read()
				if strings.Contains(first, "turn#1(") || !strings.Contains(first, "echo:ok") {
					t.Fatal(first)
				}
			}
			must(ctl.Approve(ctx, id, false, "release"))
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var prefix string
			if pivot {
				prefix = historyRequest(t, c, 3, "prompt")
			} else {
				prefix = read()
			}
			if strings.Count(prefix, "turn#1(") != 1 || strings.Contains(prefix, "late-body") || strings.Contains(prefix, "turn#2(") || strings.Index(prefix, "turn#1(") > strings.Index(prefix, "echo:ok") {
				t.Fatal(prefix)
			}
			if text := historyRequest(t, c, 4, "prompt"); strings.Contains(text, "Background turns") {
				t.Fatal(text)
			}
			if all := historyRequest(t, c, 5, "load"); strings.Count(all, "late-body") != 1 {
				t.Fatal(all)
			}
		})
	}
}

func TestPivotGapAcrossHistoryPages(t *testing.T) {
	paths, ctl := startLiveDaemon(t, "echo", "auto_worktree")
	ctx := t.Context()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	st, e := store.Open(paths.StateDB)
	must(e)
	defer st.Close()
	start := func(who string) *store.Turn { tr, e := st.StartTurn(ctx, who, nil, 8, nil); must(e); return tr }
	end := func(tr *store.Turn, reason string) { _, e := st.EndTurn(ctx, tr.ID, nil, 0, 0, 0, reason); must(e) }
	// A long-running non-master must not prevent advancing the master cursor.
	worker := start("lsu")
	for range 199 {
		end(start("arch"), "end_turn")
	}
	// Hold a pending master exactly at the end of the first history page.
	must(ctl.Flatline(ctx))
	old, e := st.CommitWakeTurn(ctx, store.WakeCommitParams{AgentID: "arch", WakeType: "subscription", InheritedTTL: 8})
	must(e)
	_, e = ctl.MasterSet(ctx, "lsu")
	must(e)
	for range 201 {
		end(start("arch"), "end_turn")
	}
	later := start("lsu")
	_, e = st.AppendTranscript(ctx, store.TranscriptItem{TurnID: later.ID, AgentID: "lsu", Kind: "agent_text", ContentText: "later-visible"})
	must(e)
	end(later, "end_turn")
	var clients []*acpPipeClient
	for _, op := range []string{"load", "new"} {
		c, stop := startACPFrontend(t, paths.RunSock)
		defer stop()
		clients = append(clients, c)
		initial := historyRequest(t, c, 1, op)
		if strings.Contains(initial, "later-visible") != (op == "load") {
			t.Fatal(op, initial)
		}
	}
	must(st.MarkTurnRunning(ctx, old.ID, nil))
	end(old, "end_turn")
	must(ctl.Resume(ctx))
	for _, c := range clients {
		text := historyRequest(t, c, 2, "prompt")
		if strings.Count(text, fmt.Sprintf("turn#%d(", old.ID)) != 1 || strings.Contains(text, fmt.Sprintf("turn#%d(", later.ID)) || strings.Contains(text, "later-visible") {
			t.Fatal(text)
		}
	}
	end(worker, "end_turn")
}

func TestHistoryTerminalReasons(t *testing.T) {
	paths, _ := startLiveDaemon(t, "echo", "auto_worktree")
	ctx := t.Context()
	st, e := store.Open(paths.StateDB)
	if e != nil {
		t.Fatal(e)
	}
	defer st.Close()
	c, stop := startACPFrontend(t, paths.RunSock)
	defer stop()
	historyRequest(t, c, 1, "new")
	for _, reason := range []string{"cancelled", "error", "interrupted"} {
		tr, e := st.StartTurn(ctx, "arch", nil, 8, nil)
		if e != nil {
			t.Fatal(e)
		}
		if reason == "interrupted" {
			_, e = st.MarkInterruptedRunningTurns(ctx)
		} else {
			_, e = st.EndTurn(ctx, tr.ID, nil, 0, 0, 0, reason)
		}
		if e != nil {
			t.Fatal(e)
		}
	}
	text := historyRequest(t, c, 2, "prompt")
	for i, reason := range []string{"cancelled", "error", "interrupted"} {
		if strings.Count(text, fmt.Sprintf("turn#%d(arch:%s)", i+1, reason)) != 1 || strings.Contains(text, "Background turns completed") {
			t.Fatal(text)
		}
	}
	if again := historyRequest(t, c, 3, "prompt"); strings.Contains(again, "Background turns") {
		t.Fatal(again)
	}
}
