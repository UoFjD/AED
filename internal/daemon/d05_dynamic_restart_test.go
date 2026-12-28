package daemon_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
	"github.com/aed-runtime/aed/internal/store"
)

// D05: a full daemon restart must not schedule a previously spawned dynamic
// agent that has no runtime config. Startup suspends it in place (stopped),
// clearing waits and leases, refunding remaining child turns exactly once, and
// retaining its worktree, obligations and turn evidence. Running the real
// daemon startup twice exercises parent config upsert on each boot.
func TestD05DaemonRestartSuspendsPersistedDynamicAgentOnce(t *testing.T) {
	mockBin := buildMockACP(t)
	ws, cfgPath := writeTestWorkspace(t, mockBin)
	rtDir, err := os.MkdirTemp("/tmp", "aed-d05-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(rtDir)
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate the persisted state left by a previous instance after spawning a
	// child with a budget of 2 turns: parent 200 -> 198, child used 1 turn.
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "mock", Host: "local", WorktreeMode: "shared", WorktreePath: ws,
		State: "idle", MaxTurns: 200,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.AllocateTurns(ctx, "arch", 2); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateAgentState(ctx, "arch", "stopped"); err != nil {
		t.Fatal(err)
	}
	wtPath := filepath.Join(paths.WorktreesDir, "dyn")
	if err := os.MkdirAll(wtPath, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(wtPath, "marker.txt")
	if err := os.WriteFile(marker, []byte("keep-me\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "dyn", ParentID: "arch", Preset: "mock", Host: "local",
		WorktreeMode: "isolated", WorktreePath: wtPath, GitBranch: "aed/dyn",
		State: "idle", MaxTurns: 2, TurnsUsed: 0,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.ApplyWatch(ctx, "dyn", []config.SubscriptionConfig{
		{Filter: "inbox/dyn", Wake: true},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// A wake event ready for the persisted child: if startup leaves it idle,
	// the reconciler schedules it even though no runtime config exists.
	if _, err := st.InsertEvent(ctx, store.Event{
		Topic: "inbox/dyn", EffectiveTarget: "dyn", Sender: "human:cli",
		GroundingTTL: 8, PayloadJSON: `{"must":"not_schedule"}`,
	}); err != nil {
		t.Fatal(err)
	}
	turn, err := st.StartTurn(ctx, "dyn", nil, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.EndTurn(ctx, turn.ID, nil, 1, 0, 2, "end_turn"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AppendTranscript(ctx, store.TranscriptItem{
		TurnID: turn.ID, AgentID: "dyn", ItemSeq: 1, Kind: "user_text",
		ContentText: "dyn-evidence-marker",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.OpenObligation(ctx, store.Obligation{
		ID: "obl_dyn", Issuer: "arch", Assignee: "dyn", Title: "retained obligation",
		SpecJSON: `{}`, Status: "open", CreatedSeq: 1, UpdatedSeq: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateWait(ctx, store.Wait{
		ID: "w_dyn", AgentID: "dyn", ArmedAtSeq: 0,
		AnyFilters: []string{"bus/late"}, Status: "armed",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.AcquireLease(ctx, "lock/d05", "dyn", "ttl", nil, 60, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	for boot := 1; boot <= 2; boot++ {
		if boot == 2 {
			cfg, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			updated := strings.Replace(string(cfg), "[agents.arch]", "[agents.arch]\nmax_turns = 250", 1)
			if err := os.WriteFile(cfgPath, []byte(updated), 0600); err != nil {
				t.Fatal(err)
			}
		}
		d, err := daemon.New(cfgPath, "aed")
		if err != nil {
			t.Fatal(err)
		}
		runCtx, cancel := context.WithCancel(context.Background())
		runErrCh := make(chan error, 1)
		go func() { runErrCh <- d.Run(runCtx) }()

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && !daemon.IsRunning(paths) {
			time.Sleep(25 * time.Millisecond)
		}
		if !daemon.IsRunning(paths) {
			cancel()
			t.Fatalf("boot %d: daemon did not become ready", boot)
		}

		cl, err := daemon.Dial(paths.RunSock)
		if err != nil {
			cancel()
			t.Fatalf("boot %d: Dial: %v", boot, err)
		}
		status, err := cl.Status(ctx)
		if err != nil {
			_ = cl.Close()
			cancel()
			t.Fatalf("boot %d: Status: %v", boot, err)
		}
		states := map[string]string{}
		for _, ag := range status.Agents {
			states[ag.ID] = ag.State
		}
		if states["arch"] != "idle" || states["lsu"] != "idle" {
			_ = cl.Close()
			cancel()
			t.Fatalf("boot %d: static agents not idle: %v", boot, states)
		}
		if states["dyn"] != "stopped" {
			_ = cl.Close()
			cancel()
			t.Fatalf("boot %d: persisted dynamic agent state = %q, want stopped", boot, states["dyn"])
		}

		if err := cl.Down(ctx); err != nil {
			_ = cl.Close()
			cancel()
			t.Fatalf("boot %d: Down: %v", boot, err)
		}
		_ = cl.Close()
		select {
		case err := <-runErrCh:
			if err != nil {
				t.Fatalf("boot %d: daemon Run: %v", boot, err)
			}
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatalf("boot %d: daemon did not stop", boot)
		}
		cancel()

		verify, err := store.Open(paths.StateDB)
		if err != nil {
			t.Fatal(err)
		}
		parent, err := verify.GetAgent(ctx, "arch")
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		child, err := verify.GetAgent(ctx, "dyn")
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		staticWorker, err := verify.GetAgent(ctx, "lsu")
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		wantMax := 199 + (boot-1)*50
		if parent.MaxTurns != wantMax {
			_ = verify.Close()
			t.Fatalf("boot %d: parent max_turns = %d, want %d after child spend", boot, parent.MaxTurns, wantMax)
		}
		if child.State != "stopped" || child.MaxTurns != child.TurnsUsed {
			_ = verify.Close()
			t.Fatalf("boot %d: dynamic child = %+v, want stopped with remaining turns cleared", boot, child)
		}
		if staticWorker.TurnsUsed != 0 || staticWorker.MaxTurns != 200 {
			_ = verify.Close()
			t.Fatalf("boot %d: static worker affected: %+v", boot, staticWorker)
		}

		turns, err := verify.ListTurns(ctx, "dyn", 10)
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		if len(turns) != 1 || turns[0].ID != turn.ID || turns[0].Status != "completed" {
			_ = verify.Close()
			t.Fatalf("boot %d: dynamic child scheduled or lost turn evidence: %+v", boot, turns)
		}
		items, err := verify.GetTranscriptItems(ctx, turn.ID)
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		if len(items) == 0 || !strings.Contains(items[0].ContentText, "dyn-evidence-marker") {
			_ = verify.Close()
			t.Fatalf("boot %d: transcript evidence lost: %+v", boot, items)
		}
		if _, err := os.Stat(marker); err != nil {
			_ = verify.Close()
			t.Fatalf("boot %d: worktree marker lost: %v", boot, err)
		}
		obl, err := verify.GetObligation(ctx, "obl_dyn")
		if err != nil || obl.Status != "open" || obl.Assignee != "dyn" {
			_ = verify.Close()
			t.Fatalf("boot %d: obligation not retained: %+v err=%v", boot, obl, err)
		}
		armed, err := verify.ListArmedWaits(ctx, "dyn")
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		if len(armed) != 0 {
			_ = verify.Close()
			t.Fatalf("boot %d: dynamic child wait still armed: %+v", boot, armed)
		}
		leases, err := verify.ListActiveLeases(ctx, "dyn")
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		if len(leases) != 0 {
			_ = verify.Close()
			t.Fatalf("boot %d: dynamic child leases still active: %+v", boot, leases)
		}
		evs, err := verify.ListEventsSince(ctx, "sys/agent/dyn/suspended", 0, 10)
		if err != nil {
			_ = verify.Close()
			t.Fatal(err)
		}
		if len(evs) != 1 || !strings.Contains(evs[0].PayloadJSON, "runtime") {
			_ = verify.Close()
			t.Fatalf("boot %d: missing explicit startup diagnostic event: %+v", boot, evs)
		}
		if err := verify.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
