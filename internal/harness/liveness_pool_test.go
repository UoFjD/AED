package harness_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func TestACPLivenessHelperProcess(t *testing.T) {
	if os.Getenv("AED_ACP_LIVENESS_HELPER") != "1" {
		return
	}
	sendRaw := func(b []byte) {
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	send := func(v any) {
		b, _ := json.Marshal(v)
		sendRaw(b)
	}
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.Method == "" {
			continue
		}
		switch req.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{}},
			})
		case "session/new":
			send(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": "sess_live"}})
		case "session/prompt":
			frame := func(update map[string]any) []byte {
				b, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{"sessionId": "sess_live", "update": update},
				})
				return b
			}
			buffered := frame(map[string]any{
				"sessionUpdate": "agent_thought_chunk",
				"content":       map[string]any{"type": "text", "text": "thinking"},
			})
			buffered = append(buffered, '\n')
			buffered = append(buffered, frame(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "done"},
			})...)
			sendRaw(buffered)
			send(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"stopReason": "end_turn"}})
		}
	}
}

func newLivenessTestPool(t *testing.T) (*harness.Pool, *store.Store) {
	t.Helper()
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("AED_ACP_LIVENESS_HELPER", "1")
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "liveness-test", WorkspaceAbs: ws, InitialMaster: "arch", MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			"helper": {Command: os.Args[0], Args: []string{"-test.run=^TestACPLivenessHelperProcess$"}, MCPTransport: "stdio"},
		},
		Agents: map[string]config.AgentConfig{
			"arch": {ID: "arch", Preset: "helper", Worktree: "shared", PermissionMode: "deny", Host: "local", MaxTurns: 20},
		},
	}
	ctx := context.Background()
	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := hb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hb.Close() })
	pool := harness.NewPool(cfg, st, hb, paths, mcp.New(cfg, st, hb, nil, nil), "aed")
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })
	if err := pool.StartAgent(ctx, "arch"); err != nil {
		t.Fatal(err)
	}
	return pool, st
}

func TestRunTurnRecordsPromptLivenessAtUpdateEntryAndClearsOnTeardown(t *testing.T) {
	pool, st := newLivenessTestPool(t)
	ctx := context.Background()
	turn, err := st.StartTurn(ctx, "arch", []int64{1}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}

	var snapshots []harness.AdapterStatus
	_, err = pool.RunTurn(ctx, reconcile.TurnInput{
		TurnID:     turn.ID,
		AgentID:    "arch",
		TurnNumber: 1,
		Prompt:     "hello",
		OnUpdate: func(any) {
			snapshots = append(snapshots, pool.AdapterStatuses()["arch"])
		},
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if len(snapshots) != 2 {
		t.Fatalf("OnUpdate calls = %d, want 2 (buffered thought + text)", len(snapshots))
	}
	for i, s := range snapshots {
		if s.ActiveTurnID != turn.ID || s.PromptStartedAt <= 0 || s.LastUpdateAt <= 0 {
			t.Fatalf("update %d liveness = %+v, want active turn %d with timestamps", i, s, turn.ID)
		}
		if s.LastUpdateAt < s.PromptStartedAt {
			t.Fatalf("update %d last update %d before prompt start %d", i, s.LastUpdateAt, s.PromptStartedAt)
		}
	}
	if snapshots[1].LastUpdateAt < snapshots[0].LastUpdateAt {
		t.Fatalf("last update regressed: %+v", snapshots)
	}

	after := pool.AdapterStatuses()["arch"]
	if after.ActiveTurnID != 0 || after.PromptStartedAt != 0 || after.LastUpdateAt != 0 {
		t.Fatalf("teardown left stale liveness: %+v", after)
	}
	if strings.Contains(strings.Join([]string{after.RequestedModel, after.Selection, after.FailureStage, after.Stderr}, " "), "hello") {
		t.Fatalf("diagnostics leaked prompt content: %+v", after)
	}
}
