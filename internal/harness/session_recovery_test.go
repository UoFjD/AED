package harness_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/store"
)

// TestSessionRecoveryHelperProcess acts as a scripted ACP agent when re-executed
// by the pool tests. The scenario is selected via AED_ACP_SCENARIO.
func TestSessionRecoveryHelperProcess(t *testing.T) {
	if os.Getenv("AED_ACP_HELPER") != "1" {
		return
	}
	scenario := os.Getenv("AED_ACP_SCENARIO")
	logPath := os.Getenv("AED_ACP_LOG")
	logf := func(line string) {
		f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err == nil {
			_, _ = f.WriteString(line + "\n")
			_ = f.Close()
		}
	}
	send := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	apiErr := func(id json.RawMessage, code int, msg string) {
		send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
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
		logf(req.Method)
		switch req.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentCapabilities": map[string]any{
						"loadSession":         true,
						"sessionCapabilities": map[string]any{"resume": map[string]any{}},
					},
				},
			})
		case "session/load":
			switch scenario {
			case "auth_load":
				apiErr(req.ID, -32001, "unauthorized: API_KEY=hidden-value")
			case "internal_load":
				apiErr(req.ID, -32603, "temporary upstream failure")
			case "exit_load":
				logf("exit")
				os.Exit(1)
			case "resource_load":
				apiErr(req.ID, -32002, "MCP server not found")
			case "notfound_load":
				apiErr(req.ID, -32002, "Session not found")
			default:
				apiErr(req.ID, -32601, "not supported")
			}
		case "session/resume":
			if scenario == "unsupported_load_resume_ok" {
				send(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": "sess_prior_42"}})
			} else {
				apiErr(req.ID, -32601, "not supported")
			}
		case "session/prompt":
			for _, kind := range []string{"agent_thought_chunk", "agent_message_chunk"} {
				send(map[string]any{"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{"sessionId": "sess_new_1", "update": map[string]any{
						"sessionUpdate": kind, "content": map[string]string{"type": "text", "text": "hello"},
					}},
				})
			}
			send(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]string{"stopReason": "end_turn"}})
		case "session/new":
			if scenario == "empty_new" {
				send(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": ""}})
			} else {
				send(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"sessionId": "sess_new_1"}})
			}
		}
	}
	logf("exit")
	os.Exit(0)
}

func newRecoveryTestPool(t *testing.T, scenario string) (*harness.Pool, *store.Store, string, func() []string) {
	t.Helper()
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("AED_ACP_HELPER", "1")
	t.Setenv("AED_ACP_SCENARIO", scenario)
	logPath := filepath.Join(t.TempDir(), "helper.log")
	t.Setenv("AED_ACP_LOG", logPath)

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
		Instance: config.InstanceConfig{Name: "recovery-test", WorkspaceAbs: ws, InitialMaster: "arch", MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			"helper": {Command: os.Args[0], Args: []string{"-test.run=^TestSessionRecoveryHelperProcess$"}, MCPTransport: "stdio"},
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

	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "helper", Host: "local", WorktreeMode: "shared", WorktreePath: ws,
		ACPSessionID: "sess_prior_42", State: "stopped", TurnsUsed: 1, MaxTurns: 20,
	}); err != nil {
		t.Fatal(err)
	}
	pool := harness.NewPool(cfg, st, hb, paths, mcp.New(cfg, st, hb, nil, nil), "aed")
	t.Cleanup(func() { _ = pool.StopAll(context.Background()) })

	readLog := func() []string {
		raw, _ := os.ReadFile(logPath)
		return strings.Split(strings.TrimSpace(string(raw)), "\n")
	}
	return pool, st, ws, readLog
}

func containsLine(lines []string, want string) bool {
	for _, line := range lines {
		if line == want {
			return true
		}
	}
	return false
}

func waitForLog(t *testing.T, readLog func() []string, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if containsLine(readLog(), want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("helper never logged %q; log=%v", want, readLog())
}

// Temporary/auth/transport failures during session recovery must retain the
// persisted session ID, close the failed process, not create a new session, and
// report a concise failure stage.
func TestACPSessionRecoveryRetainsPersistedSessionOnTemporaryErrors(t *testing.T) {
	for _, scenario := range []string{"auth_load", "internal_load", "exit_load", "resource_load"} {
		t.Run(scenario, func(t *testing.T) {
			pool, st, _, readLog := newRecoveryTestPool(t, scenario)
			ctx := context.Background()
			if err := pool.StartAgent(ctx, "arch"); err == nil {
				t.Fatalf("expected StartAgent to fail on %s", scenario)
			}
			ag, err := st.GetAgent(ctx, "arch")
			if err != nil {
				t.Fatal(err)
			}
			if ag.ACPSessionID != "sess_prior_42" {
				t.Fatalf("persisted session overwritten: %q", ag.ACPSessionID)
			}
			log := readLog()
			if !containsLine(log, "session/load") || containsLine(log, "session/new") || containsLine(log, "session/resume") {
				t.Fatalf("unexpected session calls for %s: %v", scenario, log)
			}
			status := pool.AdapterStatuses()["arch"]
			if status.FailureStage != "session/load" {
				t.Fatalf("expected failure stage session/load, got %q", status.FailureStage)
			}
			if strings.Contains(status.Stderr+status.Selection+status.FailureStage, "hidden-value") {
				t.Fatalf("diagnostics leaked sensitive error detail: %+v", status)
			}
			waitForLog(t, readLog, "exit")
		})
	}
}

func TestACPSessionRecoveryClassifiesAbsentUnsupportedAndEmpty(t *testing.T) {
	t.Run("definitive absence falls back to new", func(t *testing.T) {
		pool, st, _, readLog := newRecoveryTestPool(t, "notfound_load")
		ctx := context.Background()
		recovered := ""
		pool.SetOnRecovery(func(agentID string, prevTurn int64) { recovered = agentID })
		if err := pool.StartAgent(ctx, "arch"); err != nil {
			t.Fatal(err)
		}
		ag, _ := st.GetAgent(ctx, "arch")
		if ag.ACPSessionID != "sess_new_1" {
			t.Fatalf("expected rebuilt session, got %q", ag.ACPSessionID)
		}
		if recovered != "arch" {
			t.Fatalf("expected recovery notice, got %q", recovered)
		}
		log := readLog()
		if containsLine(log, "session/resume") || !containsLine(log, "session/new") {
			t.Fatalf("unexpected session call sequence: %v", log)
		}
	})

	t.Run("unsupported load attempts resume and retains ID", func(t *testing.T) {
		pool, st, _, readLog := newRecoveryTestPool(t, "unsupported_load_resume_ok")
		ctx := context.Background()
		recovered := ""
		pool.SetOnRecovery(func(agentID string, prevTurn int64) { recovered = agentID })
		if err := pool.StartAgent(ctx, "arch"); err != nil {
			t.Fatal(err)
		}
		ag, _ := st.GetAgent(ctx, "arch")
		if ag.ACPSessionID != "sess_prior_42" {
			t.Fatalf("expected resumed session, got %q", ag.ACPSessionID)
		}
		if recovered != "" {
			t.Fatalf("resume should not trigger recovery rebuild, got %q", recovered)
		}
		log := readLog()
		if !containsLine(log, "session/load") || !containsLine(log, "session/resume") || containsLine(log, "session/new") {
			t.Fatalf("unexpected session call sequence: %v", log)
		}
	})

	t.Run("empty session/new ID is rejected", func(t *testing.T) {
		pool, st, _, readLog := newRecoveryTestPool(t, "empty_new")
		ctx := context.Background()
		if err := pool.StartAgent(ctx, "arch"); err == nil {
			t.Fatal("expected empty sessionId from session/new to be rejected")
		}
		ag, _ := st.GetAgent(ctx, "arch")
		if ag.ACPSessionID != "sess_prior_42" {
			t.Fatalf("persisted session overwritten after empty new ID: %q", ag.ACPSessionID)
		}
		status := pool.AdapterStatuses()["arch"]
		if status.FailureStage != "session/new" {
			t.Fatalf("expected failure stage session/new, got %q", status.FailureStage)
		}
		waitForLog(t, readLog, "exit")
	})
}
