package harness_test

import (
	"context"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/store"
)

// P0-2: Full instance restart reads existing acp_session_id from SQLite and passes it to bootProcess,
// and triggers onRecovery when falling back to session/new on a previously active agent.
func TestP02InstanceRestartResumesOrReorientsPersistedSession(t *testing.T) {
	mockBin, bridgeBin := buildMockBinaries(t)
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, _ := config.ResolvePaths(ws)
	st, _ := store.Open(paths.StateDB)
	defer st.Close()

	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "p02-test", WorkspaceAbs: ws, InitialMaster: "arch", MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			"mock": {Command: mockBin, Args: []string{"-acp-mcp", "-scenario=echo"}, MCPTransport: "auto"},
		},
		Agents: map[string]config.AgentConfig{
			"arch": {ID: "arch", Preset: "mock", Worktree: "shared", PermissionMode: "deny", Host: "local", MaxTurns: 20},
		},
	}

	ctx := context.Background()
	hb, _ := hub.New(cfg, st, paths)
	_ = hb.Start(ctx)
	defer hb.Close()

	// Pre-populate persisted agent state simulating a previous AED instance run (turns_used=3, acp_session_id="sess_prior_42")
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "mock", Host: "local", WorktreeMode: "shared", WorktreePath: ws,
		ACPSessionID: "sess_prior_42", State: "stopped", TurnsUsed: 3, MaxTurns: 20,
	}); err != nil {
		t.Fatal(err)
	}
	_, _ = st.StartTurn(ctx, "arch", nil, 8, nil)

	mcpSrv := mcp.New(cfg, st, hb, nil, nil)
	pool := harness.NewPool(cfg, st, hb, paths, mcpSrv, bridgeBin)
	defer pool.StopAll(ctx)

	recovered := ""
	pool.SetOnRecovery(func(agentID string, prevTurn int64) {
		recovered = agentID
	})

	// StartAgent must read "sess_prior_42", attempt session/load (which mockacp rejects as unsupported),
	// fall back to session/new, and fire onRecovery so next turn gets orientation + recovery-notice!
	if err := pool.StartAgent(ctx, "arch"); err != nil {
		t.Fatalf("StartAgent after restart: %v", err)
	}
	if recovered != "arch" {
		t.Fatalf("expected onRecovery('arch') on restart session fallback, got %q", recovered)
	}
}

// P0-4: SSH command forwards mcp.sock (NOT run.sock).
func TestP04SSHForwardsMCPSockNotRunSock(t *testing.T) {
	ac := config.AgentConfig{ID: "fpga", Host: "ssh://u@h", RemoteWorkspace: "/work"}
	preset := config.PresetConfig{Command: "opencode", Args: []string{"acp"}}
	_, args, remoteSock := harness.BuildSSHCommand(ac, "/run/aed/abc/mcp.sock", preset)
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "-R "+remoteSock+":/run/aed/abc/mcp.sock") {
		t.Fatalf("expected -R forwarding mcp.sock, got: %s", joined)
	}
}
