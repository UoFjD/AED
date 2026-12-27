package harness_test

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func TestBuildSSHCommandIncludesForwardFailureAndReverseUnixSocket(t *testing.T) {
	ac := config.AgentConfig{
		ID:              "fpga",
		Host:            "ssh://dev@fpga-vm",
		RemoteWorkspace: "/work/ffff cpu",
		RemoteAEDBin:    "/usr/local/bin/aed",
		SSHArgs:         []string{"-p", "2222"},
	}
	preset := config.PresetConfig{Command: "opencode", Args: []string{"acp"}}

	cmd, args, remoteSock := harness.BuildSSHCommand(ac, "/run/user/1000/aed/abc/run.sock", preset)
	if cmd != "ssh" {
		t.Fatalf("cmd = %q, want ssh", cmd)
	}
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "-o ExitOnForwardFailure=yes") {
		t.Fatalf("missing ExitOnForwardFailure in %v", args)
	}
	if !strings.Contains(joined, "-R "+remoteSock+":/run/user/1000/aed/abc/run.sock") {
		t.Fatalf("missing -R unix socket forward in %v", args)
	}
	if !strings.Contains(joined, "-p 2222 dev@fpga-vm") {
		t.Fatalf("missing ssh args / target in %v", args)
	}
	if !strings.Contains(joined, "cd '/work/ffff cpu'") || !strings.Contains(joined, "'opencode' 'acp'") {
		t.Fatalf("unexpected remote command in %v", args)
	}
}

// Simulated M4 SSH tunnel: reverse-forwards a distinct "remote" Unix socket to host run.sock
// and runs a remote mockacp calling `aed mcp-stdio --sock <remoteSock>` with zero TCP ports!
func TestM4RemoteSSHReverseSocketMCPForwarding(t *testing.T) {
	mockBin, bridgeBin := buildMockBinaries(t)
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, _ := config.ResolvePaths(ws)
	st, _ := store.Open(paths.StateDB)
	defer st.Close()

	// Create a distinct "remote" socket path simulating ssh -R <remoteSock>:<localRunSock>
	remoteSockDir, err := os.MkdirTemp("/tmp", "aed-rem-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(remoteSockDir)
	remoteSock := filepath.Join(remoteSockDir, "fwd.sock")

	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "m4-test", WorkspaceAbs: ws, InitialMaster: "remote_ag", MaxGroundingTTL: 8, WakeDebounceMS: 50},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			"remote_stdio": {Command: mockBin, Args: []string{"-scenario=master_inspect"}},
		},
		Agents: map[string]config.AgentConfig{
			"remote_ag": {
				ID:              "remote_ag",
				Preset:          "remote_stdio",
				Host:            "ssh://sim@remote-vm",
				RemoteWorkspace: ws,
				RemoteAEDBin:    bridgeBin,
				Worktree:        "shared",
				PermissionMode:  "auto_worktree",
				MaxTurns:        20,
				Capabilities:    []string{"emit:#", "sub:#", "wake:#", "obligation:*", "inspect:*"},
			},
			"lsu": {
				ID: "lsu", Preset: "remote_stdio", Host: "local", Worktree: "shared", MaxTurns: 20,
			},
		},
	}

	ctx := context.Background()
	hb, _ := hub.New(cfg, st, paths)
	_ = hb.Start(ctx)
	defer hb.Close()
	_, _ = st.ForceSetMaster(ctx, "remote_ag")

	mcpSrv := mcp.New(cfg, st, hb, nil, nil)
	pool := harness.NewPool(cfg, st, hb, paths, mcpSrv, bridgeBin)
	defer pool.StopAll(ctx)
	startTestMCPBridgeListener(t, paths.MCPSock, mcpSrv, pool)

	// Start simulated SSH -R Unix socket forwarder: remoteSock -> paths.MCPSock
	ln, err := net.Listen("unix", remoteSock)
	if err != nil {
		t.Fatalf("listen remoteSock: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			rc, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				lc, err := net.Dial("unix", paths.MCPSock)
				if err != nil {
					return
				}
				defer lc.Close()
				go func() { _, _ = io.Copy(lc, c) }()
				_, _ = io.Copy(c, lc)
			}(rc)
		}
	}()

	// Inject simulated SSH launcher that returns remoteSock and runs mockBin directly
	pool.SetSSHLauncher(func(ac config.AgentConfig, localRunSock string, preset config.PresetConfig) (string, []string, string) {
		return preset.Command, preset.Args, remoteSock
	})

	if err := pool.StartAgent(ctx, "remote_ag"); err != nil {
		t.Fatalf("StartAgent remote_ag: %v", err)
	}

	t1, _ := st.StartTurn(ctx, "remote_ag", nil, 8, nil)
	out, err := pool.RunTurn(ctx, reconcile.TurnInput{TurnID: t1.ID, AgentID: "remote_ag", TurnNumber: 1, Prompt: "open obligation"})
	if err != nil {
		t.Fatalf("remote_ag RunTurn failed: %v", err)
	}
	if !strings.Contains(out.AgentText, "dispatched obl_") {
		t.Fatalf("expected remote agent to open obligation via forwarded remoteSock MCP, got: %s", out.AgentText)
	}
	_ = time.Second
}
