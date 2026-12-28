package harness_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/gitutil"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func buildMockBinaries(t *testing.T) (mockACPBin, mcpBridgeBin string) {
	t.Helper()
	binDir := t.TempDir()
	mockACPBin = filepath.Join(binDir, "mockacp")
	cmd := exec.Command("go", "build", "-o", mockACPBin, "../testutil/mockacp")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mockacp: %v\n%s", err, string(out))
	}

	// Build a minimal mcp-stdio bridge binary for testing the non-MCP-over-ACP transport in isolation
	bridgeSrcDir := t.TempDir()
	bridgeSrc := `package main
import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
)
func main() {
	if len(os.Args) < 2 || os.Args[1] != "mcp-stdio" { os.Exit(2) }
	fs := flag.NewFlagSet("mcp-stdio", flag.ExitOnError)
	sock := fs.String("sock", "", "")
	agent := fs.String("agent", "", "")
	token := fs.String("token", "", "")
	_ = fs.Parse(os.Args[2:])
	tok := *token
	if tok == "" { tok = os.Getenv("AED_MCP_TOKEN") }
	conn, err := net.Dial("unix", *sock)
	if err != nil { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
	defer conn.Close()
	r := bufio.NewScanner(conn)
	r.Buffer(make([]byte, 64*1024), 4*1024*1024)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for in.Scan() {
		env, _ := json.Marshal(map[string]any{"agent": *agent, "token": tok, "raw": json.RawMessage(in.Bytes())})
		_, _ = conn.Write(append(env, '\n'))
		if r.Scan() {
			_, _ = os.Stdout.Write(append(r.Bytes(), '\n'))
		}
	}
}
`
	if err := os.WriteFile(filepath.Join(bridgeSrcDir, "main.go"), []byte(bridgeSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	mcpBridgeBin = filepath.Join(binDir, "fake-aed")
	cmd2 := exec.Command("go", "build", "-o", mcpBridgeBin, filepath.Join(bridgeSrcDir, "main.go"))
	if out, err := cmd2.CombinedOutput(); err != nil {
		t.Fatalf("build mcp-stdio bridge: %v\n%s", err, string(out))
	}
	return mockACPBin, mcpBridgeBin
}

func startTestMCPBridgeListener(t *testing.T, sockPath string, mcpSrv *mcp.Server, pool *harness.Pool) {
	t.Helper()
	_ = os.MkdirAll(filepath.Dir(sockPath), 0o700)
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen test run.sock: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				sc := bufio.NewScanner(c)
				sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
				for sc.Scan() {
					var env struct {
						Agent string          `json:"agent"`
						Token string          `json:"token"`
						Raw   json.RawMessage `json:"raw"`
					}
					if err := json.Unmarshal(sc.Bytes(), &env); err != nil {
						continue
					}
					if !pool.ValidateAgentToken(env.Agent, env.Token) {
						_, _ = c.Write([]byte(`{"jsonrpc":"2.0","error":{"code":-32001,"message":"unauthorized"}}` + "\n"))
						continue
					}
					resp, _ := mcpSrv.HandleJSONRPC(context.Background(), env.Agent, env.Raw)
					if len(resp) > 0 {
						_, _ = c.Write(append(resp, '\n'))
					}
				}
			}(conn)
		}
	}()
}

func initGitWorkspace(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test"},
		{"config", "user.email", "t@e.com"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	_ = os.WriteFile(filepath.Join(dir, "README.md"), []byte("init\n"), 0o644)
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "init"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	return dir
}

// M2 Exit Criteria: Dual heterogeneous CLIs (MCP-over-ACP + mcp-stdio), isolated worktree,
// dirty-worktree rejection, clean commit resolve, cross-agent transcript inspection!
func TestM2HeterogeneousDualMCPWorktreeObligationAndTranscriptInspect(t *testing.T) {
	mockBin, bridgeBin := buildMockBinaries(t)
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &config.Config{
		Instance: config.InstanceConfig{
			Name:               "m2-test",
			WorkspaceAbs:       ws,
			InitialMaster:      "arch",
			MaxGroundingTTL:    8,
			WakeDebounceMS:     50,
			DefaultLeaseTTLSec: 60,
		},
		MQTT: config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			// Master uses RFD MCP-over-ACP (like claude-agent-acp / codex-acp)
			"master_acp": {Command: mockBin, Args: []string{"-acp-mcp", "-scenario=master_inspect"}, MCPTransport: "auto"},
			// Worker uses mcp-stdio baseline (like agy / opencode)
			"worker_stdio": {Command: mockBin, Args: []string{"-scenario=worker_obl"}, MCPTransport: "stdio"},
		},
		Agents: map[string]config.AgentConfig{
			"arch": {
				ID:             "arch",
				Preset:         "master_acp",
				Autostart:      true,
				Worktree:       "shared",
				PermissionMode: "auto_worktree",
				Host:           "local",
				MaxTurns:       50,
				Capabilities:   []string{"emit:#", "sub:#", "wake:#", "obligation:*", "inspect:*", "lease:*"},
				Subscriptions:  []config.SubscriptionConfig{{Filter: "inbox/master", Wake: true}, {Filter: "inbox/arch", Wake: true}},
			},
			"lsu": {
				ID:             "lsu",
				Preset:         "worker_stdio",
				Autostart:      true,
				Worktree:       "isolated",
				PermissionMode: "auto_worktree",
				Host:           "local",
				MaxTurns:       50,
				Capabilities:   []string{"emit:bus/#", "sub:#", "wake:inbox/lsu", "obligation:claim", "obligation:resolve", "inspect:*"},
				Subscriptions:  []config.SubscriptionConfig{{Filter: "inbox/lsu", Wake: true}},
			},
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
	defer hb.Close()

	_, _ = st.ForceSetMaster(ctx, "arch")
	var rec *reconcile.Reconciler
	mcpSrv := mcp.New(cfg, st, hb, nil, nil)
	pool := harness.NewPool(cfg, st, hb, paths, mcpSrv, bridgeBin)
	defer pool.StopAll(ctx)
	mcpSrv.SetSpawner(pool)

	gitSampler := func(ctx context.Context, ag store.Agent) (*store.GitAnchor, error) {
		return gitutil.SampleAnchor(ctx, ag.Host, ag.WorktreePath, nil)
	}
	rec = reconcile.New(cfg, st, hb, pool, gitSampler)
	// Wire TurnContextProvider
	mcpSrv2 := mcp.New(cfg, st, hb, rec, pool)
	pool.SetMCPServer(mcpSrv2)
	startTestMCPBridgeListener(t, paths.MCPSock, mcpSrv2, pool)

	if err := pool.StartAgent(ctx, "arch"); err != nil {
		t.Fatalf("StartAgent arch: %v", err)
	}
	if err := pool.StartAgent(ctx, "lsu"); err != nil {
		t.Fatalf("StartAgent lsu: %v", err)
	}

	// Verify autostart docks at Idle with 0 turns used
	agArch, _ := st.GetAgent(ctx, "arch")
	agLSU, _ := st.GetAgent(ctx, "lsu")
	if agArch.State != "idle" || agArch.TurnsUsed != 0 || agLSU.State != "idle" || agLSU.TurnsUsed != 0 {
		t.Fatalf("autostart agents should dock Idle with 0 turns: arch=%+v lsu=%+v", agArch, agLSU)
	}

	rec.Start(ctx)
	defer rec.Stop()

	// Kick off arch via inbox/master
	_, err = hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "inbox/master",
		Sender:      "human:cli",
		PayloadJSON: `{"task":"delegate to lsu"}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Wait for bus/master/verified confirming full loop:
	// arch(MCP-over-ACP) -> obligation -> lsu(mcp-stdio, isolated worktree) -> dirty reject -> commit -> resolve -> arch inspect transcript!
	deadline := time.Now().Add(8 * time.Second)
	var verifiedEv *store.Event
	for time.Now().Before(deadline) {
		evs, _ := st.ListEventsSince(ctx, "bus/master/verified", 0, 5)
		if len(evs) > 0 {
			verifiedEv = &evs[0]
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if verifiedEv == nil {
		t.Fatalf("timed out waiting for bus/master/verified")
	}
	if !strings.Contains(verifiedEv.PayloadJSON, `"transcript_found":true`) {
		t.Fatalf("master failed to inspect worker transcript: %s", verifiedEv.PayloadJSON)
	}

	// Verify obligation recorded dirty_rejected=true and clean resolved git anchor
	obls, _ := st.ListObligations(ctx, "resolved", "lsu")
	if len(obls) != 1 || !strings.Contains(obls[0].ResultJSON, `"dirty_rejected":true`) || obls[0].ResolvedGit == nil || obls[0].ResolvedGit.Branch != "aed/lsu" {
		t.Fatalf("unexpected resolved obligation: %+v", obls)
	}

	// Verify file_touches captured work_output.txt
	touches, _ := st.QueryFileTouches(ctx, "work_output.txt", 10)
	if len(touches) == 0 || touches[0].AgentID != "lsu" {
		t.Fatalf("expected file_touches for work_output.txt by lsu, got %+v", touches)
	}
}

func TestPermissionAutoWorktreeAndDelegateDualRaceAndCrashRecovery(t *testing.T) {
	mockBin, bridgeBin := buildMockBinaries(t)
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	paths, _ := config.ResolvePaths(ws)
	st, _ := store.Open(paths.StateDB)
	defer st.Close()

	crashMarker := filepath.Join(t.TempDir(), "crashed_once")

	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "perm-test", WorkspaceAbs: ws, InitialMaster: "auto_ag", MaxGroundingTTL: 8, WakeDebounceMS: 50},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			"perm":  {Command: mockBin, Args: []string{"-acp-mcp", "-scenario=perm_test"}, MCPTransport: "auto"},
			"crash": {Command: mockBin, Args: []string{"-acp-mcp", "-scenario=echo", "-crash-marker=" + crashMarker}, MCPTransport: "auto"},
		},
		Agents: map[string]config.AgentConfig{
			"auto_ag":  {ID: "auto_ag", Preset: "perm", Worktree: "isolated", PermissionMode: "auto_worktree", Host: "local", MaxTurns: 20},
			"del_ag":   {ID: "del_ag", Preset: "perm", Worktree: "shared", PermissionMode: "delegate", Host: "local", MaxTurns: 20},
			"crash_ag": {ID: "crash_ag", Preset: "crash", Worktree: "shared", PermissionMode: "deny", Host: "local", MaxTurns: 20, Capabilities: []string{"spawn:max_children=1"}},
		},
	}

	ctx := context.Background()
	hb, _ := hub.New(cfg, st, paths)
	_ = hb.Start(ctx)
	defer hb.Close()
	_, _ = st.ForceSetMaster(ctx, "auto_ag")

	mcpSrv := mcp.New(cfg, st, hb, nil, nil)
	pool := harness.NewPool(cfg, st, hb, paths, mcpSrv, bridgeBin)
	pool.SetRecoveryBackoff(50 * time.Millisecond)
	defer pool.StopAll(ctx)

	if err := pool.StartAgent(ctx, "auto_ag"); err != nil {
		t.Fatal(err)
	}
	if err := pool.StartAgent(ctx, "del_ag"); err != nil {
		t.Fatal(err)
	}
	if err := pool.StartAgent(ctx, "crash_ag"); err != nil {
		t.Fatal(err)
	}

	t.Run("spawn inherits deny and retains workspace", func(t *testing.T) {
		_, err := pool.Spawn(ctx, "crash_ag", mcp.SpawnRequest{Name: "child", Mode: "perm", Worktree: "isolated", MaxTurns: 2})
		if err != nil {
			t.Fatal(err)
		}
		turn, err := st.StartTurn(ctx, "child", nil, 8, nil)
		if err != nil {
			t.Fatal(err)
		}
		out, err := pool.RunTurn(ctx, reconcile.TurnInput{TurnID: turn.ID, AgentID: "child", TurnNumber: 1, Prompt: "test perms"})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(out.AgentText, `"optionId":"allow_once"`) {
			t.Error("child bypassed deny")
		}
		child, err := st.GetAgent(ctx, "child")
		if err != nil {
			t.Fatal(err)
		}
		pool.HandleAgentExpired(ctx, *child)
		if _, err = os.Stat(child.WorktreePath); err != nil {
			t.Error(err)
		}
	})
	// 1. auto_worktree: allows inside worktree, denies outside worktree
	t1, _ := st.StartTurn(ctx, "auto_ag", nil, 8, nil)
	out, err := pool.RunTurn(ctx, reconcile.TurnInput{TurnID: t1.ID, AgentID: "auto_ag", TurnNumber: 1, Prompt: "test perms"})
	if err != nil {
		t.Fatalf("auto_ag RunTurn: %v", err)
	}
	if !strings.Contains(out.AgentText, `"optionId":"allow_once"`) || !strings.Contains(out.AgentText, `"optionId":"reject_once"`) {
		t.Fatalf("expected inside=allow_once and outside=reject_once, got: %s", out.AgentText)
	}

	// 2. delegate: approval via local human/reply/<req_id>
	permSub, cancelSub := hb.SubscribeEvents("human/permission/#")
	defer cancelSub()
	go func() {
		for ev := range permSub {
			reqID := strings.TrimPrefix(ev.Topic, "human/permission/")
			_, _ = hb.Ingress(context.Background(), hub.IngressRequest{
				Topic:       "human/reply/" + reqID,
				Sender:      "human:cli",
				PayloadJSON: `{"allow":true}`,
			})
		}
	}()
	t2, _ := st.StartTurn(ctx, "del_ag", nil, 8, nil)
	out2, err := pool.RunTurn(ctx, reconcile.TurnInput{TurnID: t2.ID, AgentID: "del_ag", TurnNumber: 1, Prompt: "test delegate"})
	if err != nil {
		t.Fatalf("del_ag RunTurn: %v", err)
	}
	if strings.Count(out2.AgentText, `"optionId":"allow_once"`) != 2 {
		t.Fatalf("expected both delegated permissions approved via control plane, got: %s", out2.AgentText)
	}

	// 3. crash recovery: first prompt crashes child; pool auto-restarts and flags recovery notice
	recoveredCh := make(chan string, 1)
	pool.SetOnRecovery(func(agentID string, prevTurn int64) {
		recoveredCh <- agentID
	})
	t3, _ := st.StartTurn(ctx, "crash_ag", nil, 8, nil)
	_, err = pool.RunTurn(ctx, reconcile.TurnInput{TurnID: t3.ID, AgentID: "crash_ag", TurnNumber: 1, Prompt: "crash me"})
	if err == nil {
		t.Fatalf("expected first turn on crash_ag to fail due to process exit")
	}
	select {
	case aid := <-recoveredCh:
		if aid != "crash_ag" {
			t.Fatalf("unexpected recovered agent %q", aid)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for crash_ag auto-recovery")
	}

	// Next turn after recovery succeeds!
	t4, _ := st.StartTurn(ctx, "crash_ag", nil, 8, nil)
	out4, err := pool.RunTurn(ctx, reconcile.TurnInput{TurnID: t4.ID, AgentID: "crash_ag", TurnNumber: 2, Prompt: "<recovery-notice/> hello"})
	if err != nil || !strings.Contains(out4.AgentText, "recovered:ok") {
		t.Fatalf("post-recovery turn failed: out=%+v err=%v", out4, err)
	}
}
