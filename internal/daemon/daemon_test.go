package daemon_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

func buildMockACP(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "mockacp")
	cmd := exec.Command("go", "build", "-o", bin, "../testutil/mockacp")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mockacp: %v\n%s", err, string(out))
	}
	return bin
}

func writeTestWorkspace(t *testing.T, mockBin string) (string, string) {
	t.Helper()
	ws := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test"},
		{"config", "user.email", "t@e.com"},
	} {
		c := exec.Command("git", args...)
		c.Dir = ws
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	_ = os.WriteFile(filepath.Join(ws, "README.md"), []byte("hi\n"), 0o644)
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "init"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		_ = c.Run()
	}

	tomlCfg := `
[instance]
name = "daemon-test"
initial_master = "arch"
wake_debounce_ms = 50

[presets.mock]
command = "` + mockBin + `"
args = ["-acp-mcp", "-scenario=echo"]

[agents.arch]
model = "unsupported-model"
preset = "mock"
autostart = true
worktree = "shared"
permission_mode = "auto_worktree"
capabilities = ["emit:#", "sub:#", "wake:#", "obligation:*", "lease:*", "inspect:*"]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "inbox/arch", wake = true }
]

[agents.lsu]
preset = "mock"
autostart = true
worktree = "isolated"
permission_mode = "auto_worktree"
capabilities = ["emit:bus/#", "sub:#", "wake:inbox/lsu", "inspect:*"]
subscriptions = [
  { filter = "inbox/lsu", wake = true }
]
`
	cfgPath := filepath.Join(ws, "aed.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return ws, cfgPath
}

func TestDaemonFlockExclusivityAndRunSockRPCRoundtrips(t *testing.T) {
	mockBin := buildMockACP(t)
	ws, cfgPath := writeTestWorkspace(t, mockBin)
	rtDir, err := os.MkdirTemp("/tmp", "aed-d-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(rtDir)
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- d.Run(ctx) }()

	paths, _ := config.ResolvePaths(ws)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !daemon.IsRunning(paths) {
		t.Fatalf("daemon did not become ready")
	}

	// Verify .aed/run symlink points to RuntimeDir
	target, err := os.Readlink(paths.RunLink)
	if err != nil || target != paths.RuntimeDir {
		t.Fatalf(".aed/run symlink = %q (err=%v), want %q", target, err, paths.RuntimeDir)
	}

	// Second daemon on same workspace MUST fail flock check
	d2, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatal(err)
	}
	if err := d2.Run(ctx); err == nil {
		t.Fatalf("expected second daemon on same workspace to fail flock")
	}

	// Dial run.sock and exercise RPC suite
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	st, err := cl.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Master.Holder != "arch" || len(st.Agents) != 2 {
		t.Fatalf("unexpected status: %+v", st)
	}

	raw, _ := json.Marshal(st)
	if !strings.Contains(string(raw), "unconfirmed") || !strings.Contains(string(raw), "unsupported-model") || !strings.Contains(string(raw), "unsupported selection") || strings.Contains(string(raw), "hidden-value") {
		t.Errorf("missing or unsafe adapter diagnostics: %s", raw)
	}
	// Sub stream + pub roundtrip
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	evCh, err := cl.Sub(subCtx, "bus/#")
	if err != nil {
		t.Fatalf("Sub: %v", err)
	}
	seq, ttl, err := cl.Pub(ctx, "bus/build/ok", `{"ok":true}`)
	if err != nil || seq <= 0 || ttl != 8 {
		t.Fatalf("Pub failed: seq=%d ttl=%d err=%v", seq, ttl, err)
	}
	select {
	case ev := <-evCh:
		if ev.Topic != "bus/build/ok" {
			t.Fatalf("sub got wrong topic: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for sub event")
	}

	// Master pivot via master.set
	m, err := cl.MasterSet(ctx, "lsu")
	if err != nil || m.Holder != "lsu" || m.Epoch != 2 {
		t.Fatalf("MasterSet failed: %+v %v", m, err)
	}

	// Flatline & resume
	if err := cl.Flatline(ctx); err != nil {
		t.Fatalf("Flatline: %v", err)
	}
	st2, _ := cl.Status(ctx)
	if !st2.Flatlined {
		t.Fatalf("expected flatlined=true")
	}
	if err := cl.Resume(ctx); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	// MCP RPC unauthorized token rejected
	_, err = cl.MCPRPC(ctx, "arch", "bad-token", json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected unauthorized error for bad MCP token, got %v", err)
	}

	// Shock + ACPPrompt roundtrip
	out, err := cl.ACPPrompt(ctx, "hello master", nil)
	if err != nil || !strings.Contains(out.AgentText, "echo:ok") {
		t.Fatalf("ACPPrompt failed: out=%+v err=%v", out, err)
	}

	// Graceful down
	if err := cl.Down(ctx); err != nil {
		t.Fatalf("Down: %v", err)
	}
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("daemon Run exited with error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("daemon did not shut down cleanly after Down RPC")
	}
}

func TestDaemonParallelAutostartAgents(t *testing.T) {
	mockBin := buildMockACP(t)
	ws := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test"},
		{"config", "user.email", "t@e.com"},
	} {
		c := exec.Command("git", args...)
		c.Dir = ws
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	_ = os.WriteFile(filepath.Join(ws, "README.md"), []byte("hi\n"), 0o644)
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "init"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		_ = c.Run()
	}

	slowBin := filepath.Join(t.TempDir(), "slow-mockacp.sh")
	script := "#!/bin/sh\nsleep 0.5\nexec " + mockBin + " \"$@\"\n"
	if err := os.WriteFile(slowBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	tomlCfg := `
[instance]
name = "parallel-boot"
initial_master = "arch"
wake_debounce_ms = 50

[presets.mock]
command = "` + slowBin + `"
args = ["-acp-mcp", "-scenario=echo"]

[agents.arch]
preset = "mock"
autostart = true
worktree = "shared"
permission_mode = "auto_worktree"
capabilities = ["emit:#", "sub:#", "inspect:*"]

[agents.w1]
preset = "mock"
autostart = true
worktree = "isolated"
permission_mode = "auto_worktree"
capabilities = ["emit:bus/#", "sub:#", "inspect:*"]

[agents.w2]
preset = "mock"
autostart = true
worktree = "isolated"
permission_mode = "auto_worktree"
capabilities = ["emit:bus/#", "sub:#", "inspect:*"]

[agents.w3]
preset = "mock"
autostart = true
worktree = "isolated"
permission_mode = "auto_worktree"
capabilities = ["emit:bus/#", "sub:#", "inspect:*"]
`
	cfgPath := filepath.Join(ws, "aed.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	rtDir, err := os.MkdirTemp("/tmp", "aed-pb-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rtDir) })
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	d, err := daemon.New(cfgPath, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	t0 := time.Now()
	go func() { done <- d.Run(ctx) }()

	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	elapsed := time.Since(t0)
	if !daemon.IsRunning(paths) {
		t.Fatal("daemon did not become ready")
	}
	cancel()
	<-done

	if elapsed >= 1400*time.Millisecond {
		t.Fatalf("autostart took %v for 4x500ms agents; expected parallel boot <1.4s", elapsed)
	}
}
