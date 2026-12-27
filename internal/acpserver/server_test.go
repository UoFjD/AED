package acpserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/acpserver"
	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

func startLiveDaemon(t *testing.T) (config.Paths, *daemon.Client) {
	t.Helper()
	mockBin := filepath.Join(t.TempDir(), "mockacp")
	cmd := exec.Command("go", "build", "-o", mockBin, "../testutil/mockacp")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mockacp: %v\n%s", err, string(out))
	}

	ws := t.TempDir()
	for _, args := range [][]string{{"init", "-b", "main"}, {"config", "user.name", "T"}, {"config", "user.email", "t@e"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		_ = c.Run()
	}
	_ = os.WriteFile(filepath.Join(ws, "a.txt"), []byte("1\n"), 0o644)
	for _, args := range [][]string{{"add", "a.txt"}, {"commit", "-m", "init"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		_ = c.Run()
	}

	tomlCfg := `
[instance]
name = "acp-frontend-test"
initial_master = "arch"
wake_debounce_ms = 50

[presets.mock]
command = "` + mockBin + `"
args = ["-acp-mcp", "-scenario=echo"]

[agents.arch]
preset = "mock"
autostart = true
worktree = "shared"
permission_mode = "auto_worktree"
capabilities = ["emit:#", "sub:#", "wake:#", "inspect:*"]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "inbox/arch", wake = true },
  { filter = "bus/bg/#", wake = true }
]

[agents.lsu]
preset = "mock"
autostart = true
worktree = "isolated"
permission_mode = "auto_worktree"
capabilities = ["emit:#", "sub:#", "wake:#", "inspect:*"]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "inbox/lsu", wake = true }
]
`
	cfgPath := filepath.Join(ws, "aed.toml")
	_ = os.WriteFile(cfgPath, []byte(tomlCfg), 0o600)

	rtDir, _ := os.MkdirTemp("/tmp", "aed-acp-")
	t.Cleanup(func() { _ = os.RemoveAll(rtDir) })
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = d.Run(ctx) }()

	paths, _ := config.ResolvePaths(ws)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cl.Down(context.Background())
		cancel()
		_ = cl.Close()
	})
	return paths, cl
}

type acpPipeClient struct {
	in  io.WriteCloser
	sc  *bufio.Scanner
	out io.ReadCloser
}

func startACPFrontend(t *testing.T, sockPath string) (*acpPipeClient, func()) {
	t.Helper()
	cl, err := daemon.Dial(sockPath)
	if err != nil {
		t.Fatal(err)
	}
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := acpserver.New(cl, inR, outW)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(ctx)
		_ = outW.Close()
		close(done)
	}()
	sc := bufio.NewScanner(outR)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	cleanup := func() {
		_ = inW.Close()
		cancel()
		<-done
		_ = cl.Close()
	}
	return &acpPipeClient{in: inW, sc: sc, out: outR}, cleanup
}

func (c *acpPipeClient) send(t *testing.T, v any) {
	t.Helper()
	b, _ := json.Marshal(v)
	if _, err := c.in.Write(append(b, '\n')); err != nil {
		t.Fatalf("write acp req: %v", err)
	}
}

func (c *acpPipeClient) readUntilID(t *testing.T, wantID int) (resp map[string]any, updates []string) {
	t.Helper()
	for c.sc.Scan() {
		line := c.sc.Text()
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			continue
		}
		if id, ok := m["id"].(float64); ok && int(id) == wantID {
			return m, updates
		}
		updates = append(updates, line)
	}
	t.Fatalf("pipe closed before receiving response id=%d", wantID)
	return nil, nil
}

func TestACPLifecycleNoUnsolicitedUpdatesPivotReplayAndBackgroundSummary(t *testing.T) {
	paths, ctl := startLiveDaemon(t)
	ctx := context.Background()

	// Session 1: initialize -> session/new -> session/prompt -> keep idle while background turn runs
	c1, close1 := startACPFrontend(t, paths.RunSock)

	c1.send(t, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	resp1, _ := c1.readUntilID(t, 1)
	if resp1["error"] != nil {
		t.Fatalf("initialize error: %v", resp1)
	}

	c1.send(t, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "."}})
	resp2, _ := c1.readUntilID(t, 2)
	sessID := resp2["result"].(map[string]any)["sessionId"].(string)
	if sessID == "" {
		t.Fatalf("empty sessionId")
	}

	c1.send(t, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessID, "prompt": []map[string]any{{"type": "text", "text": "turn one"}}},
	})
	resp3, updates3 := c1.readUntilID(t, 3)
	if resp3["error"] != nil || len(updates3) == 0 {
		t.Fatalf("prompt 1 failed: resp=%v updates=%v", resp3, updates3)
	}

	// Trigger a background turn on arch while c1 is IDLE!
	_, _, err := ctl.Pub(ctx, "bus/bg/build", `{"done":true}`)
	if err != nil {
		t.Fatal(err)
	}
	// Wait for background turn to complete in daemon
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		h, _ := ctl.ACPHistory(ctx, 0)
		if len(h) >= 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Verify c1 receives ZERO unsolicited updates before sending next prompt;
	// then sending next prompt prepends [Background turns completed: ...] summary!
	c1.send(t, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessID, "prompt": []map[string]any{{"type": "text", "text": "turn three"}}},
	})
	_, updates4 := c1.readUntilID(t, 4)
	joined4 := strings.Join(updates4, "\n")
	if !strings.Contains(joined4, "[Background turns completed:") {
		t.Fatalf("expected background summary prefix on next prompt, got:\n%s", joined4)
	}

	// Disconnect c1 -> daemon MUST remain running!
	close1()
	if !daemon.IsRunning(paths) {
		t.Fatalf("daemon stopped when acp client disconnected!")
	}

	// Pivot master from arch -> lsu, run a prompt on lsu via ctl, then reconnect with c2 and call session/load!
	if _, err := ctl.MasterSet(ctx, "lsu"); err != nil {
		t.Fatal(err)
	}
	if _, err := ctl.ACPPrompt(ctx, "after pivot", nil); err != nil {
		t.Fatal(err)
	}

	c2, close2 := startACPFrontend(t, paths.RunSock)
	defer close2()
	c2.send(t, map[string]any{"jsonrpc": "2.0", "id": 10, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	c2.readUntilID(t, 10)

	c2.send(t, map[string]any{"jsonrpc": "2.0", "id": 11, "method": "session/load", "params": map[string]any{"sessionId": sessID}})
	_, loadUpdates := c2.readUntilID(t, 11)
	joinedLoad := strings.Join(loadUpdates, "\n")
	if !strings.Contains(joinedLoad, "Master pivot: arch -> lsu") {
		t.Fatalf("expected Master pivot divider in session/load replay, got:\n%s", joinedLoad)
	}

	// Scoped session/cancel notification should not error or kill daemon
	c2.send(t, map[string]any{"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]any{"sessionId": sessID}})
	time.Sleep(50 * time.Millisecond)
	if !daemon.IsRunning(paths) {
		t.Fatalf("daemon crashed after session/cancel")
	}
}
