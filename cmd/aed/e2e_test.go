package main_test

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNorthStarEndToEndBinaryCLIAndACPWorkflow(t *testing.T) {
	binDir := t.TempDir()
	aedBin := filepath.Join(binDir, "aed")
	mockBin := filepath.Join(binDir, "mockacp")

	// Build real static aed binary (CGO_ENABLED=0) and mockacp binary
	buildAED := exec.Command("go", "build", "-o", aedBin, ".")
	buildAED.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildAED.CombinedOutput(); err != nil {
		t.Fatalf("build aed binary: %v\n%s", err, string(out))
	}
	buildMock := exec.Command("go", "build", "-o", mockBin, "../../internal/testutil/mockacp")
	if out, err := buildMock.CombinedOutput(); err != nil {
		t.Fatalf("build mockacp: %v\n%s", err, string(out))
	}

	// Create temp git repo workspace
	ws := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "E2E"},
		{"config", "user.email", "e2e@aed.local"},
	} {
		c := exec.Command("git", args...)
		c.Dir = ws
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	_ = os.WriteFile(filepath.Join(ws, "README.md"), []byte("# E2E\n"), 0o644)
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "init"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		_ = c.Run()
	}

	// Configure heterogeneous team:
	//   arch: MCP-over-ACP (master_inspect)
	//   lsu:  mcp-stdio via real compiled `aed mcp-stdio` (worker_obl, isolated worktree)
	tomlCfg := `
[instance]
name = "e2e-northstar"
initial_master = "arch"
wake_debounce_ms = 50

[presets.master_acp]
command = "` + mockBin + `"
args = ["-acp-mcp", "-scenario=master_inspect"]
mcp_transport = "auto"

[presets.worker_stdio]
command = "` + mockBin + `"
args = ["-scenario=worker_obl"]
mcp_transport = "stdio"

[agents.arch]
preset = "master_acp"
autostart = true
worktree = "shared"
permission_mode = "auto_worktree"
capabilities = ["emit:#", "sub:#", "wake:#", "obligation:*", "lease:*", "inspect:*"]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "inbox/arch", wake = true }
]

[agents.lsu]
preset = "worker_stdio"
autostart = true
worktree = "isolated"
permission_mode = "auto_worktree"
capabilities = ["emit:bus/#", "sub:#", "wake:inbox/lsu", "obligation:claim", "obligation:resolve", "inspect:*"]
subscriptions = [
  { filter = "inbox/lsu", wake = true }
]
`
	cfgPath := filepath.Join(ws, "aed.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	rtDir, err := os.MkdirTemp("/tmp", "aed-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(rtDir)

	runCLI := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(aedBin, args...)
		cmd.Dir = ws
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+rtDir)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("aed %v failed: %v\n%s", args, err, string(out))
		}
		return string(out)
	}

	// Ensure daemon always shuts down on test exit
	t.Cleanup(func() {
		cmd := exec.Command(aedBin, "down", cfgPath)
		cmd.Dir = ws
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+rtDir)
		_ = cmd.Run()
	})

	// 1. aed up (idempotent setsid daemonization)
	upOut := runCLI("up", cfgPath)
	if !strings.Contains(upOut, "running") && !strings.Contains(upOut, "started") {
		t.Fatalf("unexpected up output: %s", upOut)
	}
	// Idempotent second up
	_ = runCLI("up", cfgPath)

	// 2. aed status
	stOut := runCLI("status", cfgPath)
	if !strings.Contains(stOut, "arch") || !strings.Contains(stOut, "lsu") || !strings.Contains(stOut, "master") {
		t.Fatalf("unexpected status output:\n%s", stOut)
	}

	// 3. Start `aed sub bus/master/verified` in background to verify live event streaming
	subCmd := exec.Command(aedBin, "sub", "bus/master/verified")
	subCmd.Dir = ws
	subCmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+rtDir)
	subOutPipe, err := subCmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := subCmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if subCmd.Process != nil {
			_ = subCmd.Process.Kill()
		}
	}()
	verifiedCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(subOutPipe)
		for sc.Scan() {
			line := sc.Text()
			if strings.Contains(line, "bus/master/verified") {
				verifiedCh <- line
				return
			}
		}
	}()

	// 4. Connect `aed acp`, send session/prompt to Master, then disconnect while background loop completes!
	acpCmd := exec.Command(aedBin, "acp", cfgPath)
	acpCmd.Dir = ws
	acpCmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+rtDir)
	acpIn, _ := acpCmd.StdinPipe()
	acpOut, _ := acpCmd.StdoutPipe()
	if err := acpCmd.Start(); err != nil {
		t.Fatal(err)
	}
	acpSc := bufio.NewScanner(acpOut)
	acpSc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	sendACP := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = acpIn.Write(append(b, '\n'))
	}
	waitACPID := func(want int) {
		for acpSc.Scan() {
			var m map[string]any
			if json.Unmarshal(acpSc.Bytes(), &m) == nil {
				if id, ok := m["id"].(float64); ok && int(id) == want {
					return
				}
			}
		}
		t.Fatalf("aed acp exited before response id=%d", want)
	}
	sendACP(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	waitACPID(1)
	sendACP(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": ws}})
	waitACPID(2)
	sendACP(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": "aed-master", "prompt": []map[string]any{{"type": "text", "text": "start northstar"}}},
	})
	waitACPID(3)
	// Disconnect client immediately
	_ = acpIn.Close()
	_ = acpCmd.Wait()

	// 5. Wait for full autonomous loop (arch -> obligation -> lsu via real `aed mcp-stdio` -> dirty reject -> git commit -> resolve -> arch FTS5 inspect -> bus/master/verified)!
	select {
	case line := <-verifiedCh:
		if !strings.Contains(line, `"transcript_found":true`) {
			t.Fatalf("expected transcript_found:true in verified event, got: %s", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for E2E North Star verified event")
	}

	// 6. Exercise pub, master, flatline, resume, shock, down
	pubOut := runCLI("pub", "bus/ci/ping", `{"ok":true}`)
	if !strings.Contains(pubOut, "ttl=8") {
		t.Fatalf("unexpected pub output: %s", pubOut)
	}
	mOut := runCLI("master")
	if !strings.Contains(mOut, "arch") {
		t.Fatalf("unexpected master output: %s", mOut)
	}
	mSetOut := runCLI("master", "set", "lsu")
	if !strings.Contains(mSetOut, "lsu") {
		t.Fatalf("unexpected master set output: %s", mSetOut)
	}
	_ = runCLI("flatline")
	_ = runCLI("resume")
	_ = runCLI("shock", "arch", "wake check")
	downOut := runCLI("down", cfgPath)
	if !strings.Contains(downOut, "stopped") {
		t.Fatalf("unexpected down output: %s", downOut)
	}
}
