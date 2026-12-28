package main_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

type restartTurnRow struct {
	ID          int64
	AgentID     string
	Status      string
	StopReason  string
	TriggerSeqs []int64
}

func listRestartTurns(dbPath, agentID string) ([]restartTurnRow, error) {
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", dbPath))
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.Query(`
		SELECT id, agent_id, status, COALESCE(stop_reason, ''), trigger_seqs_json
		FROM turns WHERE agent_id = ? ORDER BY id ASC`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []restartTurnRow
	for rows.Next() {
		var tr restartTurnRow
		var triggerJSON string
		if err := rows.Scan(&tr.ID, &tr.AgentID, &tr.Status, &tr.StopReason, &triggerJSON); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(triggerJSON), &tr.TriggerSeqs)
		out = append(out, tr)
	}
	return out, rows.Err()
}

func waitForRestart(t *testing.T, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ok, err := cond()
		if ok {
			return
		}
		if err != nil {
			lastErr = err
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				t.Fatalf("timed out waiting for %s: %v", what, lastErr)
			}
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func readRestartLockPID(lockPath string) (int, error) {
	b, err := os.ReadFile(lockPath)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(b)))
}

func verifyRestartDaemonPID(pid int, cfgPath string) error {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return err
	}
	args := strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")
	hasDaemon, hasConfig := false, false
	for _, arg := range args {
		if arg == "_daemon" {
			hasDaemon = true
		}
		if arg == cfgPath {
			hasConfig = true
		}
	}
	if !hasDaemon || !hasConfig {
		return fmt.Errorf("pid %d cmdline %q is not this test daemon", pid, args)
	}
	return nil
}

func parseRestartPubSeq(t *testing.T, out string) int64 {
	t.Helper()
	for _, field := range strings.Fields(out) {
		if strings.HasPrefix(field, "seq=") {
			seq, err := strconv.ParseInt(strings.TrimPrefix(field, "seq="), 10, 64)
			if err == nil {
				return seq
			}
		}
	}
	t.Fatalf("published output missing seq: %q", out)
	return 0
}

func containsRestartSeq(seqs []int64, want int64) bool {
	for _, seq := range seqs {
		if seq == want {
			return true
		}
	}
	return false
}

func TestDaemonRestartMarksRunningInterruptedAndRunsNewTurn(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux /proc and SIGKILL semantics")
	}

	binDir := t.TempDir()
	aedBin := filepath.Join(binDir, "aed")
	mockBin := filepath.Join(binDir, "mockacp")

	buildAED := exec.Command("go", "build", "-o", aedBin, ".")
	buildAED.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildAED.CombinedOutput(); err != nil {
		t.Fatalf("build aed binary: %v\n%s", err, string(out))
	}
	buildMock := exec.Command("go", "build", "-o", mockBin, "../../internal/testutil/mockacp")
	if out, err := buildMock.CombinedOutput(); err != nil {
		t.Fatalf("build mockacp: %v\n%s", err, string(out))
	}

	ws := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Restart"},
		{"config", "user.email", "restart@aed.local"},
	} {
		c := exec.Command("git", args...)
		c.Dir = ws
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	if err := os.WriteFile(filepath.Join(ws, "README.md"), []byte("# Restart\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "init"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}

	blockMarker := filepath.Join(t.TempDir(), "first-prompt.blocked")
	tomlCfg := `
[instance]
name = "restart-test"
initial_master = "arch"
wake_debounce_ms = 20

[presets.mock]
command = "` + mockBin + `"
args = ["-acp-mcp", "-scenario=block_once", "-block-marker=` + blockMarker + `"]

[agents.arch]
preset = "mock"
autostart = true
worktree = "shared"
permission_mode = "auto_worktree"
capabilities = ["emit:#", "sub:#", "wake:#", "obligation:*", "lease:*", "inspect:*"]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "inbox/arch", wake = true }
]
`
	cfgPath := filepath.Join(ws, "aed.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	rtDir, err := os.MkdirTemp("/tmp", "aed-restart-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rtDir) })
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}

	runCLI := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(aedBin, args...)
		cmd.Dir = ws
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("aed %v failed: %v\n%s", args, err, string(out))
		}
		return string(out)
	}

	t.Cleanup(func() {
		down := exec.Command(aedBin, "down", cfgPath)
		down.Dir = ws
		_ = down.Run()
		if pid, err := readRestartLockPID(paths.LockFile); err == nil && pid > 0 {
			if err := verifyRestartDaemonPID(pid, cfgPath); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})

	upOut := runCLI("up", cfgPath)
	if !strings.Contains(upOut, "started") {
		t.Fatalf("unexpected first up output: %s", upOut)
	}
	firstPID, err := readRestartLockPID(paths.LockFile)
	if err != nil {
		t.Fatalf("read lock pid: %v", err)
	}
	if err := verifyRestartDaemonPID(firstPID, cfgPath); err != nil {
		t.Fatalf("verify first daemon pid: %v", err)
	}

	// Start a real turn and wait until it is recorded as running with mockacp blocked inside session/prompt.
	firstPub := runCLI("pub", "inbox/arch", `{"trigger":"before-kill"}`)
	firstSeq := parseRestartPubSeq(t, firstPub)

	var firstTurn restartTurnRow
	waitForRestart(t, 10*time.Second, "first turn running in DB", func() (bool, error) {
		turns, err := listRestartTurns(paths.StateDB, "arch")
		if err != nil {
			return false, err
		}
		for _, tr := range turns {
			if tr.Status == "running" {
				firstTurn = tr
				return true, nil
			}
		}
		return false, nil
	})
	waitForRestart(t, 5*time.Second, "mockacp blocked on first prompt", func() (bool, error) {
		_, err := os.Stat(blockMarker)
		return err == nil, err
	})
	if !containsRestartSeq(firstTurn.TriggerSeqs, firstSeq) {
		t.Fatalf("first turn trigger seqs = %v, want seq %d", firstTurn.TriggerSeqs, firstSeq)
	}

	// SIGKILL only the daemon identified by this workspace's lock file and verified cmdline.
	if err := syscall.Kill(firstPID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL test daemon pid %d: %v", firstPID, err)
	}
	waitForRestart(t, 5*time.Second, "first daemon gone", func() (bool, error) {
		if daemon.IsRunning(paths) {
			return false, nil
		}
		if err := verifyRestartDaemonPID(firstPID, cfgPath); err == nil {
			return false, nil
		}
		return true, nil
	})

	// Restart against the same workspace/config/state.db.
	upOut = runCLI("up", cfgPath)
	if !strings.Contains(upOut, "started") {
		t.Fatalf("unexpected restart up output: %s", upOut)
	}
	secondPID, err := readRestartLockPID(paths.LockFile)
	if err != nil {
		t.Fatalf("read restart lock pid: %v", err)
	}
	if secondPID == firstPID {
		t.Fatalf("restart reused killed daemon pid %d", firstPID)
	}
	if err := verifyRestartDaemonPID(secondPID, cfgPath); err != nil {
		t.Fatalf("verify restarted daemon pid: %v", err)
	}
	statusOut := runCLI("status", cfgPath)
	if !strings.Contains(statusOut, "arch") {
		t.Fatalf("unexpected restarted status output:\n%s", statusOut)
	}

	// The interrupted turn must be marked interrupted without creating a replay turn.
	waitForRestart(t, 5*time.Second, "first turn marked interrupted", func() (bool, error) {
		turns, err := listRestartTurns(paths.StateDB, "arch")
		if err != nil {
			return false, err
		}
		if len(turns) != 1 {
			return false, fmt.Errorf("turns after restart = %+v, want only interrupted turn %d", turns, firstTurn.ID)
		}
		tr := turns[0]
		if tr.ID != firstTurn.ID || tr.Status != "interrupted" || tr.StopReason != "interrupted" {
			return false, fmt.Errorf("turn after restart = %+v, want id=%d status=interrupted stop_reason=interrupted", tr, firstTurn.ID)
		}
		return true, nil
	})

	// The restarted instance must still execute a brand-new turn successfully.
	secondPub := runCLI("pub", "inbox/arch", `{"trigger":"after-restart"}`)
	secondSeq := parseRestartPubSeq(t, secondPub)
	var secondTurn restartTurnRow
	waitForRestart(t, 10*time.Second, "new turn completed after restart", func() (bool, error) {
		turns, err := listRestartTurns(paths.StateDB, "arch")
		if err != nil {
			return false, err
		}
		for _, tr := range turns {
			if tr.ID != firstTurn.ID && tr.Status == "completed" {
				secondTurn = tr
				return true, nil
			}
		}
		return false, nil
	})

	turns, err := listRestartTurns(paths.StateDB, "arch")
	if err != nil {
		t.Fatal(err)
	}
	if len(turns) != 2 {
		t.Fatalf("final turns = %+v, want exactly interrupted + new turn", turns)
	}
	if turns[0].ID != firstTurn.ID || turns[0].Status != "interrupted" || turns[0].StopReason != "interrupted" {
		t.Fatalf("old turn changed after restart/new turn: %+v", turns[0])
	}
	if secondTurn.ID == firstTurn.ID || secondTurn.StopReason != "end_turn" {
		t.Fatalf("unexpected new turn: %+v", secondTurn)
	}
	if !containsRestartSeq(secondTurn.TriggerSeqs, secondSeq) {
		t.Fatalf("new turn trigger seqs = %v, want seq %d", secondTurn.TriggerSeqs, secondSeq)
	}
	if containsRestartSeq(secondTurn.TriggerSeqs, firstSeq) {
		t.Fatalf("new turn replayed old trigger seq %d: %v", firstSeq, secondTurn.TriggerSeqs)
	}
}
