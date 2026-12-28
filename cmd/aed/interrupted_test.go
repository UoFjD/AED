package main_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/store"
)

func TestCLIInterruptedListAckPersistAndRefusal(t *testing.T) {
	aedBin := filepath.Join(t.TempDir(), "aed")
	build := exec.Command("go", "build", "-o", aedBin, ".")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build aed binary: %v\n%s", err, string(out))
	}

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
	if err := os.WriteFile(filepath.Join(ws, "README.md"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"add", "README.md"}, {"commit", "-m", "init"}} {
		c := exec.Command("git", args...)
		c.Dir = ws
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	tomlCfg := `
[instance]
name = "interrupted-cli"
initial_master = "arch"
wake_debounce_ms = 50

[presets.noop]
command = "/bin/true"

[agents.arch]
preset = "noop"
autostart = false
worktree = "shared"
permission_mode = "deny"
capabilities = ["inspect:*"]
`
	cfgPath := filepath.Join(ws, "aed.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatalf("seed store open: %v", err)
	}
	if err := st.UpsertAgent(ctx, store.Agent{
		ID: "arch", Preset: "noop", Host: "local", WorktreeMode: "shared",
		WorktreePath: ws, State: "idle", MaxTurns: 20,
	}); err != nil {
		t.Fatal(err)
	}
	running, err := st.StartTurn(ctx, "arch", []int64{4, 9}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := st.StartTurn(ctx, "arch", []int64{5}, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.EndTurn(ctx, completed.ID, nil, 0, 0, 0, "end_turn"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	rtDir, err := os.MkdirTemp("/tmp", "aed-int-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rtDir) })

	runCLI := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.Command(aedBin, args...)
		cmd.Dir = ws
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+rtDir)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	start := func() {
		t.Helper()
		out, err := runCLI("up", cfgPath)
		if err != nil {
			t.Fatalf("aed up failed: %v\n%s", err, out)
		}
	}
	stop := func() {
		t.Helper()
		out, err := runCLI("down", cfgPath)
		if err != nil {
			t.Fatalf("aed down failed: %v\n%s", err, out)
		}
	}
	start()
	t.Cleanup(func() { _, _ = runCLI("down", cfgPath) })

	// Restart recovery marked the running turn interrupted; list must show it.
	listOut, err := runCLI("interrupted", "-c", cfgPath, "list")
	if err != nil {
		t.Fatalf("aed interrupted list failed: %v\n%s", err, listOut)
	}
	for _, want := range []string{
		fmt.Sprintf("turn=%d", running.ID),
		"agent=arch",
		"trigger_seqs=[4,9]",
		"aed pub inbox/arch",
	} {
		if !strings.Contains(listOut, want) {
			t.Fatalf("interrupted list missing %q:\n%s", want, listOut)
		}
	}
	if strings.Contains(listOut, fmt.Sprintf("turn=%d ", completed.ID)) {
		t.Fatalf("interrupted list included non-interrupted turn %d:\n%s", completed.ID, listOut)
	}

	// Non-interrupted turns are refused.
	badOut, err := runCLI("interrupted", "-c", cfgPath, "ack", fmt.Sprintf("%d", completed.ID))
	if err == nil || !strings.Contains(badOut, "not interrupted") {
		t.Fatalf("ack non-interrupted = err %v out:\n%s", err, badOut)
	}

	// Explicit ack succeeds and shows manual re-dispatch via existing pub.
	ackOut, err := runCLI("interrupted", "-c", cfgPath, "ack", fmt.Sprintf("%d", running.ID))
	if err != nil {
		t.Fatalf("aed interrupted ack failed: %v\n%s", err, ackOut)
	}
	for _, want := range []string{
		fmt.Sprintf("acknowledged turn=%d", running.ID),
		"aed pub inbox/arch",
	} {
		if !strings.Contains(ackOut, want) {
			t.Fatalf("interrupted ack missing %q:\n%s", want, ackOut)
		}
	}
	afterAck, err := runCLI("interrupted", "-c", cfgPath, "list")
	if err != nil {
		t.Fatalf("list after ack failed: %v\n%s", err, afterAck)
	}
	if strings.Contains(afterAck, fmt.Sprintf("turn=%d ", running.ID)) {
		t.Fatalf("acked turn still listed:\n%s", afterAck)
	}

	stop()
	// Durable evidence and outcome stay intact; ack must not replay or emit inbox work.
	st, err = store.Open(paths.StateDB)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	got, err := st.GetTurn(ctx, running.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "interrupted" || got.StopReason != "interrupted" || got.AcknowledgedAt == nil {
		t.Fatalf("turn after ack = %+v, want interrupted with ack timestamp", got)
	}
	turns, err := st.ListTurns(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(turns) != 2 {
		t.Fatalf("turn count after ack = %d, want 2 (no replay)", len(turns))
	}
	events, err := st.ListEventsSince(ctx, "#", 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range events {
		if ev.Topic == "inbox/arch" {
			t.Fatalf("ack produced inbox/arch replay event: %+v", ev)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Ack persists across daemon restart and list stays empty.
	start()
	defer stop()
	restartList, err := runCLI("interrupted", "-c", cfgPath)
	if err != nil {
		t.Fatalf("interrupted list after restart failed: %v\n%s", err, restartList)
	}
	if strings.Contains(restartList, fmt.Sprintf("turn=%d ", running.ID)) {
		t.Fatalf("acked turn reappeared after restart:\n%s", restartList)
	}
}
