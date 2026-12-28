package daemon_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

func writeReloadConfig(t *testing.T, path, model, archPerm string, archCap, lsuCap int, extraAgent bool) {
	t.Helper()
	extra := ""
	if extraAgent {
		extra = fmt.Sprintf(`
[agents.gamma]
model = %q
preset = "mock"
worktree = "shared"
permission_mode = "delegate"
max_turns = 7
`, model)
	}
	body := fmt.Sprintf(`
[instance]
name = "reload-test"
initial_master = "arch"
wake_debounce_ms = 50

[presets.mock]
command = "/bin/true"

[agents.arch]
model = %q
preset = "mock"
worktree = "shared"
permission_mode = %q
max_turns = %d

[agents.lsu]
model = %q
preset = "mock"
worktree = "shared"
permission_mode = "delegate"
max_turns = %d
%s`, model, archPerm, archCap, model, lsuCap, extra)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func startReloadDaemon(t *testing.T, cfgPath string) (*daemon.Client, *daemon.Daemon, func()) {
	t.Helper()
	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()

	paths, err := config.ResolvePaths(filepath.Dir(cfgPath))
	if err != nil {
		cancel()
		t.Fatalf("ResolvePaths: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !daemon.IsRunning(paths) {
		cancel()
		t.Fatalf("daemon did not become ready")
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		cancel()
		t.Fatalf("Dial: %v", err)
	}
	cleanup := func() {
		_ = cl.Close()
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("daemon did not stop")
		}
	}
	return cl, d, cleanup
}

func agentCapsByID(t *testing.T, cl *daemon.Client) map[string]int {
	t.Helper()
	st, err := cl.Status(context.Background())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	caps := make(map[string]int, len(st.Agents))
	for _, ag := range st.Agents {
		caps[ag.ID] = ag.MaxTurns
	}
	return caps
}

func TestUpReloadStaticTurnLimitsIdempotentAndSorted(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	ws := t.TempDir()
	cfgPath := filepath.Join(ws, "aed.toml")
	writeReloadConfig(t, cfgPath, "model-a", "delegate", 10, 20, false)

	cl, _, cleanup := startReloadDaemon(t, cfgPath)
	defer cleanup()

	res, err := cl.Reload(context.Background(), cfgPath)
	if err != nil {
		t.Fatalf("unchanged Reload: %v", err)
	}
	if len(res.Changes) != 0 {
		t.Fatalf("unchanged Reload changes = %+v, want none", res.Changes)
	}

	writeReloadConfig(t, cfgPath, "model-a", "delegate", 15, 25, false)
	res, err = cl.Reload(context.Background(), cfgPath)
	if err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if len(res.Changes) != 2 {
		t.Fatalf("Reload changes = %+v, want 2", res.Changes)
	}
	if res.Changes[0].AgentID != "arch" || res.Changes[0].OldMaxTurns != 10 || res.Changes[0].NewMaxTurns != 15 {
		t.Fatalf("change[0] = %+v, want arch 10->15", res.Changes[0])
	}
	if res.Changes[1].AgentID != "lsu" || res.Changes[1].OldMaxTurns != 20 || res.Changes[1].NewMaxTurns != 25 {
		t.Fatalf("change[1] = %+v, want lsu 20->25", res.Changes[1])
	}
	caps := agentCapsByID(t, cl)
	if caps["arch"] != 15 || caps["lsu"] != 25 {
		t.Fatalf("caps after Reload = %v, want arch=15 lsu=25", caps)
	}

	// Comparing against the last applied caps makes an unchanged reload a no-op.
	res, err = cl.Reload(context.Background(), cfgPath)
	if err != nil {
		t.Fatalf("second Reload: %v", err)
	}
	if len(res.Changes) != 0 {
		t.Fatalf("second Reload changes = %+v, want none", res.Changes)
	}
	caps = agentCapsByID(t, cl)
	if caps["arch"] != 15 || caps["lsu"] != 25 {
		t.Fatalf("caps after second Reload = %v, want arch=15 lsu=25", caps)
	}
}

func TestUpReloadRejectsUnsupportedMixedChangeWithoutPartialApply(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	ws := t.TempDir()
	cfgPath := filepath.Join(ws, "aed.toml")
	writeReloadConfig(t, cfgPath, "model-a", "delegate", 10, 20, false)

	cl, _, cleanup := startReloadDaemon(t, cfgPath)
	defer cleanup()

	cases := []struct {
		name       string
		model      string
		archPerm   string
		archCap    int
		lsuCap     int
		extraAgent bool
	}{
		{name: "model", model: "model-b", archPerm: "delegate", archCap: 11, lsuCap: 20},
		{name: "permission", model: "model-a", archPerm: "deny", archCap: 11, lsuCap: 20},
		{name: "membership", model: "model-a", archPerm: "delegate", archCap: 11, lsuCap: 20, extraAgent: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			writeReloadConfig(t, cfgPath, tc.model, tc.archPerm, tc.archCap, tc.lsuCap, tc.extraAgent)
			_, err := cl.Reload(context.Background(), cfgPath)
			if err == nil {
				t.Fatalf("Reload succeeded, want restart-required error")
			}
			if !strings.Contains(strings.ToLower(err.Error()), "restart") {
				t.Fatalf("Reload error = %q, want restart required", err)
			}
			caps := agentCapsByID(t, cl)
			if caps["arch"] != 10 || caps["lsu"] != 20 {
				t.Fatalf("partial apply after rejected reload: caps = %v, want arch=10 lsu=20", caps)
			}
		})
	}
}
