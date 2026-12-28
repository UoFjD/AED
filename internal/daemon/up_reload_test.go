package daemon_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

func startReloadDaemon(t *testing.T, cfgPath string) *daemon.Client {
	t.Helper()
	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("daemon did not stop")
		}
	})
	timeout := time.After(5 * time.Second)
	for {
		if cl, err := daemon.Dial(d.Paths().RunSock); err == nil {
			t.Cleanup(func() { _ = cl.Close() })
			return cl
		}
		select {
		case err := <-done:
			close(done)
			t.Fatalf("daemon exited before ready: %v", err)
		case <-timeout:
			t.Fatal("daemon did not become ready")
		case <-time.After(10 * time.Millisecond):
		}
	}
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

	cl := startReloadDaemon(t, cfgPath)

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

	cl := startReloadDaemon(t, cfgPath)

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
