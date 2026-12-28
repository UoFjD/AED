package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
)

func TestLoadAppliesDefaultsAndResolvesWorkspace(t *testing.T) {
	dir := t.TempDir()
	tomlContent := `
[instance]
name = "demo-cpu"
initial_master = "arch"

[presets.claude]
command = "claude-agent-acp"

[agents.arch]
preset = "claude"
autostart = true
capabilities = ["emit:inbox/#", "sub:#", "wake:#", "obligation:*", "lease:*", "inspect:*"]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "bus/#", wake = false }
]
`
	cfgPath := filepath.Join(dir, "aed.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Instance.Name != "demo-cpu" {
		t.Fatalf("name = %q, want demo-cpu", cfg.Instance.Name)
	}
	if cfg.Instance.WorkspaceAbs != dir {
		t.Fatalf("WorkspaceAbs = %q, want %q", cfg.Instance.WorkspaceAbs, dir)
	}
	if cfg.Instance.MaxGroundingTTL != 8 {
		t.Fatalf("MaxGroundingTTL = %d, want 8", cfg.Instance.MaxGroundingTTL)
	}
	if cfg.Instance.WakeDebounceMS != 500 {
		t.Fatalf("WakeDebounceMS = %d, want 500", cfg.Instance.WakeDebounceMS)
	}
	if cfg.Instance.DefaultLeaseTTLSec != 900 {
		t.Fatalf("DefaultLeaseTTLSec = %d, want 900", cfg.Instance.DefaultLeaseTTLSec)
	}
	if !cfg.MQTT.UnixSocket {
		t.Fatalf("MQTT.UnixSocket = false, want default true")
	}
	if len(cfg.MQTT.GroundingPrincipals) != 1 || cfg.MQTT.GroundingPrincipals[0] != "ext:*" {
		t.Fatalf("GroundingPrincipals = %v, want [ext:*]", cfg.MQTT.GroundingPrincipals)
	}
	arch := cfg.Agents["arch"]
	if arch.Worktree != "shared" {
		t.Fatalf("arch.Worktree = %q, want shared", arch.Worktree)
	}
	if arch.PermissionMode != "delegate" {
		t.Fatalf("arch.PermissionMode = %q, want delegate", arch.PermissionMode)
	}
	if arch.MaxTurns != 200 {
		t.Fatalf("arch.MaxTurns = %d, want 200", arch.MaxTurns)
	}
	if arch.Host != "local" {
		t.Fatalf("arch.Host = %q, want local", arch.Host)
	}
}

func TestLoadRejectsInvalidReferencesAndModes(t *testing.T) {
	cases := []struct {
		name string
		toml string
		want string
	}{
		{
			name: "missing initial_master agent",
			toml: `
[instance]
name = "bad"
initial_master = "ghost"
[presets.p]
command = "echo"
[agents.a]
preset = "p"
`,
			want: "initial_master",
		},
		{
			name: "unknown preset",
			toml: `
[instance]
name = "bad"
initial_master = "a"
[agents.a]
preset = "missing"
`,
			want: "preset",
		},
		{
			name: "invalid worktree mode",
			toml: `
[instance]
name = "bad"
initial_master = "a"
[presets.p]
command = "echo"
[agents.a]
preset = "p"
worktree = "weird"
`,
			want: "worktree",
		},
		{
			name: "invalid permission mode",
			toml: `
[instance]
name = "bad"
initial_master = "a"
[presets.p]
command = "echo"
[agents.a]
preset = "p"
permission_mode = "yolo"
`,
			want: "permission_mode",
		},
		{
			name: "remote agent missing remote_workspace",
			toml: `
[instance]
name = "bad"
initial_master = "a"
[presets.p]
command = "echo"
[agents.a]
preset = "p"
host = "ssh://user@fpga"
`,
			want: "remote_workspace",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, "aed.toml")
			if err := os.WriteFile(p, []byte(tc.toml), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := config.Load(p)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestLoadInstanceTurnLimits(t *testing.T) {
	write := func(t *testing.T, limits string) (*config.Config, error) {
		t.Helper()
		p := filepath.Join(t.TempDir(), "aed.toml")
		body := `[instance]
initial_master = "a"
` + limits + `
[presets.p]
command = "dummy"
[agents.a]
preset = "p"
`
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return config.Load(p)
	}

	cfg, err := write(t, "")
	if err != nil {
		t.Fatalf("Load default limits: %v", err)
	}
	if cfg.Instance.MaxConcurrentTurns != 0 || cfg.Instance.MaxTotalTurns != 0 {
		t.Fatalf("unset limits = (%d,%d), want (0,0) unlimited", cfg.Instance.MaxConcurrentTurns, cfg.Instance.MaxTotalTurns)
	}

	cfg, err = write(t, "max_concurrent_turns = 0\nmax_total_turns = 0\n")
	if err != nil {
		t.Fatalf("Load zero limits: %v", err)
	}
	if cfg.Instance.MaxConcurrentTurns != 0 || cfg.Instance.MaxTotalTurns != 0 {
		t.Fatalf("zero limits = (%d,%d), want (0,0) unlimited", cfg.Instance.MaxConcurrentTurns, cfg.Instance.MaxTotalTurns)
	}

	cfg, err = write(t, "max_concurrent_turns = 2\nmax_total_turns = 7\n")
	if err != nil {
		t.Fatalf("Load positive limits: %v", err)
	}
	if cfg.Instance.MaxConcurrentTurns != 2 || cfg.Instance.MaxTotalTurns != 7 {
		t.Fatalf("positive limits = (%d,%d), want (2,7)", cfg.Instance.MaxConcurrentTurns, cfg.Instance.MaxTotalTurns)
	}

	for _, tc := range []struct {
		name, limits, want string
	}{
		{"negative concurrent", "max_concurrent_turns = -1\n", "max_concurrent_turns"},
		{"negative total", "max_total_turns = -2\n", "max_total_turns"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := write(t, tc.limits)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestResolvePathsShortSocketUnderSunPathLimit(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "/tmp/aed-rt-test")
	deepWorkspace := filepath.Join("/tmp", strings.Repeat("verylongdir/", 12), "project")

	paths, err := config.ResolvePaths(deepWorkspace)
	if err != nil {
		t.Fatalf("ResolvePaths failed: %v", err)
	}
	if len(paths.RunSock) >= 104 || len(paths.MQTTSock) >= 104 {
		t.Fatalf("socket paths exceed sun_path safety margin: run=%q (%d), mqtt=%q (%d)",
			paths.RunSock, len(paths.RunSock), paths.MQTTSock, len(paths.MQTTSock))
	}
	if filepath.Base(paths.RunSock) != "run.sock" || filepath.Base(paths.MQTTSock) != "mqtt.sock" {
		t.Fatalf("unexpected socket basenames: %+v", paths)
	}
	if !strings.HasSuffix(paths.StateDB, filepath.Join(".aed", "state.db")) {
		t.Fatalf("StateDB = %q", paths.StateDB)
	}
	if !strings.HasSuffix(paths.RunLink, filepath.Join(".aed", "run")) {
		t.Fatalf("RunLink = %q", paths.RunLink)
	}
}

func TestRejectRedirectedStateDirectory(t *testing.T) {
	ws := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(ws, ".aed")); err != nil {
		t.Fatal(err)
	}
	if _, err := config.ResolvePaths(ws); err == nil {
		t.Fatal("accepted redirected state directory")
	}
}

func TestGroundingPrincipalsOmittedVsEmpty(t *testing.T) {
	for _, tc := range []struct{ setting, want string }{
		{"", "ext:*"}, {`grounding_principals=[]`, ""}, {`grounding_principals=["ext:ci"]`, "ext:ci"},
	} {
		p := filepath.Join(t.TempDir(), "aed.toml")
		if err := os.WriteFile(p, []byte(`[instance]
initial_master="a"
[presets.p]
command="dummy"
[agents.a]
preset="p"
[mqtt]
`+tc.setting), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(p)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(cfg.MQTT.GroundingPrincipals, ","); got != tc.want {
			t.Errorf("%q: got %q want %q", tc.setting, got, tc.want)
		}
	}
}
