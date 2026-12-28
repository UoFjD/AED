package harness_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/reconcile"
	"github.com/aed-runtime/aed/internal/store"
)

func sshOptionValues(args []string) map[string][]string {
	values := make(map[string][]string)
	for i := 0; i < len(args); i++ {
		var opt string
		if args[i] == "-o" && i+1 < len(args) {
			i++
			opt = args[i]
		} else if strings.HasPrefix(args[i], "-o") && len(args[i]) > 2 {
			opt = args[i][2:]
		} else {
			continue
		}
		key, val, _ := strings.Cut(opt, "=")
		key = strings.ToLower(strings.TrimSpace(key))
		values[key] = append(values[key], val)
	}
	return values
}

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

func TestBuildSSHCommandNonInteractiveBoundedOptions(t *testing.T) {
	ac := config.AgentConfig{
		ID:              "fpga",
		Host:            "ssh://dev@fpga-vm",
		RemoteWorkspace: "/work/ffff cpu",
		SSHArgs:         []string{"-p", "2222"},
	}
	preset := config.PresetConfig{Command: "opencode", Args: []string{"acp"}}

	_, args, _ := harness.BuildSSHCommand(ac, "/tmp/mcp.sock", preset)
	opts := sshOptionValues(args)
	if got := opts["batchmode"]; len(got) != 1 || got[0] != "yes" {
		t.Fatalf("BatchMode options = %v, want [yes]; args=%v", got, args)
	}
	if got := opts["connecttimeout"]; len(got) != 1 {
		t.Fatalf("ConnectTimeout options = %v, want exactly one; args=%v", got, args)
	} else if secs, err := strconv.Atoi(got[0]); err != nil || secs <= 0 {
		t.Fatalf("ConnectTimeout = %q, want positive seconds", got[0])
	}
	if got := opts["exitonforwardfailure"]; len(got) != 1 || got[0] != "yes" {
		t.Fatalf("ExitOnForwardFailure options = %v, want [yes]; args=%v", got, args)
	}
	for _, arg := range args {
		lower := strings.ToLower(arg)
		if strings.Contains(lower, "stricthostkeychecking") || strings.Contains(lower, "userknownhostsfile") {
			t.Fatalf("SSH command disables host key verification: %v", args)
		}
	}
}

func TestBuildSSHCommandSkipsDuplicateCallerOptions(t *testing.T) {
	ac := config.AgentConfig{
		ID:              "fpga",
		Host:            "ssh://dev@fpga-vm",
		RemoteWorkspace: "/work",
		SSHArgs: []string{
			"-o", "BatchMode=yes",
			"-oConnectTimeout=7",
			"-o", "ExitOnForwardFailure=yes",
			"-p", "2222",
		},
	}
	preset := config.PresetConfig{Command: "opencode"}

	_, args, _ := harness.BuildSSHCommand(ac, "/tmp/mcp.sock", preset)
	opts := sshOptionValues(args)
	if got := opts["batchmode"]; len(got) != 1 || got[0] != "yes" {
		t.Fatalf("BatchMode options = %v, want single [yes]; args=%v", got, args)
	}
	if got := opts["connecttimeout"]; len(got) != 1 || got[0] != "7" {
		t.Fatalf("ConnectTimeout options = %v, want single caller value [7]; args=%v", got, args)
	}
	if got := opts["exitonforwardfailure"]; len(got) != 1 || got[0] != "yes" {
		t.Fatalf("ExitOnForwardFailure options = %v, want single [yes]; args=%v", got, args)
	}
}

func TestRemoteSSHBootDeadlineKillsStalledAdapterAndRecordsStage(t *testing.T) {
	ws := initGitWorkspace(t)
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())

	fakeDir := t.TempDir()
	argLog := filepath.Join(fakeDir, "ssh.args")
	pidLog := filepath.Join(fakeDir, "ssh.pid")
	t.Setenv("AED_FAKE_SSH_ARGS", argLog)
	t.Setenv("AED_FAKE_SSH_PID", pidLog)
	script := "#!/bin/sh\n" +
		"for a in \"$@\"; do printf '%s\\n' \"$a\"; done > \"$AED_FAKE_SSH_ARGS\"\n" +
		"echo $$ > \"$AED_FAKE_SSH_PID\"\n" +
		"exec sleep 60\n"
	if err := os.WriteFile(filepath.Join(fakeDir, "ssh"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(paths.StateDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "ssh-deadline-test", WorkspaceAbs: ws, InitialMaster: "remote_ag", MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
		Presets: map[string]config.PresetConfig{
			"helper": {Command: "opencode", Args: []string{"acp"}},
		},
		Agents: map[string]config.AgentConfig{
			"remote_ag": {
				ID: "remote_ag", Preset: "helper", Host: "ssh://user@fpga-vm",
				RemoteWorkspace: ws, Worktree: "shared", PermissionMode: "deny", MaxTurns: 20,
			},
		},
	}
	bg := context.Background()
	hb, err := hub.New(cfg, st, paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := hb.Start(bg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hb.Close() })
	pool := harness.NewPool(cfg, st, hb, paths, mcp.New(cfg, st, hb, nil, nil), "aed")
	t.Cleanup(func() { _ = pool.StopAll(bg) })

	ctx, cancel := context.WithTimeout(bg, 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = pool.StartAgent(ctx, "remote_ag")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected StartAgent to fail on short caller deadline")
	}
	if !errors.Is(err, context.DeadlineExceeded) && !strings.Contains(err.Error(), "context deadline exceeded") {
		t.Fatalf("StartAgent error = %v, want deadline exceeded", err)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("StartAgent took %v, want bounded by short caller deadline", elapsed)
	}
	if got := pool.AdapterStatuses()["remote_ag"].FailureStage; got != "initialize" {
		t.Fatalf("diagnostic failure stage = %q, want initialize", got)
	}

	rawArgs, err := os.ReadFile(argLog)
	if err != nil {
		t.Fatalf("read fake ssh args: %v", err)
	}
	args := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	opts := sshOptionValues(args)
	if got := opts["batchmode"]; len(got) != 1 || got[0] != "yes" {
		t.Fatalf("fake ssh BatchMode = %v, want [yes]; args=%v", got, args)
	}
	if got := opts["connecttimeout"]; len(got) != 1 {
		t.Fatalf("fake ssh ConnectTimeout = %v, want one; args=%v", got, args)
	}
	if got := opts["exitonforwardfailure"]; len(got) != 1 || got[0] != "yes" {
		t.Fatalf("fake ssh ExitOnForwardFailure = %v, want [yes]; args=%v", got, args)
	}
	for _, arg := range args {
		lower := strings.ToLower(arg)
		if strings.Contains(lower, "stricthostkeychecking") || strings.Contains(lower, "userknownhostsfile") {
			t.Fatalf("fake ssh saw host key verification disabled: %v", args)
		}
	}

	rawPID, err := os.ReadFile(pidLog)
	if err != nil {
		t.Fatalf("read fake ssh pid: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid fake ssh pid %q: %v", rawPID, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := syscall.Kill(pid, 0); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stalled fake ssh pid %d still alive after StartAgent returned", pid)
		}
		time.Sleep(10 * time.Millisecond)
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
