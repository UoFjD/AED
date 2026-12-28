package harness_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/harness"
	"github.com/aed-runtime/aed/internal/hub"
	"github.com/aed-runtime/aed/internal/store"
)

// Finding #4 (Important): Dangling symlink pointing outside worktree must be DENIED by auto_worktree.
func TestAutoWorktreeBlocksDanglingSymlinkEscape(t *testing.T) {
	outside := t.TempDir()
	wt := t.TempDir()

	// Create dangling symlink inside worktree pointing to a non-existent path outside worktree
	link := filepath.Join(wt, "escape_link")
	if err := os.Symlink(filepath.Join(outside, "nonexistent_dir", "pwn.txt"), link); err != nil {
		t.Fatal(err)
	}

	allowed := harness.EvaluateAutoWorktree(wt, harness.PermissionParams{
		ToolCall: harness.ToolCallInfo{
			Kind:      "edit",
			Locations: []harness.ToolCallLocation{{Path: link}},
		},
	})
	if allowed {
		t.Fatalf("auto_worktree allowed dangling symlink escaping worktree!")
	}
}

// Finding #5 (Important): human/reply missing "allow" must not deny, and agent:* sender cannot approve delegate perms.
func TestPermissionBrokerIgnoresMissingAllowAndBlocksAgentSender(t *testing.T) {
	ws := t.TempDir()
	rtDir, _ := os.MkdirTemp("/tmp", "aed-pb-")
	defer os.RemoveAll(rtDir)
	t.Setenv("XDG_RUNTIME_DIR", rtDir)
	paths, _ := config.ResolvePaths(ws)
	st, _ := store.Open(paths.StateDB)
	defer st.Close()
	cfg := &config.Config{
		Instance: config.InstanceConfig{Name: "pb", WorkspaceAbs: ws, InitialMaster: "a", MaxGroundingTTL: 8},
		MQTT:     config.MQTTConfig{UnixSocket: true, GroundingPrincipals: []string{"ext:*"}},
	}
	ctx := context.Background()
	hb, _ := hub.New(cfg, st, paths)
	_ = hb.Start(ctx)
	defer hb.Close()

	pb := harness.NewPermissionBroker(hb)
	permSub, cancelSub := hb.SubscribeEvents("human/permission/#")
	defer cancelSub()

	done := make(chan harness.PermissionDecision, 1)
	go func() {
		dec, _ := pb.Request(ctx, "worker", harness.PermissionParams{
			ToolCall: harness.ToolCallInfo{Title: "rm"},
		})
		done <- dec
	}()

	ev := <-permSub
	reqID := strings.TrimPrefix(ev.Topic, "human/permission/")

	// 1. Agent trying to forge approval on human/reply/<reqID> must be IGNORED
	_, _ = hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "human/reply/" + reqID,
		Sender:      "agent:arch",
		PayloadJSON: `{"allow":true}`,
	})
	_, _ = hb.Ingress(ctx, hub.IngressRequest{Topic: "human/reply/" + reqID, Sender: "ext:script", PayloadJSON: `{"allow":true}`})
	// 2. Human reply lacking explicit "allow" boolean must be IGNORED (not auto-denied!)
	_, _ = hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "human/reply/" + reqID,
		Sender:      "human:chat",
		PayloadJSON: `{"note":"thinking about it"}`,
	})
	select {
	case dec := <-done:
		t.Fatalf("permission resolved prematurely by invalid/agent reply: %+v", dec)
	case <-time.After(150 * time.Millisecond):
	}

	// 3. Real human approval succeeds!
	_, _ = hb.Ingress(ctx, hub.IngressRequest{
		Topic:       "human/reply/" + reqID,
		Sender:      "human:cli",
		PayloadJSON: `{"allow":true}`,
	})
	select {
	case dec := <-done:
		if !dec.Allow {
			t.Fatalf("expected allow=true, got %+v", dec)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for valid human approval")
	}
}

// Finding #12 (Important): SSH command cleans up remote socket via trap on exit instead of leaking in /tmp.
func TestBuildSSHCommandCleansUpRemoteSocketOnExit(t *testing.T) {
	ac := config.AgentConfig{ID: "fpga", Host: "ssh://u@h", RemoteWorkspace: "/work"}
	preset := config.PresetConfig{Command: "opencode", Args: []string{"acp"}}
	_, args, remoteSock := harness.BuildSSHCommand(ac, "/tmp/run.sock", preset)
	remoteCmd := args[len(args)-1]
	if !strings.Contains(remoteCmd, "trap") || !strings.Contains(remoteCmd, "rm -f") || !strings.Contains(remoteCmd, remoteSock) {
		t.Fatalf("expected remote command to trap and rm -f remoteSock, got: %s", remoteCmd)
	}
}

func TestExecuteNeedsWorkingDirectory(t *testing.T) {
	if harness.EvaluateAutoWorktree(t.TempDir(), harness.PermissionParams{ToolCall: harness.ToolCallInfo{Kind: "execute"}}) {
		t.Fatal("missing cwd approved")
	}
}

func TestPermissionSelectionIsOneShot(t *testing.T) {
	opts := []harness.PermissionOption{
		{OptionID: "persist", Kind: "allow_always"}, {OptionID: "never", Kind: "reject_always"},
		{OptionID: "yes", Kind: "allow_once"}, {OptionID: "no", Kind: "reject_once"},
	}
	for _, tc := range []struct {
		options []harness.PermissionOption
		allow   bool
		want    string
	}{
		{opts, true, "yes"}, {opts, false, "no"}, {opts[:2], true, ""}, {opts[:2], false, ""}, {nil, true, ""},
	} {
		if got := harness.PickOptionID(tc.options, tc.allow); got != tc.want {
			t.Errorf("allow=%v got %q want %q", tc.allow, got, tc.want)
		}
	}
}

func TestMCPArgumentsDoNotEstablishExecutionDirectory(t *testing.T) {
	wt := t.TempDir()
	// An MCP tool's own arguments describe its input, not the adapter's cwd.
	input := map[string]any{
		"ServerName": "aed",
		"ToolName":   "aed_inspect",
		"Arguments":  map[string]any{"uri": "aed://proc", "cwd": wt},
	}
	req := harness.PermissionParams{ToolCall: harness.ToolCallInfo{Kind: "execute", RawInput: input}}
	if harness.EvaluateAutoWorktree(wt, req) {
		t.Fatal("nested tool arguments authorized execution")
	}
	input["cwd"] = wt
	if !harness.EvaluateAutoWorktree(wt, req) {
		t.Fatal("adapter-supplied worktree directory not recognized")
	}
}
