package daemon_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
)

// P0-4: Worker-only mcp.sock MUST reject control-plane RPCs (status, down, master.set, approve, flatline).
func TestP04MCPSockRejectsControlPlaneRPCs(t *testing.T) {
	mockBin := buildMockACP(t)
	ws, cfgPath := writeTestWorkspace(t, mockBin)
	rtDir, err := os.MkdirTemp("/tmp", "aed-p04-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(rtDir)
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	d, err := daemon.New(cfgPath, "aed")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = d.Run(ctx) }()

	paths, _ := config.ResolvePaths(ws)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	defer func() {
		if ctl, err := daemon.Dial(paths.RunSock); err == nil {
			_ = ctl.Down(context.Background())
			_ = ctl.Close()
		}
	}()

	// Dial worker-only mcp.sock and attempt privileged control-plane operations
	mcpCl, err := daemon.Dial(paths.MCPSock)
	if err != nil {
		t.Fatalf("Dial mcp.sock: %v", err)
	}
	defer mcpCl.Close()

	if _, err := mcpCl.Status(ctx); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("expected status rejected on mcp.sock, got %v", err)
	}
	if _, err := mcpCl.MasterSet(ctx, "lsu"); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("expected master.set rejected on mcp.sock, got %v", err)
	}
	if err := mcpCl.Approve(ctx, "perm_1", true, "hijack"); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("expected approve rejected on mcp.sock, got %v", err)
	}
	if err := mcpCl.Down(ctx); err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("expected down rejected on mcp.sock, got %v", err)
	}
}
