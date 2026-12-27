package mcp_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// P0-1: Real @agentclientprotocol/claude-agent-acp@0.119.2 server/discover request + RFD carrier format.
func TestRealClaudeACPMCPServerDiscoverAndToolsCall(t *testing.T) {
	srv, _, _, _, _, _ := setupMCP(t)
	ctx := context.Background()

	// Exact params captured from @agentclientprotocol/claude-agent-acp@0.119.2
	discoverParams := json.RawMessage(`{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}`)
	carrier := srv.HandleACPMCPMethod(ctx, "arch", "server/discover", discoverParams)
	if carrier.Error != nil {
		t.Fatalf("server/discover returned error: %+v", carrier.Error)
	}
	b, _ := json.Marshal(carrier.Result)
	if !strings.Contains(string(b), "2026-07-28") || !strings.Contains(string(b), `"tools"`) {
		t.Fatalf("unexpected server/discover result: %s", string(b))
	}

	// tools/list via HandleACPMCPMethod
	listCarrier := srv.HandleACPMCPMethod(ctx, "worker", "tools/list", nil)
	if listCarrier.Error != nil {
		t.Fatalf("tools/list error: %+v", listCarrier.Error)
	}
	lb, _ := json.Marshal(listCarrier.Result)
	if strings.Contains(string(lb), "aed_spawn") || !strings.Contains(string(lb), "aed_emit") {
		t.Fatalf("unexpected tools/list carrier: %s", string(lb))
	}
}

// GPT §5.3: Default human-only Master Pivot rejects agent transfer unless allow_agent_master_transfer=true.
func TestMasterTransferBlockedByDefaultUnlessOptedIn(t *testing.T) {
	srv, _, _, _, _, _ := setupMCP(t)

	// Default config has AllowAgentMasterTransfer = false -> must return [EPERM]
	_, err := callJSON(t, srv, "arch", "aed_lease", map[string]any{
		"action":       "transfer",
		"resource":     "role/master",
		"target_agent": "worker",
	})
	if err == nil || !strings.Contains(err.Error(), "[EPERM]") {
		t.Fatalf("expected [EPERM] for agent role/master transfer by default, got %v", err)
	}
}
