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
	if !strings.Contains(string(b), `"resultType":"complete"`) || !strings.Contains(string(b), "2026-07-28") || !strings.Contains(string(b), `"tools"`) {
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

	// MCP 2026-07-28 strict mode: tools/list and tools/call MUST include resultType="complete"
	// (and tools/list MUST include ttlMs + cacheScope) when _meta protocolVersion is 2026-07-28.
	list2026Req := []byte(`{"jsonrpc":"2.0","id":10,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}`)
	list2026Resp, err := srv.HandleJSONRPC(ctx, "worker", list2026Req)
	if err != nil {
		t.Fatalf("HandleJSONRPC tools/list 2026: %v", err)
	}
	var list2026 struct {
		Result map[string]any `json:"result"`
	}
	if err := json.Unmarshal(list2026Resp, &list2026); err != nil {
		t.Fatal(err)
	}
	if list2026.Result["resultType"] != "complete" || list2026.Result["cacheScope"] != "private" {
		t.Fatalf("MCP 2026-07-28 tools/list missing required resultType/cacheScope: %s", string(list2026Resp))
	}
	if _, ok := list2026.Result["ttlMs"]; !ok {
		t.Fatalf("MCP 2026-07-28 tools/list missing ttlMs: %s", string(list2026Resp))
	}

	call2026Req := []byte(`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"},"name":"aed_inspect","arguments":{"uri":"aed://proc"}}}`)
	call2026Resp, err := srv.HandleJSONRPC(ctx, "worker", call2026Req)
	if err != nil {
		t.Fatalf("HandleJSONRPC tools/call 2026: %v", err)
	}
	var call2026 struct {
		Result map[string]any `json:"result"`
	}
	if err := json.Unmarshal(call2026Resp, &call2026); err != nil {
		t.Fatal(err)
	}
	if call2026.Result["resultType"] != "complete" {
		t.Fatalf("MCP 2026-07-28 tools/call missing resultType=complete: %s", string(call2026Resp))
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
