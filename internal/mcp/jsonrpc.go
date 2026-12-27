package mcp

import (
	"context"
	"encoding/json"
	"fmt"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// ACPMCPCarrier is the outer result payload returned for ACP mcp/message (MCP-over-ACP RFD).
type ACPMCPCarrier struct {
	Result any       `json:"result,omitempty"`
	Error  *RPCError `json:"error,omitempty"`
}

// HandleACPMCPMethod dispatches a stateless MCP method for ACP mcp/message (including server/discover).
func (s *Server) HandleACPMCPMethod(ctx context.Context, agentID, method string, params json.RawMessage) ACPMCPCarrier {
	res, rpcErr := s.dispatchMethod(ctx, agentID, method, params)
	if rpcErr != nil {
		return ACPMCPCarrier{Error: rpcErr}
	}
	return ACPMCPCarrier{Result: res}
}

func (s *Server) dispatchMethod(ctx context.Context, agentID, method string, params json.RawMessage) (any, *RPCError) {
	switch method {
	case "server/discover":
		// MCP 2026-07-28 stateless discovery used by MCP-over-ACP adapters (e.g. claude-agent-acp)
		return map[string]any{
			"supportedVersions": []string{"2026-07-28", "2024-11-05"},
			"capabilities": map[string]any{
				"tools": map[string]any{"listChanged": false},
			},
			"serverInfo": map[string]any{
				"name":    "aed",
				"version": "0.1.0",
			},
			"ttlMs":      0,
			"cacheScope": "private",
		}, nil

	case "initialize":
		protoVer := "2024-11-05"
		var initParams struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if len(params) > 0 && json.Unmarshal(params, &initParams) == nil && initParams.ProtocolVersion != "" {
			protoVer = initParams.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": protoVer,
			"capabilities": map[string]any{
				"tools": map[string]any{"listChanged": false},
			},
			"serverInfo": map[string]any{
				"name":    "aed",
				"version": "0.1.0",
			},
		}, nil

	case "ping":
		return map[string]any{}, nil

	case "tools/list":
		return map[string]any{
			"tools": s.ListTools(agentID),
		}, nil

	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, &RPCError{Code: -32602, Message: "invalid params: " + err.Error()}
		}
		res, err := s.CallTool(ctx, agentID, p.Name, p.Arguments)
		if err != nil {
			return map[string]any{
				"isError": true,
				"content": []map[string]any{
					{"type": "text", "text": err.Error()},
				},
			}, nil
		}
		textBytes, _ := json.Marshal(res)
		return map[string]any{
			"isError": false,
			"content": []map[string]any{
				{"type": "text", "text": string(textBytes)},
			},
		}, nil

	default:
		return nil, &RPCError{Code: -32601, Message: fmt.Sprintf("method %q not found", method)}
	}
}

// HandleJSONRPC processes a single MCP JSON-RPC 2.0 request for agentID (stdio transport).
// Returns nil, nil for notifications that require no response.
func (s *Server) HandleJSONRPC(ctx context.Context, agentID string, raw []byte) ([]byte, error) {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return marshalRPC(rpcResponse{
			JSONRPC: "2.0",
			Error:   &RPCError{Code: -32700, Message: "parse error: " + err.Error()},
		})
	}

	isNotification := len(req.ID) == 0 || string(req.ID) == "null"
	switch req.Method {
	case "notifications/initialized", "notifications/cancelled":
		return nil, nil
	}
	if isNotification && req.Method == "ping" {
		return nil, nil
	}

	res, rpcErr := s.dispatchMethod(ctx, agentID, req.Method, req.Params)
	if isNotification {
		return nil, nil
	}
	if rpcErr != nil {
		return marshalRPC(rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   rpcErr,
		})
	}
	return marshalRPC(rpcResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  res,
	})
}

func marshalRPC(r rpcResponse) ([]byte, error) {
	return json.Marshal(r)
}
