package acpserver_test

import (
	"context"
	"testing"
)

func TestACPPromptRejectsUnsupportedAndEmptyBlocks(t *testing.T) {
	paths, ctl := startLiveDaemon(t, "echo", "auto_worktree")
	client, closeFrontend := startACPFrontend(t, paths.RunSock)
	defer closeFrontend()

	client.send(t, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	if resp, _ := client.readUntilID(t, 1); resp["error"] != nil {
		t.Fatalf("initialize error: %v", resp)
	}
	client.send(t, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "."}})
	resp, _ := client.readUntilID(t, 2)
	sessID := resp["result"].(map[string]any)["sessionId"].(string)

	cases := []struct {
		name   string
		prompt any
	}{
		{"empty array", []map[string]any{}},
		{"empty text", []map[string]any{{"type": "text", "text": ""}}},
		{"non-text block", []map[string]any{{"type": "image", "mimeType": "image/png", "data": "AAAA"}}},
		{"mixed text and unsupported", []map[string]any{
			{"type": "text", "text": "legitimate"},
			{"type": "resource", "resource": map[string]any{"uri": "file:///tmp/x"}},
		}},
	}

	id := 3
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client.send(t, map[string]any{
				"jsonrpc": "2.0", "id": id, "method": "session/prompt",
				"params": map[string]any{"sessionId": sessID, "prompt": tc.prompt},
			})
			resp, _ := client.readUntilID(t, id)
			id++
			errObj, ok := resp["error"].(map[string]any)
			if !ok {
				t.Fatalf("expected JSON-RPC error, got: %v", resp)
			}
			if code, _ := errObj["code"].(float64); int(code) != -32602 {
				t.Fatalf("error code = %v, want -32602", errObj["code"])
			}
		})
	}

	// No prompt from the invalid requests may have been dispatched.
	hist, err := ctl.ACPHistory(context.Background(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist) != 0 {
		t.Fatalf("invalid prompts were dispatched: got %d history entries", len(hist))
	}

	// Legitimate text prompt still works after rejected requests.
	client.send(t, map[string]any{
		"jsonrpc": "2.0", "id": id, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessID, "prompt": []map[string]any{{"type": "text", "text": "hello"}}},
	})
	resp, _ = client.readUntilID(t, id)
	if resp["error"] != nil {
		t.Fatalf("legitimate text prompt failed: %v", resp)
	}
}
