package mcp_test

import (
	"encoding/json"
	"testing"
)

func TestInitializeProtocolVersionSelection(t *testing.T) {
	srv, _, _, _, _, _ := setupMCP(t)

	discover := srv.HandleACPMCPMethod(
		t.Context(),
		"arch",
		"server/discover",
		json.RawMessage(`{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}`),
	)
	if discover.Error != nil {
		t.Fatalf("server/discover returned error: %+v", discover.Error)
	}
	discoverResult := discover.Result.(map[string]any)
	supported, ok := discoverResult["supportedVersions"].([]string)
	if !ok || len(supported) == 0 {
		t.Fatalf("server/discover missing supportedVersions: %+v", discoverResult)
	}
	preferred := supported[0]

	cases := []struct {
		name   string
		params string
		want   string
	}{
		{"current", `{"protocolVersion":"2026-07-28"}`, "2026-07-28"},
		{"older supported", `{"protocolVersion":"2024-11-05"}`, "2024-11-05"},
		{"unknown", `{"protocolVersion":"2099-01-01"}`, preferred},
		{"empty string", `{"protocolVersion":""}`, preferred},
		{"missing", `{}`, preferred},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := srv.HandleJSONRPC(t.Context(), "arch", []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":`+tc.params+`}`))
			if err != nil {
				t.Fatalf("HandleJSONRPC failed: %v", err)
			}
			var resp struct {
				Result struct {
					ProtocolVersion string `json:"protocolVersion"`
				} `json:"result"`
				Error *struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(raw, &resp); err != nil {
				t.Fatalf("unmarshal response: %v (%s)", err, string(raw))
			}
			if resp.Error != nil {
				t.Fatalf("initialize error: %+v", resp.Error)
			}
			if resp.Result.ProtocolVersion != tc.want {
				t.Fatalf("protocolVersion = %q, want %q", resp.Result.ProtocolVersion, tc.want)
			}
		})
	}
}
