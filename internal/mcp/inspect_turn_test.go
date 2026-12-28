package mcp_test

import (
	"fmt"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestInspectSearchRestrictsTurnBeforeLimit(t *testing.T) {
	ctx := t.Context()
	srv, st, _, _, _, _ := setupMCP(t)
	add := func() int64 {
		t.Helper()
		turn, err := st.StartTurn(ctx, "worker", nil, 8, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = st.AppendTranscript(ctx, store.TranscriptItem{AgentID: "worker", TurnID: turn.ID, Kind: "tool_result", ContentText: "needle"}); err != nil {
			t.Fatal(err)
		}
		return turn.ID
	}
	first, second := add(), add()
	for _, tc := range []struct {
		uri  string
		want int64
	}{
		{fmt.Sprintf("aed://transcript/worker/turn/%d", first), first},
		{"aed://transcript/worker", second},
	} {
		result, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": tc.uri, "query": "needle", "limit": 1})
		if err != nil {
			t.Fatal(err)
		}
		hits := result.(map[string]any)["matches"].([]store.TranscriptItem)
		if len(hits) != 1 || hits[0].TurnID != tc.want {
			t.Errorf("%s got %+v, want turn %d", tc.uri, hits, tc.want)
		}
	}
}
