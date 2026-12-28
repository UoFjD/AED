package mcp_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/aed-runtime/aed/internal/store"
)

func TestInspectCompactTranscriptDefaultsAreBoundedAndPageable(t *testing.T) {
	ctx := t.Context()
	srv, st, _, _, _, _ := setupMCP(t)
	turn, err := st.StartTurn(ctx, "worker", nil, 8, nil)
	if err != nil {
		t.Fatal(err)
	}

	// A single item with multibyte text, a long tool name and a large raw_json.
	ec := 2
	bigContent := strings.Repeat("界", 400) + " needle " + strings.Repeat("z", 400)
	firstID, err := st.AppendTranscript(ctx, store.TranscriptItem{
		TurnID:      turn.ID,
		AgentID:     "worker",
		ItemSeq:     1,
		Kind:        "tool_result",
		ToolName:    "tool_" + strings.Repeat("é", 100),
		ExitCode:    &ec,
		ContentText: bigContent,
		RawJSON:     `{"raw":"` + strings.Repeat("R", 3000) + `"}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Enough records to overflow the whole-response 8 KiB budget.
	const extra = 30
	var maxID int64
	for i := 0; i < extra; i++ {
		id, err := st.AppendTranscript(ctx, store.TranscriptItem{
			TurnID:      turn.ID,
			AgentID:     "worker",
			ItemSeq:     i + 2,
			Kind:        "tool_result",
			ToolName:    "bash",
			ContentText: fmt.Sprintf("item-%02d ", i) + strings.Repeat("x", 900),
			RawJSON:     `{"raw":"` + strings.Repeat("J", 500) + `"}`,
		})
		if err != nil {
			t.Fatal(err)
		}
		maxID = id
	}

	uri := "aed://transcript/worker/turn/" + jsonNumber(turn.ID)
	result, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(result)
	if len(encoded) > 8192 {
		t.Fatalf("default transcript response = %d bytes, want <= 8192", len(encoded))
	}
	if strings.Contains(string(encoded), "raw_json") || strings.Contains(string(encoded), "JJJJJJJJ") {
		t.Fatalf("default transcript response leaked raw_json: %.200s", encoded)
	}
	if !strings.Contains(string(encoded), "truncated") {
		t.Fatalf("default transcript response lacks truncation marker")
	}

	page := result.(map[string]any)
	items := page["items"].([]store.TranscriptItem)
	if len(items) == 0 {
		t.Fatal("default transcript page returned no items")
	}
	if items[len(items)-1].ID != maxID {
		t.Fatalf("default page should end with newest item %d, got items %+v", maxID, items)
	}
	for _, it := range items {
		if !utf8.ValidString(it.ContentText) || !utf8.ValidString(it.ToolName) {
			t.Fatalf("preview is not valid UTF-8: %+v", it)
		}
		if len(it.ContentText) > 600 || len(it.ToolName) > 120 {
			t.Fatalf("preview is not short: content=%d tool=%d", len(it.ContentText), len(it.ToolName))
		}
		if it.RawJSON != "" {
			t.Fatalf("item %d kept raw_json", it.ID)
		}
	}
	if page["has_more"] != true {
		t.Fatalf("expected has_more=true, got %#v", page["has_more"])
	}

	// Paging with before_id returns only older items and preserves the first item's metadata.
	nextBefore, ok := page["next_before_id"].(int64)
	if !ok || nextBefore <= 0 {
		t.Fatalf("expected numeric next_before_id, got %#v", page["next_before_id"])
	}
	foundFirst := false
	for pageIdx := 0; pageIdx < 10 && !foundFirst; pageIdx++ {
		olderResult, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
			"uri": uri + "?before_id=" + jsonNumber(nextBefore),
		})
		if err != nil {
			t.Fatal(err)
		}
		olderEncoded, _ := json.Marshal(olderResult)
		if len(olderEncoded) > 8192 {
			t.Fatalf("before_id page = %d bytes, want <= 8192", len(olderEncoded))
		}
		olderPage := olderResult.(map[string]any)
		olderItems := olderPage["items"].([]store.TranscriptItem)
		if len(olderItems) == 0 {
			t.Fatal("before_id page returned no items")
		}
		for _, it := range olderItems {
			if it.ID >= nextBefore {
				t.Fatalf("before_id page returned id %d >= %d", it.ID, nextBefore)
			}
			if it.ID == firstID {
				foundFirst = true
				if it.ExitCode == nil || *it.ExitCode != ec {
					t.Fatalf("first item exit_code = %v, want %d", it.ExitCode, ec)
				}
			}
		}
		nextBefore = olderItems[0].ID
		if olderPage["has_more"] != true {
			break
		}
	}
	if !foundFirst {
		t.Fatalf("older pages did not reach first item %d", firstID)
	}

	// Explicit full item expansion remains lossless.
	full, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri": uri + "?item_id=" + jsonNumber(firstID) + "&full=true",
	})
	if err != nil {
		t.Fatal(err)
	}
	fullItem := full.(*store.TranscriptItem)
	if fullItem.ContentText != bigContent || !strings.Contains(fullItem.RawJSON, "RRRR") || fullItem.ToolName != "tool_"+strings.Repeat("é", 100) {
		t.Fatalf("full item expansion lost data: %+v", fullItem)
	}

	// Full turn listing stays compatible for unfiltered explicit full=true.
	fullTurn, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri + "?full=true"})
	if err != nil {
		t.Fatal(err)
	}
	fullItems := fullTurn.(map[string]any)["items"].([]store.TranscriptItem)
	if len(fullItems) != extra+1 || fullItems[0].RawJSON == "" {
		t.Fatalf("full tree has %d items; expected lossless raw_json", len(fullItems))
	}
}

func TestInspectTranscriptSearchUsesBoundedSnippets(t *testing.T) {
	ctx := t.Context()
	srv, st, _, _, _, _ := setupMCP(t)
	turn, err := st.StartTurn(ctx, "worker", nil, 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	ec := 1
	const hits = 40
	var firstID int64
	for i := 0; i < hits; i++ {
		id, err := st.AppendTranscript(ctx, store.TranscriptItem{
			TurnID:      turn.ID,
			AgentID:     "worker",
			ItemSeq:     i + 1,
			Kind:        "tool_result",
			ToolName:    "bash",
			ExitCode:    &ec,
			ContentText: strings.Repeat("prefix ", 40) + "needle" + strings.Repeat(" suffix", 40),
			RawJSON:     `{"raw":"` + strings.Repeat("Q", 1000) + `"}`,
		})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			firstID = id
		}
	}

	result, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri":   "aed://transcript/worker/turn/" + jsonNumber(turn.ID),
		"query": "needle",
		"limit": 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(result)
	if len(encoded) > 8192 {
		t.Fatalf("search response = %d bytes, want <= 8192", len(encoded))
	}
	if strings.Contains(string(encoded), "raw_json") || strings.Contains(string(encoded), "QQQQQQQQ") {
		t.Fatalf("search response leaked raw_json")
	}
	matches := result.(map[string]any)["matches"].([]store.TranscriptItem)
	if len(matches) == 0 || len(matches) >= hits {
		t.Fatalf("expected bounded partial matches, got %d of %d", len(matches), hits)
	}
	if !strings.Contains(string(encoded), "truncated") {
		t.Fatalf("search response lacks truncation marker")
	}
	for _, hit := range matches {
		if !strings.Contains(hit.ContentText, "needle") {
			t.Fatalf("match %d missing snippet keyword: %q", hit.ID, hit.ContentText)
		}
		if len(hit.ContentText) > 500 {
			t.Fatalf("match %d snippet too long: %d", hit.ID, len(hit.ContentText))
		}
		if hit.ExitCode == nil || *hit.ExitCode != ec {
			t.Fatalf("match %d exit_code = %v, want %d", hit.ID, hit.ExitCode, ec)
		}
	}

	// Paging reaches the oldest match.
	nextBefore, ok := result.(map[string]any)["next_before_id"].(int64)
	if !ok || nextBefore <= 0 {
		t.Fatalf("expected next_before_id, got %#v", result.(map[string]any)["next_before_id"])
	}
	older, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri":   "aed://transcript/worker/turn/" + jsonNumber(turn.ID) + "?before_id=" + jsonNumber(nextBefore),
		"query": "needle",
		"limit": 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	olderMatches := older.(map[string]any)["matches"].([]store.TranscriptItem)
	foundFirst := false
	for _, hit := range olderMatches {
		if hit.ID >= nextBefore {
			t.Fatalf("before_id search returned id %d >= %d", hit.ID, nextBefore)
		}
		if hit.ID == firstID {
			foundFirst = true
		}
	}
	if !foundFirst {
		t.Fatalf("older search page did not reach first match %d", firstID)
	}
}
