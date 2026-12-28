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

func TestInspectTranscriptPagingRecoversAllWithLimitLookahead(t *testing.T) {
	ctx := t.Context()
	srv, st, _, _, _, _ := setupMCP(t)
	const total = 41
	var turnIDs []int64
	for i := 0; i < total; i++ {
		turn, err := st.StartTurn(ctx, "worker", nil, 8, nil)
		if err != nil {
			t.Fatal(err)
		}
		turnIDs = append(turnIDs, turn.ID)
	}
	targetTurn := turnIDs[len(turnIDs)-1]
	var itemIDs []int64
	for i := 0; i < total; i++ {
		id, err := st.AppendTranscript(ctx, store.TranscriptItem{
			TurnID: targetTurn, AgentID: "worker", ItemSeq: i + 1, Kind: "tool_result",
			ToolName: "bash", ContentText: fmt.Sprintf("needle item %d", i),
		})
		if err != nil {
			t.Fatal(err)
		}
		itemIDs = append(itemIDs, id)
	}

	walk := func(base map[string]any, key string) map[int64]int {
		t.Helper()
		const limit = 5
		counts := map[int64]int{}
		before := int64(0)
		for pageNum := 0; pageNum < 20; pageNum++ {
			args := map[string]any{"limit": limit}
			for k, v := range base {
				args[k] = v
			}
			uri := base["uri"].(string)
			if before > 0 {
				uri += "?before_id=" + jsonNumber(before)
			}
			args["uri"] = uri
			res, err := callJSON(t, srv, "arch", "aed_inspect", args)
			if err != nil {
				t.Fatal(err)
			}
			encoded, _ := json.Marshal(res)
			if len(encoded) > 8192 {
				t.Fatalf("%s page exceeded budget: %d", key, len(encoded))
			}
			page := res.(map[string]any)
			var pageIDs []int64
			switch key {
			case "items":
				for _, it := range page[key].([]store.TranscriptItem) {
					pageIDs = append(pageIDs, it.ID)
				}
			case "matches":
				for _, it := range page[key].([]store.TranscriptItem) {
					pageIDs = append(pageIDs, it.ID)
				}
			case "turns":
				for _, tu := range page[key].([]store.Turn) {
					pageIDs = append(pageIDs, tu.ID)
				}
			}
			if len(pageIDs) == 0 || len(pageIDs) > limit {
				t.Fatalf("%s page returned %d ids, limit %d", key, len(pageIDs), limit)
			}
			for _, id := range pageIDs {
				counts[id]++
			}
			if page["has_more"] != true {
				return counts
			}
			next, ok := page["next_before_id"].(int64)
			if !ok || next <= 0 {
				t.Fatalf("%s page missing next_before_id: %#v", key, page["next_before_id"])
			}
			before = next
		}
		t.Fatalf("%s paging did not terminate", key)
		return counts
	}

	checkAll := func(name string, counts map[int64]int, want []int64) {
		t.Helper()
		if len(counts) != len(want) {
			t.Fatalf("%s recovered %d ids, want %d", name, len(counts), len(want))
		}
		for _, id := range want {
			if counts[id] != 1 {
				t.Fatalf("%s id %d seen %d times", name, id, counts[id])
			}
		}
	}
	turnURI := "aed://transcript/worker/turn/" + jsonNumber(targetTurn)
	checkAll("items", walk(map[string]any{"uri": turnURI}, "items"), itemIDs)
	checkAll("matches", walk(map[string]any{"uri": turnURI, "query": "needle"}, "matches"), itemIDs)
	checkAll("turns", walk(map[string]any{"uri": "aed://transcript/worker"}, "turns"), turnIDs)
}

func TestInspectTranscriptBoundsLargeTurnMetadata(t *testing.T) {
	ctx := t.Context()
	srv, st, _, _, _, _ := setupMCP(t)
	triggers := make([]int64, 3500)
	for i := range triggers {
		triggers[i] = int64(i + 1)
	}
	longCwd := "/tmp/" + strings.Repeat("a", 1000)
	turn, err := st.StartTurn(ctx, "worker", triggers, 8, &store.GitAnchor{
		Host: "local", Cwd: longCwd, Branch: "aed/worker", HeadSHA: "abc123",
	})
	if err != nil {
		t.Fatal(err)
	}
	var itemIDs []int64
	for i := 0; i < 2; i++ {
		id, err := st.AppendTranscript(ctx, store.TranscriptItem{
			TurnID: turn.ID, AgentID: "worker", ItemSeq: i + 1, Kind: "tool_result",
			ContentText: fmt.Sprintf("evidence-%d %s", i, strings.Repeat("z", 1000)),
			RawJSON:     `{"raw":"full"}`,
		})
		if err != nil {
			t.Fatal(err)
		}
		itemIDs = append(itemIDs, id)
	}
	uri := "aed://transcript/worker/turn/" + jsonNumber(turn.ID)

	detail, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(detail)
	if len(encoded) > 8192 {
		t.Fatalf("turn detail with large metadata = %d bytes", len(encoded))
	}
	detailMap := detail.(map[string]any)
	previewTurn := detailMap["turn"].(*store.Turn)
	if previewTurn.ID != turn.ID || len(previewTurn.TriggerSeqs) > 32 {
		t.Fatalf("unexpected turn preview: id=%d triggers=%d", previewTurn.ID, len(previewTurn.TriggerSeqs))
	}
	if previewTurn.GitStart == nil || len(previewTurn.GitStart.Cwd) > 300 {
		t.Fatalf("anchor was not bounded: %+v", previewTurn.GitStart)
	}
	items := detailMap["items"].([]store.TranscriptItem)
	if len(items) != len(itemIDs) || items[0].ID != itemIDs[0] || items[1].ID != itemIDs[1] {
		t.Fatalf("turn detail lost item ids: %+v", items)
	}

	overview, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": "aed://transcript/worker"})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ = json.Marshal(overview)
	if len(encoded) > 8192 {
		t.Fatalf("turn overview with large metadata = %d bytes", len(encoded))
	}
	turns := overview.(map[string]any)["turns"].([]store.Turn)
	if len(turns) != 1 || turns[0].ID != turn.ID {
		t.Fatalf("overview lost turn id: %+v", turns)
	}

	full, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri + "?full=true"})
	if err != nil {
		t.Fatal(err)
	}
	fullMap := full.(map[string]any)
	fullTurn := fullMap["turn"].(*store.Turn)
	if len(fullTurn.TriggerSeqs) != len(triggers) || fullTurn.GitStart == nil || fullTurn.GitStart.Cwd != longCwd {
		t.Fatalf("full=true lost turn metadata: triggers=%d", len(fullTurn.TriggerSeqs))
	}
	fullItems := fullMap["items"].([]store.TranscriptItem)
	if len(fullItems) != 2 || fullItems[0].RawJSON == "" || len(fullItems[0].ContentText) < 1000 {
		t.Fatalf("full=true lost transcript items: %+v", fullItems)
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
