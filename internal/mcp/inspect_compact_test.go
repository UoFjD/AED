package mcp_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/aed-runtime/aed/internal/mcp"
	"github.com/aed-runtime/aed/internal/store"
)

func addTurn(t *testing.T, st *store.Store, triggers []int64, anchor *store.GitAnchor) int64 {
	t.Helper()
	turn, err := st.StartTurn(t.Context(), "worker", triggers, 8, anchor)
	if err != nil {
		t.Fatal(err)
	}
	return turn.ID
}

func addItem(t *testing.T, st *store.Store, turnID int64, seq int, it store.TranscriptItem) int64 {
	t.Helper()
	it.TurnID, it.AgentID, it.ItemSeq = turnID, "worker", seq
	if it.Kind == "" {
		it.Kind = "tool_result"
	}
	id, err := st.AppendTranscript(t.Context(), it)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func walkInspect(t *testing.T, srv *mcp.Server, base map[string]any, key string, limit int) map[int64]int {
	t.Helper()
	counts := map[int64]int{}
	before := int64(0)
	for pageNum := 0; pageNum < 50; pageNum++ {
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
			t.Fatalf("%s page exceeded 8192 bytes: %d", key, len(encoded))
		}
		if strings.Contains(string(encoded), "raw_json") {
			t.Fatalf("%s page leaked raw_json", key)
		}
		page := res.(map[string]any)
		var ids []int64
		if key == "turns" {
			for _, tu := range page[key].([]store.Turn) {
				ids = append(ids, tu.ID)
			}
		} else {
			for _, it := range page[key].([]store.TranscriptItem) {
				if it.RawJSON != "" {
					t.Fatalf("%s item %d kept raw_json", key, it.ID)
				}
				ids = append(ids, it.ID)
			}
		}
		if len(ids) == 0 || len(ids) > limit {
			t.Fatalf("%s page returned %d ids, limit %d", key, len(ids), limit)
		}
		for _, id := range ids {
			if before > 0 && id >= before {
				t.Fatalf("%s id %d is not before %d", key, id, before)
			}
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
	return nil
}

func checkExactIDs(t *testing.T, name string, counts map[int64]int, want []int64) {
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

func TestInspectCompactTranscriptDefaults(t *testing.T) {
	srv, st, _, _, _, _ := setupMCP(t)
	turnID := addTurn(t, st, nil, nil)
	ec := 2
	bigContent := strings.Repeat("界", 400) + " needle " + strings.Repeat("z", 400)
	bigTool := "tool_" + strings.Repeat("é", 100)
	firstID := addItem(t, st, turnID, 1, store.TranscriptItem{
		ToolName: bigTool, ExitCode: &ec, ContentText: bigContent,
		RawJSON: `{"raw":"` + strings.Repeat("R", 3000) + `"}`,
	})
	const extra = 30
	var maxID int64
	for i := 0; i < extra; i++ {
		maxID = addItem(t, st, turnID, i+2, store.TranscriptItem{
			ToolName: "bash", ContentText: fmt.Sprintf("item-%02d ", i) + strings.Repeat("x", 900),
			RawJSON: `{"raw":"` + strings.Repeat("J", 500) + `"}`,
		})
	}
	uri := "aed://transcript/worker/turn/" + jsonNumber(turnID)
	result, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(result)
	if len(encoded) > 8192 || strings.Contains(string(encoded), "raw_json") || strings.Contains(string(encoded), "JJJJJJJJ") {
		t.Fatalf("default transcript response not compact/bounded: len=%d", len(encoded))
	}
	if !strings.Contains(string(encoded), "truncated") {
		t.Fatal("default transcript response lacks truncation marker")
	}
	page := result.(map[string]any)
	items := page["items"].([]store.TranscriptItem)
	if len(items) == 0 || items[len(items)-1].ID != maxID || page["has_more"] != true {
		t.Fatalf("unexpected first page: items=%d has_more=%#v", len(items), page["has_more"])
	}
	for _, it := range items {
		if !utf8.ValidString(it.ContentText) || !utf8.ValidString(it.ToolName) || len(it.ContentText) > 600 || len(it.ToolName) > 120 || it.RawJSON != "" {
			t.Fatalf("invalid compact preview: %+v", it)
		}
	}

	full, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri": uri + "?item_id=" + jsonNumber(firstID) + "&full=true",
	})
	if err != nil {
		t.Fatal(err)
	}
	fullItem := full.(*store.TranscriptItem)
	if fullItem.ContentText != bigContent || fullItem.ToolName != bigTool || !strings.Contains(fullItem.RawJSON, "RRRR") || fullItem.ExitCode == nil || *fullItem.ExitCode != ec {
		t.Fatalf("full item expansion lost data: %+v", fullItem)
	}
	fullTurn, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri + "?full=true"})
	if err != nil {
		t.Fatal(err)
	}
	fullItems := fullTurn.(map[string]any)["items"].([]store.TranscriptItem)
	if len(fullItems) != extra+1 || fullItems[0].RawJSON == "" {
		t.Fatalf("full turn lost data: items=%d", len(fullItems))
	}
}

func TestInspectTranscriptPagingIsExact(t *testing.T) {
	srv, st, _, _, _, _ := setupMCP(t)
	const total = 41
	var turnIDs, itemIDs []int64
	for i := 0; i < total; i++ {
		turnIDs = append(turnIDs, addTurn(t, st, nil, nil))
	}
	target := turnIDs[len(turnIDs)-1]
	ec := 1
	for i := 0; i < total; i++ {
		itemIDs = append(itemIDs, addItem(t, st, target, i+1, store.TranscriptItem{
			ToolName: "bash", ExitCode: &ec, ContentText: fmt.Sprintf("needle item %d", i),
			RawJSON: `{"raw":"` + strings.Repeat("Q", 1000) + `"}`,
		}))
	}
	turnURI := "aed://transcript/worker/turn/" + jsonNumber(target)
	first, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri": turnURI, "query": "needle", "limit": 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(first)
	if len(encoded) > 8192 || strings.Contains(string(encoded), "raw_json") || !strings.Contains(string(encoded), "truncated") {
		t.Fatalf("search response not compact/bounded: len=%d", len(encoded))
	}
	matches := first.(map[string]any)["matches"].([]store.TranscriptItem)
	if len(matches) == 0 || len(matches) > 5 || first.(map[string]any)["has_more"] != true {
		t.Fatalf("unexpected search page: matches=%d has_more=%#v", len(matches), first.(map[string]any)["has_more"])
	}
	for _, hit := range matches {
		if !strings.Contains(hit.ContentText, "needle") || len(hit.ContentText) > 500 || hit.RawJSON != "" || hit.ExitCode == nil || *hit.ExitCode != ec {
			t.Fatalf("invalid search match: %+v", hit)
		}
	}
	checkExactIDs(t, "items", walkInspect(t, srv, map[string]any{"uri": turnURI}, "items", 5), itemIDs)
	checkExactIDs(t, "matches", walkInspect(t, srv, map[string]any{"uri": turnURI, "query": "needle"}, "matches", 5), itemIDs)
	checkExactIDs(t, "turns", walkInspect(t, srv, map[string]any{"uri": "aed://transcript/worker"}, "turns", 5), turnIDs)
}

func TestInspectTranscriptBoundsOversizedMetadata(t *testing.T) {
	srv, st, _, _, _, _ := setupMCP(t)
	triggers := make([]int64, 3500)
	for i := range triggers {
		triggers[i] = int64(i + 1)
	}
	longCwd := "/tmp/" + strings.Repeat("a", 1000)
	escapedBranch := strings.Repeat("\x01", 800)
	turnID := addTurn(t, st, triggers, &store.GitAnchor{
		Host: "local", Cwd: longCwd, Branch: escapedBranch, HeadSHA: "abc123",
	})
	var itemIDs []int64
	for i := 0; i < 2; i++ {
		itemIDs = append(itemIDs, addItem(t, st, turnID, i+1, store.TranscriptItem{
			ContentText: fmt.Sprintf("evidence-%d %s", i, strings.Repeat("z", 1000)),
			RawJSON:     `{"raw":"full"}`,
		}))
	}
	uri := "aed://transcript/worker/turn/" + jsonNumber(turnID)
	detail, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(detail)
	if len(encoded) > 8192 {
		t.Fatalf("turn detail with large metadata = %d bytes", len(encoded))
	}
	detailMap := detail.(map[string]any)
	preview := detailMap["turn"].(*store.Turn)
	if preview.ID != turnID || len(preview.TriggerSeqs) > 32 || preview.GitStart == nil || len(preview.GitStart.Cwd) > 300 || len(preview.GitStart.Branch) > 300 {
		t.Fatalf("oversized turn metadata not bounded: %+v", preview)
	}
	items := detailMap["items"].([]store.TranscriptItem)
	if len(items) != 2 || items[0].ID != itemIDs[0] || items[1].ID != itemIDs[1] {
		t.Fatalf("turn detail lost item ids: %+v", items)
	}

	// Extreme escaped metadata falls back to a minimal turn without an empty page.
	extremeID := addTurn(t, st, []int64{1, 2}, &store.GitAnchor{
		Host: strings.Repeat("\x01", 4000), Cwd: strings.Repeat("\x01", 4000),
		Branch: strings.Repeat("\x01", 4000), HeadSHA: strings.Repeat("\x01", 4000),
	})
	extremeItemID := addItem(t, st, extremeID, 1, store.TranscriptItem{ContentText: "extreme evidence"})
	extreme, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{
		"uri": "aed://transcript/worker/turn/" + jsonNumber(extremeID),
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ = json.Marshal(extreme)
	if len(encoded) > 8192 {
		t.Fatalf("extreme metadata turn detail = %d bytes", len(encoded))
	}
	extremeMap := extreme.(map[string]any)
	extremeTurn := extremeMap["turn"].(*store.Turn)
	if extremeTurn.ID != extremeID || !extremeTurn.Truncated || extremeTurn.GitStart != nil {
		t.Fatalf("expected minimal truncated turn, got %+v", extremeTurn)
	}
	extremeItems := extremeMap["items"].([]store.TranscriptItem)
	if len(extremeItems) != 1 || extremeItems[0].ID != extremeItemID {
		t.Fatalf("extreme metadata left empty page: %+v", extremeItems)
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
	if len(turns) != 2 || turns[0].ID != extremeID || turns[1].ID != turnID {
		t.Fatalf("overview lost turn ids: %+v", turns)
	}

	full, err := callJSON(t, srv, "arch", "aed_inspect", map[string]any{"uri": uri + "?full=true"})
	if err != nil {
		t.Fatal(err)
	}
	fullMap := full.(map[string]any)
	fullTurn := fullMap["turn"].(*store.Turn)
	if len(fullTurn.TriggerSeqs) != len(triggers) || fullTurn.GitStart == nil || fullTurn.GitStart.Cwd != longCwd || fullTurn.GitStart.Branch != escapedBranch {
		t.Fatalf("full=true lost turn metadata: triggers=%d", len(fullTurn.TriggerSeqs))
	}
	fullItems := fullMap["items"].([]store.TranscriptItem)
	if len(fullItems) != 2 || fullItems[0].RawJSON == "" || len(fullItems[0].ContentText) < 1000 {
		t.Fatalf("full=true lost transcript items: %+v", fullItems)
	}
}
