package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func newObsTestStore(t *testing.T) (*store.Store, int64) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()
	if err := st.UpsertAgent(ctx, store.Agent{
		ID:           "w1",
		Preset:       "opencode",
		Host:         "local",
		WorktreeMode: "isolated",
		WorktreePath: t.TempDir(),
		State:        "idle",
	}); err != nil {
		t.Fatal(err)
	}
	turn, err := st.StartTurn(ctx, "w1", []int64{1}, 7, nil)
	if err != nil {
		t.Fatal(err)
	}
	return st, turn.ID
}

func TestParsePromptUsageCachedReadTokens(t *testing.T) {
	cases := []struct {
		name       string
		raw        string
		wantIn     int
		wantCached int
		wantOut    int
		wantStop   string
	}{
		{
			name:       "acp cachedReadTokens",
			raw:        `{"stopReason":"end_turn","usage":{"inputTokens":1200,"cachedReadTokens":45000,"outputTokens":320}}`,
			wantIn:     1200,
			wantCached: 45000,
			wantOut:    320,
			wantStop:   "end_turn",
		},
		{
			name:       "legacy cachedTokens fallback",
			raw:        `{"stopReason":"end_turn","usage":{"inputTokens":500,"cachedTokens":9000,"outputTokens":100}}`,
			wantIn:     500,
			wantCached: 9000,
			wantOut:    100,
			wantStop:   "end_turn",
		},
		{
			name:       "snake_case cache_read_tokens fallback",
			raw:        `{"stopReason":"max_tokens","usage":{"input_tokens":800,"cache_read_tokens":12345,"output_tokens":400}}`,
			wantIn:     800,
			wantCached: 12345,
			wantOut:    400,
			wantStop:   "max_tokens",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u := parsePromptResult(json.RawMessage(tc.raw))
			if u.StopReason != tc.wantStop || u.InputTokens != tc.wantIn || u.CachedTokens != tc.wantCached || u.OutputTokens != tc.wantOut {
				t.Fatalf("got %+v, want stop=%q in=%d cached=%d out=%d", u, tc.wantStop, tc.wantIn, tc.wantCached, tc.wantOut)
			}
		})
	}
}

func TestTurnRecorderExtractsNestedACPContentAndExitCodes(t *testing.T) {
	st, turnID := newObsTestStore(t)
	wt := t.TempDir()
	rec := newTurnRecorder(st, turnID, "w1", "local", wt)

	// 1. Real opencode lifecycle: pending -> in_progress (with rawInput) -> completed (with nested content & exit=0, no title)
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"c1","name":"shell","title":"shell","status":"pending","kind":"execute","locations":[{"path":"` + wt + `"}]}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","title":"shell","status":"in_progress","kind":"execute","rawInput":{"command":"go test -race ./pkg/wal","cwd":"` + wt + `"}}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"in_progress","rawInput":{"command":"go test -race ./pkg/wal"}}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"completed","rawOutput":{"metadata":{"status":"completed","exit":0}},"content":[{"type":"content","content":{"type":"text","text":"ok  \texample.com/minidb/pkg/wal\t1.01s\n"}}]}}`))

	// 2. Real opencode failed tool call
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c2","title":"search","status":"failed","kind":"other","rawInput":{"query":"aed_obligation"},"rawOutput":{"metadata":{},"error":"No tool named \"search\" is currently available."},"content":[{"type":"content","content":{"type":"text","text":"No tool named \"search\" is currently available."}}]}}`))

	// 3. Real agy run_command failure with exit code in rawOutput.output
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"c3","name":"run_command","title":"go test ./pkg/bloom","status":"in_progress","kind":"execute","rawInput":{"CommandLine":"go test ./pkg/bloom"}}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c3","name":"run_command","title":"go test ./pkg/bloom","status":"completed","kind":"execute","rawOutput":{"output":"Command exited with code 1.\n\nFAIL example.com/minidb/pkg/bloom"},"content":[{"type":"content","content":{"type":"text","text":"Command exited with code 1.\n\nFAIL example.com/minidb/pkg/bloom"}}]}}`))

	rec.Flush()

	ctx := context.Background()
	items, err := st.GetTranscriptItems(ctx, turnID)
	if err != nil {
		t.Fatal(err)
	}

	var calls, results []store.TranscriptItem
	for _, it := range items {
		switch it.Kind {
		case "tool_call":
			calls = append(calls, it)
		case "tool_result":
			results = append(results, it)
		}
	}
	// Expect exactly 3 calls and 3 results (no in_progress spam!)
	if len(calls) != 3 || len(results) != 3 {
		t.Fatalf("got %d calls and %d results, want 3 and 3; items=%+v", len(calls), len(results), items)
	}

	// Verify c1 call has command & result inherited ToolName="shell", ExitCode=0, and extracted nested text
	if !strings.Contains(calls[0].ContentText, "go test -race ./pkg/wal") {
		t.Fatalf("c1 tool_call content_text missing command: %q", calls[0].ContentText)
	}
	if results[0].ToolName != "shell" {
		t.Fatalf("c1 tool_result ToolName=%q, want shell", results[0].ToolName)
	}
	if results[0].ExitCode == nil || *results[0].ExitCode != 0 {
		t.Fatalf("c1 tool_result ExitCode=%v, want 0", results[0].ExitCode)
	}
	if !strings.Contains(results[0].ContentText, "example.com/minidb/pkg/wal") {
		t.Fatalf("c1 tool_result ContentText missing nested output: %q", results[0].ContentText)
	}

	// The legacy agy message remains searchable evidence, not a numeric exit field.
	if results[2].ExitCode != nil || !strings.Contains(results[2].ContentText, "Command exited with code 1.") ||
		!strings.Contains(results[2].RawJSON, "FAIL example.com/minidb/pkg/bloom") {
		t.Fatalf("unexpected text-only agy result: %+v", results[2])
	}
	hits, err := st.SearchTranscript(ctx, "w1", &turnID, "exited", 10)
	if err != nil || len(hits) != 1 || hits[0].ID != results[2].ID {
		t.Fatalf("legacy agy evidence: hits=%v err=%v", hits, err)
	}

	// Verify FTS5 search finds the opencode error message in content_text
	hits, err = st.SearchTranscript(ctx, "w1", nil, "No tool named", 10)
	if err != nil || len(hits) == 0 {
		t.Fatalf("FTS5 failed to find tool error in content_text: err=%v hits=%d", err, len(hits))
	}
}

func TestQuotedExitStatusDoesNotImplySuccess(t *testing.T) {
	st, id := newObsTestStore(t)
	rec := newTurnRecorder(st, id, "w1", "local", t.TempDir())
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"log","status":"failed","rawOutput":{"output":"example\nCommand exited with code 0."}}}`))
	rec.Flush()
	items, err := st.GetTranscriptItems(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[1].Kind != "tool_result" || items[1].ExitCode != nil ||
		items[1].ContentText != "example\nCommand exited with code 0." {
		t.Fatalf("unexpected failure transcript: %+v", items)
	}
}

func TestTurnRecorderRawOutputOnlyToolResults(t *testing.T) {
	st, turnID := newObsTestStore(t)
	rec := newTurnRecorder(st, turnID, "w1", "local", t.TempDir())

	// Codex-shaped pair: tool_call carries rawInput and _meta; the terminal
	// tool_call_update has only toolCallId, status and a string rawOutput.
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"codex1","title":"shell","kind":"execute","rawInput":{"command":"printf alpha-172"},"status":"in_progress","_meta":{"source":"codex"}}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"codex1","status":"completed","rawOutput":"alpha-172"}}`))

	// agy-shaped terminal tool_call: args fallback, rawOutput.output, no content.
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"agy1","name":"run_command","title":"run_command","args":{"CommandLine":"printf beta-604"},"rawInput":{"CommandLine":"printf beta-604"},"status":"completed","kind":"execute","rawOutput":{"output":"beta-604"}}}`))

	// Additional rawOutput-only map shape whose keys are outside output/text/error.
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"oc1","name":"shell","title":"shell","kind":"execute","rawInput":{"command":"printf gamma-909"},"status":"in_progress"}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"oc1","status":"completed","rawOutput":{"metadata":{"exit":0},"stdout":"gamma-909"}}}`))

	rec.Flush()

	ctx := context.Background()
	items, err := st.GetTranscriptItems(ctx, turnID)
	if err != nil {
		t.Fatal(err)
	}
	var calls, results []store.TranscriptItem
	for _, it := range items {
		switch it.Kind {
		case "tool_call":
			calls = append(calls, it)
		case "tool_result":
			results = append(results, it)
		}
	}
	if len(calls) != 3 || len(results) != 3 {
		t.Fatalf("got %d calls and %d results, want 3 and 3; items=%+v", len(calls), len(results), items)
	}

	if calls[0].ToolName != "shell" || !strings.Contains(calls[0].ContentText, "printf alpha-172") {
		t.Fatalf("codex tool_call lost input evidence: %+v", calls[0])
	}
	if !strings.Contains(calls[0].RawJSON, `"_meta"`) || !strings.Contains(calls[0].RawJSON, `"source":"codex"`) {
		t.Fatalf("codex tool_call raw metadata not preserved: %q", calls[0].RawJSON)
	}
	if results[0].ToolName != "shell" || !strings.Contains(results[0].ContentText, "alpha-172") {
		t.Fatalf("codex rawOutput-only result missing evidence: %+v", results[0])
	}
	if !strings.Contains(results[0].RawJSON, `"rawOutput":"alpha-172"`) {
		t.Fatalf("codex result lost raw evidence: %q", results[0].RawJSON)
	}

	if results[1].ToolName != "run_command" || !strings.Contains(results[1].ContentText, "beta-604") {
		t.Fatalf("agy rawOutput-only result missing evidence: %+v", results[1])
	}
	if !strings.Contains(results[2].ContentText, "gamma-909") {
		t.Fatalf("map-shaped rawOutput-only result missing evidence in compact content: %+v", results[2])
	}
	if !strings.Contains(results[2].RawJSON, `"stdout":"gamma-909"`) {
		t.Fatalf("map-shaped result lost raw evidence: %q", results[2].RawJSON)
	}
}

func TestTurnRecorderCoalescesStreamingThoughts(t *testing.T) {
	st, turnID := newObsTestStore(t)
	rec := newTurnRecorder(st, turnID, "w1", "local", t.TempDir())

	for _, tok := range []string{"Let ", "me ", "check ", "CRC32C ", "checksum."} {
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":` + mustJSON(tok) + `}}}`))
	}
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"t1","name":"shell","title":"shell","status":"in_progress","kind":"execute","rawInput":{"command":"ls"}}}`))
	for _, tok := range []string{"Now ", "commit ", "changes."} {
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":` + mustJSON(tok) + `}}}`))
	}
	rec.Flush()

	ctx := context.Background()
	items, err := st.GetTranscriptItems(ctx, turnID)
	if err != nil {
		t.Fatal(err)
	}
	var thoughts []store.TranscriptItem
	for _, it := range items {
		if it.Kind == "thought" {
			thoughts = append(thoughts, it)
		}
	}
	if len(thoughts) != 2 {
		t.Fatalf("expected 2 coalesced thought rows, got %d: %+v", len(thoughts), thoughts)
	}
	if thoughts[0].ContentText != "Let me check CRC32C checksum." || thoughts[1].ContentText != "Now commit changes." {
		t.Fatalf("unexpected coalesced thoughts: %q | %q", thoughts[0].ContentText, thoughts[1].ContentText)
	}
	hits, err := st.SearchTranscript(ctx, "w1", nil, "CRC32C checksum", 10)
	if err != nil || len(hits) != 1 {
		t.Fatalf("FTS5 phrase across coalesced thought failed: err=%v hits=%d", err, len(hits))
	}
}

func TestTurnRecorderFiltersAndNormalizesFileTouches(t *testing.T) {
	st, turnID := newObsTestStore(t)
	wt := t.TempDir()
	pkgDir := filepath.Join(wt, "pkg", "bloom")
	if err := os.MkdirAll(pkgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bloomFile := filepath.Join(pkgDir, "bloom.go")
	if err := os.WriteFile(bloomFile, []byte("package bloom\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	rec := newTurnRecorder(st, turnID, "w1", "local", wt)

	// 1. Shell execute cwd must NOT be recorded as edit
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"s1","name":"shell","title":"shell","status":"pending","kind":"execute","locations":[{"path":` + mustJSON(wt) + `}]}}`))
	// 2. Out-of-workspace MCP schema read must NOT be recorded
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"r1","name":"read_file","title":"File aed_slot.json","status":"in_progress","kind":"read","locations":[{"path":"/home/user/.gemini/antigravity-cli/mcp/aed/aed_slot.json"}]}}`))
	// 3. Directory path inside worktree must NOT be recorded
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"r2","name":"read","title":"read","status":"in_progress","kind":"read","locations":[{"path":` + mustJSON(pkgDir) + `}]}}`))
	// 4. Real file write inside worktree (location arrives on tool_call_update with kind=nil, inheriting kind="edit")
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"w1","name":"write","title":"write","status":"pending","kind":"edit","locations":[]}}`))
	rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"w1","status":"completed","locations":[{"path":` + mustJSON(bloomFile) + `}],"content":[{"type":"content","content":{"type":"text","text":"Created file"}}]}}`))

	rec.Flush()

	ctx := context.Background()
	touches, err := st.QueryFileTouches(ctx, "pkg/bloom/bloom.go", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(touches) != 1 || touches[0].Op != "edit" {
		t.Fatalf("expected 1 edit touch for pkg/bloom/bloom.go, got %+v", touches)
	}

	// Ensure NO stray directory or out-of-workspace touches exist
	for _, bad := range []string{wt, pkgDir, "pkg/bloom", "/home/user/.gemini/antigravity-cli/mcp/aed/aed_slot.json"} {
		badTouches, _ := st.QueryFileTouches(ctx, bad, 10)
		if len(badTouches) > 0 {
			t.Fatalf("unexpected file_touch recorded for %q: %+v", bad, badTouches)
		}
	}
}

func mustJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func TestFormatToolCallTextAvoidsDuplicateTitle(t *testing.T) {
	got := formatToolCallText("go test ./...", map[string]any{"command": "go test ./..."})
	if got != "go test ./..." {
		t.Fatalf("got duplicated tool call text %q, want %q", got, "go test ./...")
	}
}

func TestMCPResultOnlyIndexesContent(t *testing.T) {
	var u map[string]any
	err := json.Unmarshal([]byte(`{"rawOutput":{"result":{"content":[{"type":"text","text":"receipt 42"}],"_meta":{"private":"keep out of search"}},"error":null}}`), &u)
	if err != nil {
		t.Fatal(err)
	}
	if got := extractToolOutputText(u); got != "receipt 42" {
		t.Fatalf("projected MCP content: %q", got)
	}
}
