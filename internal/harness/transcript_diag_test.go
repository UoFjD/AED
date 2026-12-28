package harness

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func openObsTestStoreAt(t *testing.T, dbPath string) (*store.Store, int64) {
	t.Helper()
	st, err := store.Open(dbPath)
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

func installTranscriptRejectTrigger(t *testing.T, dbPath, message string) {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER reject_transcript BEFORE INSERT ON transcript_items BEGIN SELECT RAISE(ABORT, '` + message + `'); END`); err != nil {
		t.Fatal(err)
	}
}

func captureHarnessStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = old }()
	fn()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	return string(out)
}

func TestTranscriptPersistenceFailureDiagnosticOncePerTurn(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, turnID := openObsTestStoreAt(t, dbPath)
	rec := newTurnRecorder(st, turnID, "w1", "local", t.TempDir())
	installTranscriptRejectTrigger(t, dbPath, "transcript disk full")

	const raw = "TOP_SECRET_RAW_CONTENT"
	out := captureHarnessStderr(t, func() {
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"` + raw + `"}}}`))
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"c1","name":"bash","title":"bash","status":"in_progress","kind":"execute","rawInput":{"command":"echo ` + raw + `"}}}`))
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"completed","content":[{"type":"text","text":"` + raw + `"}]}}`))
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + raw + `"}}}`))
		rec.Flush()
	})

	if got := rec.AgentText(); got != raw {
		t.Fatalf("recorder stopped capturing agent text after write failure: got %q, want %q", got, raw)
	}
	if out == "" {
		t.Fatal("expected transcript persistence failure diagnostic on stderr")
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected one diagnostic per turn, got %d lines:\n%s", len(lines), out)
	}
	diag := lines[0]
	if !strings.Contains(diag, "w1") || !strings.Contains(diag, strconv.FormatInt(turnID, 10)) || !strings.Contains(diag, "transcript disk full") {
		t.Fatalf("diagnostic missing agent, turn or error: %q", diag)
	}
	if !strings.Contains(strings.ToLower(diag), "transcript") {
		t.Fatalf("diagnostic does not identify transcript persistence: %q", diag)
	}
	if strings.Contains(diag, raw) {
		t.Fatalf("diagnostic leaked raw transcript content: %q", diag)
	}
}

func TestTranscriptNormalCaptureHasNoDiagnostic(t *testing.T) {
	st, turnID := newObsTestStore(t)
	rec := newTurnRecorder(st, turnID, "w1", "local", t.TempDir())
	out := captureHarnessStderr(t, func() {
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"considering"}}}`))
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"c1","name":"bash","title":"bash","status":"in_progress","kind":"execute","rawInput":{"command":"go test ./..."}}}`))
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"completed","content":[{"type":"text","text":"ok"}]}}`))
		rec.HandleUpdate(json.RawMessage(`{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}}`))
		rec.Flush()
	})
	if out != "" {
		t.Fatalf("normal capture wrote unexpected diagnostic: %q", out)
	}
	items, err := st.GetTranscriptItems(context.Background(), turnID)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 4 {
		t.Fatalf("normal capture stored %d transcript items, want 4", len(items))
	}
}
