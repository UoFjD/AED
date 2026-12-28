package reconcile_test

import (
	"context"
	"database/sql"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/hub"
)

func captureReconcileStderr(t *testing.T, fn func()) string {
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

func TestTranscriptPersistenceFailureDiagnosticReconciler(t *testing.T) {
	dbPath := ""
	agents := map[string]config.AgentConfig{
		"arch": {
			Subscriptions: []config.SubscriptionConfig{{Filter: "inbox/arch", Wake: true}},
		},
	}
	st, hb, _, runner := setupReconcilerEnv(t, 100, agents, &dbPath)

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TRIGGER reject_transcript BEFORE INSERT ON transcript_items BEGIN SELECT RAISE(ABORT, 'transcript readonly'); END`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	const raw = "TOP_SECRET_PROMPT_BODY"
	out := captureReconcileStderr(t, func() {
		if _, err := hb.Ingress(context.Background(), hub.IngressRequest{
			Topic:       "inbox/arch",
			Sender:      "human:cli",
			PayloadJSON: `{"task":"` + raw + `"}`,
		}); err != nil {
			t.Errorf("Ingress: %v", err)
		}
		waitFor(t, 3*time.Second, "turn still runs despite transcript failure", func() bool {
			if runner.turnCount("arch") < 1 {
				return false
			}
			ag, err := st.GetAgent(context.Background(), "arch")
			return err == nil && ag.TurnsUsed >= 1
		})
	})

	if out == "" {
		t.Fatal("expected transcript persistence failure diagnostic on stderr")
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected one diagnostic per turn, got %d lines:\n%s", len(lines), out)
	}
	diag := lines[0]
	if !strings.Contains(diag, "arch") || !strings.Contains(diag, "transcript readonly") {
		t.Fatalf("diagnostic missing agent, turn or error: %q", diag)
	}
	if !strings.Contains(strings.ToLower(diag), "transcript") {
		t.Fatalf("diagnostic does not identify transcript persistence: %q", diag)
	}
	if strings.Contains(diag, raw) {
		t.Fatalf("diagnostic leaked raw transcript content: %q", diag)
	}
	ag, err := st.GetAgent(context.Background(), "arch")
	if err != nil {
		t.Fatal(err)
	}
	if ag.TurnsUsed < 1 {
		t.Fatalf("turn did not complete normally after transcript failure: %+v", ag)
	}
}
