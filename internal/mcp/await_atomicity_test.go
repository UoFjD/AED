package mcp_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/aed-runtime/aed/internal/config"
	_ "modernc.org/sqlite"
)

// Regression test: aed_await with an emit must be atomic. If creating the wait
// fails, the emitted event must not be left behind (partial commit).
func TestAwaitEmitRollback(t *testing.T) {
	srv, st, _, _, _, ws := setupMCP(t)
	paths, err := config.ResolvePaths(ws)
	if err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)", paths.StateDB))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TRIGGER reject_wait_insert BEFORE INSERT ON waits BEGIN SELECT RAISE(ABORT, 'injected wait failure'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	defer db.Exec(`DROP TRIGGER IF EXISTS reject_wait_insert`)

	_, err = callJSON(t, srv, "arch", "aed_await", map[string]any{
		"any_topics":  []string{"bus/job/result"},
		"timeout_sec": 30,
		"emit": map[string]any{
			"topic":   "bus/job/run",
			"payload": map[string]any{"should_not_emit": true},
		},
	})
	if err == nil {
		t.Fatal("expected aed_await to fail when waits insert is rejected")
	}

	ctx := context.Background()
	evs, err := st.ListEventsSince(ctx, "bus/job/run", 0, 5)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(evs) != 0 {
		t.Fatalf("emit must not commit when await fails; got %d event(s): %+v", len(evs), evs)
	}
}
