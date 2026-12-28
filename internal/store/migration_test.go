package store_test

import (
	"database/sql"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aed-runtime/aed/internal/store"
)

func TestLegacyTurnAndWaitColumnMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`
		CREATE TABLE turns (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			agent_id TEXT NOT NULL,
			trigger_seqs_json TEXT NOT NULL,
			inherited_ttl INTEGER NOT NULL,
			wake_type TEXT,
			started_at INTEGER NOT NULL,
			ended_at INTEGER
		);
		INSERT INTO turns(agent_id, trigger_seqs_json, inherited_ttl, wake_type, started_at)
		VALUES ('legacy', '[]', 5, 'irq', 100);
		CREATE TABLE waits (
			id TEXT PRIMARY KEY,
			agent_id TEXT NOT NULL,
			armed_at_seq INTEGER NOT NULL,
			any_filters_json TEXT,
			all_filters_json TEXT,
			obligation_ids_json TEXT,
			deadline_ms INTEGER,
			status TEXT NOT NULL,
			triggered_by_json TEXT,
			created_at INTEGER NOT NULL
		);
		INSERT INTO waits(id, agent_id, armed_at_seq, status, created_at)
		VALUES ('wait_1', 'legacy', 3, 'armed', 100);
	`); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}

	// Initial open migrates; two more opens verify idempotence and retention.
	for attempt := 1; attempt <= 3; attempt++ {
		st, err := store.Open(path)
		if err != nil {
			t.Fatalf("open %d: %v", attempt, err)
		}
		if err = st.Close(); err != nil {
			t.Fatalf("close %d: %v", attempt, err)
		}
		verifyLegacyTurnWaitMigration(t, path, attempt)
	}
}

func verifyLegacyTurnWaitMigration(t *testing.T, path string, attempt int) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for table, columns := range map[string][]string{
		"turns": {"status", "wake_type", "wait_id", "human_prompt", "acknowledged_at"},
		"waits": {"armed_ttl"},
	} {
		for _, column := range columns {
			var present bool
			if err = db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name=?)`, table, column).Scan(&present); err != nil {
				t.Fatalf("open %d: inspect %s.%s: %v", attempt, table, column, err)
			}
			if !present {
				t.Fatalf("open %d: missing column %s.%s", attempt, table, column)
			}
		}
	}

	var status string
	var wakeType, waitID, humanPrompt sql.NullString
	var acknowledgedAt sql.NullInt64
	if err = db.QueryRow(`SELECT status, wake_type, wait_id, human_prompt, acknowledged_at FROM turns WHERE id=1`).
		Scan(&status, &wakeType, &waitID, &humanPrompt, &acknowledgedAt); err != nil {
		t.Fatalf("open %d: read turns: %v", attempt, err)
	}
	if status != "completed" || !wakeType.Valid || wakeType.String != "irq" || waitID.Valid || humanPrompt.Valid || acknowledgedAt.Valid {
		t.Fatalf("open %d: turns row = status %q wake_type %v wait_id %v human_prompt %v acknowledged_at %v",
			attempt, status, wakeType, waitID, humanPrompt, acknowledgedAt)
	}

	var armedTTL int64
	var waitStatus string
	if err = db.QueryRow(`SELECT armed_ttl, status FROM waits WHERE id='wait_1'`).
		Scan(&armedTTL, &waitStatus); err != nil {
		t.Fatalf("open %d: read waits: %v", attempt, err)
	}
	if armedTTL != 0 || waitStatus != "armed" {
		t.Fatalf("open %d: waits row = armed_ttl %d status %q", attempt, armedTTL, waitStatus)
	}
}

func TestLegacyTurnWaitMigrationFailureRollsBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollback.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	// waits is at SQLite's 2000-column limit without armed_ttl, so its ALTER
	// fails after turns columns have already been added in the migration tx.
	defs := []string{
		"id TEXT PRIMARY KEY",
		"agent_id TEXT NOT NULL",
		"armed_at_seq INTEGER NOT NULL",
		"status TEXT NOT NULL",
	}
	for len(defs) < 2000 {
		defs = append(defs, "extra_"+strconv.Itoa(len(defs))+" TEXT")
	}
	if _, err = db.Exec(`
		CREATE TABLE turns (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			agent_id TEXT NOT NULL,
			trigger_seqs_json TEXT NOT NULL,
			inherited_ttl INTEGER NOT NULL,
			started_at INTEGER NOT NULL
		);
		CREATE TABLE waits (` + strings.Join(defs, ", ") + `);
	`); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(path)
	if err == nil {
		_ = st.Close()
		t.Fatal("Open succeeded despite mandatory waits column migration failure")
	}
	if !strings.Contains(err.Error(), "armed_ttl") {
		t.Fatalf("Open error = %v, want waits.armed_ttl migration failure", err)
	}

	db, err = sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, column := range []string{"status", "wake_type", "wait_id", "human_prompt", "acknowledged_at"} {
		var present bool
		if err = db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('turns') WHERE name=?)`, column).Scan(&present); err != nil {
			t.Fatal(err)
		}
		if present {
			t.Fatalf("turns.%s was not rolled back after migration failure", column)
		}
	}
}
