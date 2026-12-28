package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	_ "modernc.org/sqlite"
)

type Store struct {
	wdb *sql.DB
	rdb *sql.DB
	wmu sync.Mutex
}

func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir db dir: %w", err)
	}

	writeDSN := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)", dbPath)
	wdb, err := sql.Open("sqlite", writeDSN)
	if err != nil {
		return nil, fmt.Errorf("open sqlite writer: %w", err)
	}
	wdb.SetMaxOpenConns(1)
	wdb.SetMaxIdleConns(1)

	if _, err := wdb.Exec(schemaSQL); err != nil {
		_ = wdb.Close()
		return nil, fmt.Errorf("migrate schema: %w", err)
	}
	if err := migrateSubscriptions(wdb); err != nil {
		_ = wdb.Close()
		return nil, fmt.Errorf("migrate subscriptions: %w", err)
	}
	if err := migrateTurnWaitColumns(wdb); err != nil {
		_ = wdb.Close()
		return nil, fmt.Errorf("migrate turns and waits: %w", err)
	}

	readDSN := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=query_only(ON)&_pragma=foreign_keys(ON)", dbPath)
	rdb, err := sql.Open("sqlite", readDSN)
	if err != nil {
		_ = wdb.Close()
		return nil, fmt.Errorf("open sqlite reader: %w", err)
	}
	rdb.SetMaxOpenConns(8)
	rdb.SetMaxIdleConns(4)

	return &Store{wdb: wdb, rdb: rdb}, nil
}

// migrateTurnWaitColumns adds P0-3 turn and wait columns to legacy databases.
// Missing-column checks make shutdown/restart and partially migrated databases
// safe, and any failure rolls back columns added earlier in the transaction.
func migrateTurnWaitColumns(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, m := range []struct {
		table, column, alter string
	}{
		{"turns", "status", `ALTER TABLE turns ADD COLUMN status TEXT NOT NULL DEFAULT 'completed'`},
		{"turns", "wake_type", `ALTER TABLE turns ADD COLUMN wake_type TEXT`},
		{"turns", "wait_id", `ALTER TABLE turns ADD COLUMN wait_id TEXT`},
		{"turns", "human_prompt", `ALTER TABLE turns ADD COLUMN human_prompt TEXT`},
		{"turns", "acknowledged_at", `ALTER TABLE turns ADD COLUMN acknowledged_at INTEGER`},
		{"waits", "armed_ttl", `ALTER TABLE waits ADD COLUMN armed_ttl INTEGER NOT NULL DEFAULT 0`},
	} {
		var present bool
		if err = tx.QueryRow(
			`SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name=?)`,
			m.table, m.column,
		).Scan(&present); err != nil {
			return fmt.Errorf("inspect %s.%s: %w", m.table, m.column, err)
		}
		if present {
			continue
		}
		if _, err = tx.Exec(m.alter); err != nil {
			return fmt.Errorf("add %s.%s: %w", m.table, m.column, err)
		}
	}
	return tx.Commit()
}

func (s *Store) Close() error {
	var err1, err2 error
	if s.rdb != nil {
		err1 = s.rdb.Close()
	}
	if s.wdb != nil {
		err2 = s.wdb.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

func (s *Store) SetMeta(ctx context.Context, key, valueJSON string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err := s.wdb.ExecContext(ctx,
		`INSERT INTO instance_meta(key, value_json) VALUES (?, ?)
		 ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json`,
		key, valueJSON)
	return err
}

func (s *Store) GetMeta(ctx context.Context, key string) (string, error) {
	var val string
	err := s.rdb.QueryRowContext(ctx, `SELECT value_json FROM instance_meta WHERE key = ?`, key).Scan(&val)
	if err == sql.ErrNoRows {
		return "", ErrNotFound
	}
	return val, err
}

func (s *Store) LatestSeq(ctx context.Context) (int64, error) {
	var seq sql.NullInt64
	err := s.rdb.QueryRowContext(ctx, `SELECT MAX(seq) FROM events`).Scan(&seq)
	if err != nil || !seq.Valid {
		return 0, err
	}
	return seq.Int64, nil
}
