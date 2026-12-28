package store

import (
	"context"
	"database/sql"

	"github.com/aed-runtime/aed/internal/config"
)

// The old boolean did not record promotions. Preserve existing wake eligibility
// from registration and keep the newer nullable boundary as the sole mode flag.
func migrateSubscriptions(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var legacy bool
	if err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_table_info('subscriptions') WHERE name='wake')`).Scan(&legacy); err != nil {
		return err
	}
	if legacy {
		if _, err = tx.Exec(`
			ALTER TABLE subscriptions ADD COLUMN wake_since_seq INTEGER;
			UPDATE subscriptions SET wake_since_seq=created_seq WHERE wake<>0;
			ALTER TABLE subscriptions DROP COLUMN wake;`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ApplyWatch serializes one watch operation with event inserts. The boundary
// is exclusive. An unchanged wake subscription keeps its pending backlog.
func (s *Store) ApplyWatch(ctx context.Context, id string, add []config.SubscriptionConfig, remove []string, mask *bool) error {
	if len(add) == 0 && len(remove) == 0 && mask == nil {
		return nil
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := applyWatch(ctx, tx, id, add, remove, mask); err != nil {
		return err
	}
	return tx.Commit()
}

func applyWatch(ctx context.Context, tx *sql.Tx, id string, add []config.SubscriptionConfig, remove []string, mask *bool) error {
	var err error
	var seq int64
	if len(add) > 0 {
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq),0) FROM events`).Scan(&seq); err != nil {
			return err
		}
	}
	for _, sub := range add {
		var wakeSince *int64
		if sub.Wake {
			wakeSince = &seq
		}
		if _, err = tx.ExecContext(ctx, `
			INSERT INTO subscriptions(agent_id,topic_filter,created_seq,wake_since_seq)
			VALUES(?,?,?,?)
			ON CONFLICT(agent_id,topic_filter) DO UPDATE SET wake_since_seq=excluded.wake_since_seq
			WHERE (subscriptions.wake_since_seq IS NULL) <> (excluded.wake_since_seq IS NULL)`, id, sub.Filter, seq, wakeSince); err != nil {
			return err
		}
	}
	for _, filter := range remove {
		if _, err = tx.ExecContext(ctx, `DELETE FROM subscriptions WHERE agent_id=? AND topic_filter=?`, id, filter); err != nil {
			return err
		}
	}
	if mask != nil {
		if _, err = tx.ExecContext(ctx, `UPDATE agents SET mask_non_irq=? WHERE id=?`, *mask, id); err != nil {
			return err
		}
	}
	return nil
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (s *Store) ListSubscriptions(ctx context.Context, id string) ([]Subscription, error) {
	return listSubscriptions(ctx, s.rdb, id)
}

func listSubscriptions(ctx context.Context, q queryer, id string) ([]Subscription, error) {
	rows, err := q.QueryContext(ctx, `SELECT agent_id,topic_filter,created_seq,wake_since_seq FROM subscriptions WHERE agent_id=? ORDER BY topic_filter`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Subscription
	for rows.Next() {
		var sub Subscription
		if err := rows.Scan(&sub.AgentID, &sub.TopicFilter, &sub.CreatedSeq, &sub.WakeSinceSeq); err != nil {
			return nil, err
		}
		sub.Wake = sub.WakeSinceSeq != nil
		out = append(out, sub)
	}
	return out, rows.Err()
}

type WatchState struct {
	MaskNonIRQ    bool
	Subscriptions []Subscription
}

func readWatch(ctx context.Context, tx *sql.Tx, id string) (WatchState, error) {
	var w WatchState
	if err := tx.QueryRowContext(ctx, `SELECT mask_non_irq FROM agents WHERE id=?`, id).Scan(&w.MaskNonIRQ); err != nil {
		return w, err
	}
	var err error
	w.Subscriptions, err = listSubscriptions(ctx, tx, id)
	return w, err
}

// ReadWakeScan pins one WAL snapshot so an old subscription list can never
// advance the scan cursor past events published after a concurrent registration.
func (s *Store) ReadWakeScan(ctx context.Context, id string, since int64) (WatchState, []Event, map[int64]bool, error) {
	tx, err := s.rdb.BeginTx(ctx, nil)
	if err != nil {
		return WatchState{}, nil, nil, err
	}
	defer tx.Rollback()
	w, err := readWatch(ctx, tx, id)
	if err != nil {
		return w, nil, nil, err
	}
	var events []Event
	if w.MaskNonIRQ {
		events, err = queryEvents(ctx, tx,
			`SELECT `+eventCols+` FROM events WHERE seq > ? AND (topic = 'irq/critical' OR topic GLOB 'irq/critical/*') ORDER BY seq ASC`,
			since)
	} else {
		events, err = listAllEventsSince(ctx, tx, since)
	}
	if err != nil || len(events) == 0 {
		return w, nil, nil, err
	}
	delivered, err := listWakeDeliveredSince(ctx, tx, id, since)
	return w, events, delivered, err
}
