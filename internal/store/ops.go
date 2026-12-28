package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/aed-runtime/aed/internal/config"
)

func nowMS() int64 { return time.Now().UnixMilli() }

func nullStr(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

func nullInt64(p *int64) sql.NullInt64 {
	if p == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: *p, Valid: true}
}

func ptrInt64(n sql.NullInt64) *int64 {
	if !n.Valid {
		return nil
	}
	v := n.Int64
	return &v
}

func marshalAnchor(a *GitAnchor) sql.NullString {
	if a == nil {
		return sql.NullString{}
	}
	b, _ := json.Marshal(a)
	return sql.NullString{String: string(b), Valid: true}
}

func unmarshalAnchor(ns sql.NullString) *GitAnchor {
	if !ns.Valid || ns.String == "" {
		return nil
	}
	var a GitAnchor
	if err := json.Unmarshal([]byte(ns.String), &a); err != nil {
		return nil
	}
	return &a
}

// --- Agents ---

func (s *Store) UpsertAgent(ctx context.Context, a Agent, subscriptions ...config.SubscriptionConfig) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if a.CreatedAt == 0 {
		a.CreatedAt = nowMS()
	}
	if a.Host == "" {
		a.Host = "local"
	}
	capsJSON, _ := json.Marshal(a.Capabilities)
	if a.Capabilities == nil {
		capsJSON = []byte("[]")
	}
	mask := 0
	if a.MaskNonIRQ {
		mask = 1
	}
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `
		INSERT INTO agents(
			id, parent_id, preset, host, worktree_mode, worktree_path, git_branch,
			acp_session_id, state, mask_non_irq, capabilities_json, turns_used,
			max_turns, expires_at, last_inbox_ack_seq, last_wake_eval_seq,
			context_tokens_est, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			preset = excluded.preset,
			host = excluded.host,
			worktree_mode = excluded.worktree_mode,
			worktree_path = excluded.worktree_path,
			git_branch = COALESCE(excluded.git_branch, agents.git_branch),
			capabilities_json = excluded.capabilities_json,
			-- A configured budget includes turns spent by previous dynamic
			-- descendants. Old allocations themselves cease on full restart.
			-- Keep any deficit until the next increase or child refund.
			max_turns = excluded.max_turns - (
				WITH RECURSIVE children(id, used) AS (
					SELECT id, turns_used FROM agents WHERE parent_id = excluded.id
					UNION ALL
					SELECT a.id, a.turns_used FROM agents a JOIN children c ON a.parent_id = c.id
				) SELECT COALESCE(SUM(used), 0) FROM children
			),
			expires_at = excluded.expires_at
		WHERE excluded.parent_id IS NULL
	`,
		a.ID, nullStr(a.ParentID), a.Preset, a.Host, a.WorktreeMode, a.WorktreePath,
		nullStr(a.GitBranch), nullStr(a.ACPSessionID), a.State, mask, string(capsJSON),
		a.TurnsUsed, a.MaxTurns, nullInt64(a.ExpiresAt), a.LastInboxAckSeq,
		a.LastWakeEvalSeq, a.ContextTokensEst, a.CreatedAt,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("[EINVAL] agent %q conflicts with a dynamic identity", a.ID)
	}
	if err := applyWatch(ctx, tx, a.ID, subscriptions, nil, nil); err != nil {
		return err
	}
	return tx.Commit()
}

func scanAgent(sc interface{ Scan(...any) error }) (Agent, error) {
	var a Agent
	var parentID, gitBranch, sessID sql.NullString
	var mask int
	var capsStr string
	var exp sql.NullInt64
	err := sc.Scan(
		&a.ID, &parentID, &a.Preset, &a.Host, &a.WorktreeMode, &a.WorktreePath,
		&gitBranch, &sessID, &a.State, &mask, &capsStr, &a.TurnsUsed,
		&a.MaxTurns, &exp, &a.LastInboxAckSeq, &a.LastWakeEvalSeq,
		&a.ContextTokensEst, &a.CreatedAt,
	)
	if err != nil {
		return Agent{}, err
	}
	// A configured limit can be lower than existing child allocations.
	a.MaxTurns = max(0, a.MaxTurns)
	a.ParentID = parentID.String
	a.GitBranch = gitBranch.String
	a.ACPSessionID = sessID.String
	a.MaskNonIRQ = mask != 0
	a.ExpiresAt = ptrInt64(exp)
	_ = json.Unmarshal([]byte(capsStr), &a.Capabilities)
	return a, nil
}

const agentCols = `id, parent_id, preset, host, worktree_mode, worktree_path, git_branch,
	acp_session_id, state, mask_non_irq, capabilities_json, turns_used,
	max_turns, expires_at, last_inbox_ack_seq, last_wake_eval_seq,
	context_tokens_est, created_at`

func (s *Store) GetAgent(ctx context.Context, id string) (*Agent, error) {
	row := s.rdb.QueryRowContext(ctx, `SELECT `+agentCols+` FROM agents WHERE id = ?`, id)
	a, err := scanAgent(row)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

func (s *Store) ListAgents(ctx context.Context) ([]Agent, error) {
	return s.queryAgents(ctx, `SELECT `+agentCols+` FROM agents ORDER BY created_at ASC, id ASC`)
}
func (s *Store) queryAgents(ctx context.Context, q string, args ...any) ([]Agent, error) {
	rows, err := s.rdb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Agent
	for rows.Next() {
		a, err := scanAgent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) CheckSpawnSlots(ctx context.Context, ag *Agent, name string, caps []string) error {
	if ag.State == "stopped" {
		return fmt.Errorf("[ESTALE] parent %s stopped", ag.ID)
	}
	_, _, maxChildren := config.ParseSpawnCap(ag.Capabilities)
	// Concurrency slot quota (max_children) including slots already delegated to active children
	activeChildren, err := s.ListActiveChildren(ctx, ag.ID)
	if err != nil {
		return err
	}
	usedSlots := 0
	for _, ch := range activeChildren {
		usedSlots++
		_, _, chSub := config.ParseSpawnCap(ch.Capabilities)
		usedSlots += chSub
	}
	_, _, childSubSlots := config.ParseSpawnCap(caps)
	if usedSlots+1+childSubSlots > maxChildren {
		return fmt.Errorf("[EQUOTA] spawning %q exceeds max_children=%d (used_slots=%d, requested=%d)",
			name, maxChildren, usedSlots, 1+childSubSlots)
	}

	return nil
}

func (s *Store) CountActiveChildren(ctx context.Context, parentID string) (int, error) {
	var n int
	err := s.rdb.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM agents WHERE parent_id = ? AND state != 'stopped'`, parentID).Scan(&n)
	return n, err
}

func (s *Store) ListActiveChildren(ctx context.Context, parentID string) ([]Agent, error) {
	return s.queryAgents(ctx,
		`SELECT `+agentCols+` FROM agents WHERE parent_id = ? AND state != 'stopped'`, parentID)
}

// AdjustStaticTurnLimits applies configuration deltas to effective limits.
// Assigning the new absolute limit here would credit allocated child turns twice.
func (s *Store) AdjustStaticTurnLimits(ctx context.Context, deltas map[string]int) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for id, delta := range deltas {
		res, err := tx.ExecContext(ctx, `UPDATE agents SET max_turns=max_turns+?
			WHERE id=? AND parent_id IS NULL`, delta, id)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n != 1 {
			return fmt.Errorf("cannot adjust max_turns for %q: not a static agent", id)
		}
	}
	return tx.Commit()
}

// AllocateTurns atomically deducts amount from agent's max_turns iff (max_turns - turns_used) >= amount.
func (s *Store) AllocateTurns(ctx context.Context, agentID string, amount int) error {
	if amount <= 0 {
		return fmt.Errorf("[EINVAL] turn allocation must be positive")
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	res, err := s.wdb.ExecContext(ctx,
		`UPDATE agents SET max_turns = max_turns - ? WHERE id = ? AND state!='stopped' AND (max_turns - turns_used) >= ?
 + (SELECT COUNT(*) FROM turns WHERE agent_id=agents.id AND status IN ('pending','running'))`,
		amount, agentID, amount)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("[EQUOTA] insufficient remaining turns on %q for allocation %d", agentID, amount)
	}
	return nil
}

func (s *Store) UpdateAgentState(ctx context.Context, id, state string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err := s.wdb.ExecContext(ctx, `UPDATE agents SET state = ? WHERE id = ? AND NOT (parent_id IS NOT NULL AND state='stopped' AND ?='fault')`, state, id, state)
	return err
}

// A delayed crash recovery must not revive an expired child.
func (s *Store) ActivateAgent(ctx context.Context, id, sessionID, branch string, recovering bool) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	// Preflight precedes a process handshake. Serialize the final admission
	// with other activations under the existing single-writer lock.
	if !recovering {
		a, err := s.GetAgent(ctx, id)
		if err != nil {
			return err
		}
		if a.ParentID != "" {
			parent, err := s.GetAgent(ctx, a.ParentID)
			if err != nil {
				return err
			}
			if err = s.CheckSpawnSlots(ctx, parent, id, a.Capabilities); err != nil {
				return err
			}
		}
	}
	res, err := s.wdb.ExecContext(ctx, `UPDATE agents SET acp_session_id=?, git_branch=COALESCE(?,git_branch), state='idle' WHERE id=? AND (NOT ? OR state!='stopped')`, nullStr(sessionID), nullStr(branch), id, recovering)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return ErrNotFound
	}
	return err
}

func (s *Store) UpdateAgentMask(ctx context.Context, id string, mask bool) error {
	return s.ApplyWatch(ctx, id, nil, nil, &mask)
}

func (s *Store) UpdateAgentCursors(ctx context.Context, id string, wakeSeq, inboxSeq *int64) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if wakeSeq != nil {
		if _, err := s.wdb.ExecContext(ctx, `UPDATE agents SET last_wake_eval_seq = MAX(last_wake_eval_seq, ?) WHERE id = ?`, *wakeSeq, id); err != nil {
			return err
		}
	}
	if inboxSeq != nil {
		if _, err := s.wdb.ExecContext(ctx, `UPDATE agents SET last_inbox_ack_seq = MAX(last_inbox_ack_seq, ?) WHERE id = ?`, *inboxSeq, id); err != nil {
			return err
		}
	}
	return nil
}

// Failed startup has no live child to retire. Undo its reservation even
// when the requesting transport has already disconnected.
func (s *Store) RefundFailedSpawn(ctx context.Context, parent string, amount int) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	return refundTurns(context.WithoutCancel(ctx), s.wdb, parent, amount)
}

func refundTurns(ctx context.Context, ex sqlExecer, parent string, left int) error {
	// A child can outlive its parent. Skip already retired intermediates.
	res, e := ex.ExecContext(ctx, `WITH RECURSIVE lineage(id,parent_id,state) AS (
 SELECT id,parent_id,state FROM agents WHERE id=?
 UNION ALL SELECT a.id,a.parent_id,a.state FROM agents a JOIN lineage l ON a.id=l.parent_id WHERE l.state='stopped'
 ) UPDATE agents SET max_turns=max_turns+? WHERE id IN
 (SELECT id FROM lineage WHERE state!='stopped' OR parent_id IS NULL)`, parent, left)

	if e != nil {
		return e
	}
	n, e := res.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return fmt.Errorf("refund to %q affected %d accounts", parent, n)
	}
	return nil
}

// --- Events ---

func (s *Store) InsertEvent(ctx context.Context, e Event) (*Event, error) {
	return s.InsertFencedEvent(ctx, e, "", "")
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func insertFencedEvent(ctx context.Context, ex sqlExecer, e Event, resource, caller string) (*Event, error) {
	if (resource != "") != (e.FenceEpoch != nil) || (resource != "" && caller == "") {
		return nil, fmt.Errorf("[EINVAL] incomplete fence")
	}
	if e.CreatedAt == 0 {
		e.CreatedAt = nowMS()
	}
	if e.PayloadJSON == "" {
		e.PayloadJSON = "{}"
	}
	res, err := ex.ExecContext(ctx, `
		INSERT INTO events(
			topic, effective_target, sender, causation_turn_id, causation_seq,
			grounding_ttl, fence_epoch, reply_to, git_anchor_json, payload_json, created_at
		) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
		WHERE ? IS NULL OR EXISTS (
			SELECT 1 FROM leases WHERE resource=? AND holder=? AND epoch=?
			AND (expires_at IS NULL OR expires_at > unixepoch('subsec')*1000)
		)`,
		e.Topic, nullStr(e.EffectiveTarget), e.Sender, nullInt64(e.CausationTurnID),
		nullInt64(e.CausationSeq), e.GroundingTTL, nullInt64(e.FenceEpoch),
		nullStr(e.ReplyTo), marshalAnchor(e.GitAnchor), e.PayloadJSON, e.CreatedAt,
		nullInt64(e.FenceEpoch), resource, caller, nullInt64(e.FenceEpoch),
	)
	if err != nil {
		return nil, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return nil, err
	} else if n != 1 {
		return nil, fmt.Errorf("[ESTALE] invalid or expired fence for %q", resource)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	e.Seq = seq
	return &e, nil
}

// InsertFencedEvent validates the lease in the same SQLite statement as the append.
func (s *Store) InsertFencedEvent(ctx context.Context, e Event, resource, caller string) (*Event, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	return insertFencedEvent(ctx, s.wdb, e, resource, caller)
}

// InsertFencedEventAndCreateWait atomically appends the event and replaces the
// agent's armed wait in a single transaction. When armedAtOverride is nil the
// wait anchors at the emitted event's sequence.
func (s *Store) InsertFencedEventAndCreateWait(ctx context.Context, e Event, resource, caller string, w Wait, armedAtOverride *int64) (*Event, int64, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	ev, err := insertFencedEvent(ctx, tx, e, resource, caller)
	if err != nil {
		return nil, 0, err
	}
	if armedAtOverride != nil {
		w.ArmedAtSeq = *armedAtOverride
	} else {
		w.ArmedAtSeq = ev.Seq
	}
	if err := createWait(ctx, tx, w); err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return ev, w.ArmedAtSeq, nil
}

func scanEvent(sc interface{ Scan(...any) error }) (Event, error) {
	var e Event
	var eff, replyTo, gitJSON sql.NullString
	var cTurn, cSeq, fEpoch sql.NullInt64
	err := sc.Scan(
		&e.Seq, &e.Topic, &eff, &e.Sender, &cTurn, &cSeq,
		&e.GroundingTTL, &fEpoch, &replyTo, &gitJSON, &e.PayloadJSON, &e.CreatedAt,
	)
	if err != nil {
		return Event{}, err
	}
	e.EffectiveTarget = eff.String
	e.ReplyTo = replyTo.String
	e.CausationTurnID = ptrInt64(cTurn)
	e.CausationSeq = ptrInt64(cSeq)
	e.FenceEpoch = ptrInt64(fEpoch)
	e.GitAnchor = unmarshalAnchor(gitJSON)
	return e, nil
}

const eventCols = `seq, topic, effective_target, sender, causation_turn_id, causation_seq,
	grounding_ttl, fence_epoch, reply_to, git_anchor_json, payload_json, created_at`

func (s *Store) ListEventsSince(ctx context.Context, topicFilter string, sinceSeq int64, limit int) ([]Event, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	rows, err := s.rdb.QueryContext(ctx,
		`SELECT `+eventCols+` FROM events WHERE seq > ? ORDER BY seq ASC`, sinceSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		if topicFilter == "" || config.TopicMatch(topicFilter, ev.Topic) {
			out = append(out, ev)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, rows.Err()
}

func (s *Store) GetEventsBySeqs(ctx context.Context, seqs []int64) ([]Event, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	placeholders := make([]string, len(seqs))
	args := make([]any, len(seqs))
	for i, seq := range seqs {
		placeholders[i] = "?"
		args[i] = seq
	}
	return queryEvents(ctx, s.rdb, `SELECT `+eventCols+` FROM events WHERE seq IN (`+strings.Join(placeholders, ",")+`) ORDER BY seq ASC`, args...)
}

func (s *Store) ListAllEventsSince(ctx context.Context, sinceSeq int64) ([]Event, error) {
	return listAllEventsSince(ctx, s.rdb, sinceSeq)
}

func listAllEventsSince(ctx context.Context, q queryer, sinceSeq int64) ([]Event, error) {
	return queryEvents(ctx, q, `SELECT `+eventCols+` FROM events WHERE seq > ? ORDER BY seq ASC`, sinceSeq)
}

func queryEvents(ctx context.Context, q queryer, query string, args ...any) ([]Event, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (s *Store) ListWakeDeliveredSince(ctx context.Context, agentID string, sinceSeq int64) (map[int64]bool, error) {
	return listWakeDeliveredSince(ctx, s.rdb, agentID, sinceSeq)
}

func listWakeDeliveredSince(ctx context.Context, q queryer, agentID string, sinceSeq int64) (map[int64]bool, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT event_seq FROM wake_delivered WHERE agent_id = ? AND event_seq > ?`, agentID, sinceSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]bool)
	for rows.Next() {
		var seq int64
		if err := rows.Scan(&seq); err != nil {
			return nil, err
		}
		out[seq] = true
	}
	return out, rows.Err()
}

func (s *Store) RecordWakeDelivered(ctx context.Context, agentID string, seqs []int64) error {
	if len(seqs) == 0 {
		return nil
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO wake_delivered(agent_id, event_seq) VALUES (?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, seq := range seqs {
		if _, err := stmt.ExecContext(ctx, agentID, seq); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) ListInboxEvents(ctx context.Context, agentID string, limit int, ack bool) ([]Event, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	tx, err := s.rdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var ackSeq int64
	if err = tx.QueryRowContext(ctx, `SELECT last_inbox_ack_seq FROM agents WHERE id=?`, agentID).Scan(&ackSeq); err != nil {
		return nil, err
	}
	subs, err := listSubscriptions(ctx, tx, agentID)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT `+eventCols+`
		FROM events e
		WHERE e.seq > ?
		  AND NOT EXISTS (
		      SELECT 1 FROM wake_delivered w WHERE w.agent_id = ? AND w.event_seq = e.seq
		  )
		ORDER BY e.seq ASC`, ackSeq, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var matched []Event
	var maxSeq int64
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		hit := ev.EffectiveTarget == agentID
		if !hit {
			for _, sub := range subs {
				if ev.Seq > sub.CreatedSeq && config.TopicMatch(sub.TopicFilter, ev.Topic) {
					hit = true
					break
				}
			}
		}
		if hit {
			matched = append(matched, ev)
			if ev.Seq > maxSeq {
				maxSeq = ev.Seq
			}
			if len(matched) >= limit {
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if ack && maxSeq > 0 {
		if err := s.UpdateAgentCursors(ctx, agentID, nil, &maxSeq); err != nil {
			return nil, err
		}
	}
	return matched, nil
}

func (s *Store) CountUnreadInbox(ctx context.Context, agentID string) (int, error) {
	evs, err := s.ListInboxEvents(ctx, agentID, 200, false)
	if err != nil {
		return 0, err
	}
	return len(evs), nil
}

// --- Waits ---

func createWait(ctx context.Context, ex sqlExecer, w Wait) error {
	if w.CreatedAt == 0 {
		w.CreatedAt = nowMS()
	}
	if w.Status == "" {
		w.Status = "armed"
	}
	anyJSON, _ := json.Marshal(w.AnyFilters)
	allJSON, _ := json.Marshal(w.AllFilters)
	oblJSON, _ := json.Marshal(w.ObligationIDs)
	// Calling aed_await overwrites any prior armed wait for the same agent.
	if _, err := ex.ExecContext(ctx, `UPDATE waits SET status = 'cancelled' WHERE agent_id = ? AND status = 'armed'`, w.AgentID); err != nil {
		return err
	}
	_, err := ex.ExecContext(ctx, `
		INSERT INTO waits(id, agent_id, armed_at_seq, armed_ttl, any_filters_json, all_filters_json, obligation_ids_json, deadline_ms, status, triggered_by_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		w.ID, w.AgentID, w.ArmedAtSeq, w.ArmedTTL, string(anyJSON), string(allJSON), string(oblJSON),
		nullInt64(w.DeadlineMS), w.Status, nullStr(w.TriggeredBy), w.CreatedAt,
	)
	return err
}

func (s *Store) CreateWait(ctx context.Context, w Wait) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := createWait(ctx, tx, w); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ListArmedWaits(ctx context.Context, agentID string) ([]Wait, error) {
	var rows *sql.Rows
	var err error
	if agentID == "" {
		rows, err = s.rdb.QueryContext(ctx, `
			SELECT id, agent_id, armed_at_seq, armed_ttl, any_filters_json, all_filters_json, obligation_ids_json, deadline_ms, status, triggered_by_json, created_at
			FROM waits WHERE status = 'armed' ORDER BY created_at ASC`)
	} else {
		rows, err = s.rdb.QueryContext(ctx, `
			SELECT id, agent_id, armed_at_seq, armed_ttl, any_filters_json, all_filters_json, obligation_ids_json, deadline_ms, status, triggered_by_json, created_at
			FROM waits WHERE status = 'armed' AND agent_id = ? ORDER BY created_at ASC`, agentID)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Wait
	for rows.Next() {
		var w Wait
		var anyS, allS, oblS, trig sql.NullString
		var dl sql.NullInt64
		if err := rows.Scan(&w.ID, &w.AgentID, &w.ArmedAtSeq, &w.ArmedTTL, &anyS, &allS, &oblS, &dl, &w.Status, &trig, &w.CreatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(anyS.String), &w.AnyFilters)
		_ = json.Unmarshal([]byte(allS.String), &w.AllFilters)
		_ = json.Unmarshal([]byte(oblS.String), &w.ObligationIDs)
		w.DeadlineMS = ptrInt64(dl)
		w.TriggeredBy = trig.String
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *Store) TriggerWait(ctx context.Context, waitID, triggeredByJSON string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err := s.wdb.ExecContext(ctx,
		`UPDATE waits SET status = 'triggered', triggered_by_json = ? WHERE id = ? AND status = 'armed'`,
		triggeredByJSON, waitID)
	return err
}

// ExpireChild owns the live-to-stopped edge. Startup suspension and normal
// shutdown never refund here: restart derives caps from descendant usage.
func (s *Store) ExpireChild(ctx context.Context, id string, now int64) (bool, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var parent string
	var left int
	err = tx.QueryRowContext(ctx, `UPDATE agents SET state='stopped'
 WHERE id=? AND parent_id IS NOT NULL AND state NOT IN ('running','stopped')
 AND (expires_at<=? OR turns_used>=max_turns)
 AND NOT EXISTS(SELECT 1 FROM turns WHERE agent_id=? AND status='running')
 RETURNING parent_id,max_turns-turns_used`, id, now, id).Scan(&parent, &left)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE waits SET status='cancelled' WHERE agent_id=? AND status='armed'`, id); err != nil {
		return false, err
	}
	if left > 0 {
		if err := refundTurns(ctx, tx, parent, left); err != nil {
			return false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// --- Slots (CAS) ---

func ComputeSlotDiff(oldJSON, newJSON string) SlotDiff {
	var oldM, newM map[string]any
	_ = json.Unmarshal([]byte(oldJSON), &oldM)
	_ = json.Unmarshal([]byte(newJSON), &newM)
	var d SlotDiff
	for k, nv := range newM {
		ov, exists := oldM[k]
		if !exists {
			d.Added = append(d.Added, k)
		} else if !reflect.DeepEqual(ov, nv) {
			d.Changed = append(d.Changed, k)
		}
	}
	for k := range oldM {
		if _, exists := newM[k]; !exists {
			d.Removed = append(d.Removed, k)
		}
	}
	sort.Strings(d.Added)
	sort.Strings(d.Changed)
	sort.Strings(d.Removed)
	return d
}

func upsertSlotCAS(ctx context.Context, tx *sql.Tx, key string, expectedVersion int, contentJSON, summary, updatedBy string, turnID *int64) (*Slot, SlotDiff, error) {
	var cur Slot
	var curTurn sql.NullInt64
	err := tx.QueryRowContext(ctx,
		`SELECT key, version, content_json, summary, updated_by, updated_turn_id, updated_at FROM slots WHERE key = ?`, key).
		Scan(&cur.Key, &cur.Version, &cur.ContentJSON, &cur.Summary, &cur.UpdatedBy, &curTurn, &cur.UpdatedAt)
	if err == sql.ErrNoRows {
		if expectedVersion != 0 {
			return nil, SlotDiff{}, ErrCASConflict
		}
		now := nowMS()
		_, err = tx.ExecContext(ctx,
			`INSERT INTO slots(key, version, content_json, summary, updated_by, updated_turn_id, updated_at) VALUES (?, 1, ?, ?, ?, ?, ?)`,
			key, contentJSON, summary, updatedBy, nullInt64(turnID), now)
		if err != nil {
			return nil, SlotDiff{}, err
		}
		diff := ComputeSlotDiff("{}", contentJSON)
		return &Slot{
			Key: key, Version: 1, ContentJSON: contentJSON, Summary: summary,
			UpdatedBy: updatedBy, UpdatedTurnID: turnID, UpdatedAt: now,
		}, diff, nil
	}
	if err != nil {
		return nil, SlotDiff{}, err
	}
	cur.UpdatedTurnID = ptrInt64(curTurn)
	if cur.Version != expectedVersion {
		return &cur, SlotDiff{}, ErrCASConflict
	}

	nextVer := cur.Version + 1
	now := nowMS()
	_, err = tx.ExecContext(ctx,
		`UPDATE slots SET version = ?, content_json = ?, summary = ?, updated_by = ?, updated_turn_id = ?, updated_at = ? WHERE key = ?`,
		nextVer, contentJSON, summary, updatedBy, nullInt64(turnID), now, key)
	if err != nil {
		return nil, SlotDiff{}, err
	}
	diff := ComputeSlotDiff(cur.ContentJSON, contentJSON)
	return &Slot{
		Key: key, Version: nextVer, ContentJSON: contentJSON, Summary: summary,
		UpdatedBy: updatedBy, UpdatedTurnID: turnID, UpdatedAt: now,
	}, diff, nil
}

func (s *Store) UpsertSlotCAS(ctx context.Context, key string, expectedVersion int, contentJSON, summary, updatedBy string, turnID *int64) (*Slot, SlotDiff, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, SlotDiff{}, err
	}
	defer tx.Rollback()
	sl, diff, err := upsertSlotCAS(ctx, tx, key, expectedVersion, contentJSON, summary, updatedBy, turnID)
	if err != nil {
		return sl, diff, err
	}
	if err := tx.Commit(); err != nil {
		return nil, SlotDiff{}, err
	}
	return sl, diff, nil
}

// UpsertSlotCASWithEvent atomically applies the slot CAS and inserts its
// updated event in one transaction. Neither change commits on failure.
func (s *Store) UpsertSlotCASWithEvent(ctx context.Context, key string, expectedVersion int, contentJSON, summary, updatedBy string, turnID *int64, e Event) (*Slot, SlotDiff, *Event, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, SlotDiff{}, nil, err
	}
	defer tx.Rollback()
	sl, diff, err := upsertSlotCAS(ctx, tx, key, expectedVersion, contentJSON, summary, updatedBy, turnID)
	if err != nil {
		return sl, diff, nil, err
	}
	payload, err := json.Marshal(map[string]any{
		"key": sl.Key, "version": sl.Version, "summary": sl.Summary,
		"updated_by": sl.UpdatedBy, "diff": diff,
	})
	if err != nil {
		return nil, SlotDiff{}, nil, err
	}
	e.PayloadJSON = string(payload)
	ev, err := insertFencedEvent(ctx, tx, e, "", "")
	if err != nil {
		return nil, SlotDiff{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, SlotDiff{}, nil, err
	}
	return sl, diff, ev, nil
}

func (s *Store) GetSlot(ctx context.Context, key string) (*Slot, error) {
	var sl Slot
	var turnID sql.NullInt64
	err := s.rdb.QueryRowContext(ctx,
		`SELECT key, version, content_json, summary, updated_by, updated_turn_id, updated_at FROM slots WHERE key = ?`, key).
		Scan(&sl.Key, &sl.Version, &sl.ContentJSON, &sl.Summary, &sl.UpdatedBy, &turnID, &sl.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	sl.UpdatedTurnID = ptrInt64(turnID)
	return &sl, nil
}

func (s *Store) ListSlots(ctx context.Context) ([]Slot, error) {
	rows, err := s.rdb.QueryContext(ctx,
		`SELECT key, version, content_json, summary, updated_by, updated_turn_id, updated_at FROM slots ORDER BY key ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Slot
	for rows.Next() {
		var sl Slot
		var turnID sql.NullInt64
		if err := rows.Scan(&sl.Key, &sl.Version, &sl.ContentJSON, &sl.Summary, &sl.UpdatedBy, &turnID, &sl.UpdatedAt); err != nil {
			return nil, err
		}
		sl.UpdatedTurnID = ptrInt64(turnID)
		out = append(out, sl)
	}
	return out, rows.Err()
}

// --- Obligations ---

func insertObligation(ctx context.Context, ex sqlExecer, o Obligation) error {
	reqClean := 0
	if o.RequireCleanGit {
		reqClean = 1
	}
	if o.SpecJSON == "" {
		o.SpecJSON = "{}"
	}
	if o.Status == "" {
		o.Status = "open"
	}
	_, err := ex.ExecContext(ctx, `
		INSERT INTO obligations(
			id, parent_id, issuer, assignee, title, spec_json,
			require_clean_git, status, result_json, resolved_git_json, created_seq, updated_seq
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		o.ID, nullStr(o.ParentID), o.Issuer, o.Assignee, o.Title, o.SpecJSON,
		reqClean, o.Status, nullStr(o.ResultJSON), marshalAnchor(o.ResolvedGit),
		o.CreatedSeq, o.UpdatedSeq,
	)
	return err
}

func (s *Store) OpenObligation(ctx context.Context, o Obligation) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	return insertObligation(ctx, s.wdb, o)
}

// OpenObligationWithEvents atomically inserts the obligation row and all of its
// events in one transaction. The row records the primary event's real seq.
func (s *Store) OpenObligationWithEvents(ctx context.Context, o Obligation, events []Event) (*Obligation, []*Event, error) {
	if len(events) == 0 {
		return nil, nil, fmt.Errorf("[EINVAL] open obligation requires at least one event")
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	inserted := make([]*Event, 0, len(events))
	for i := range events {
		ev, err := insertFencedEvent(ctx, tx, events[i], "", "")
		if err != nil {
			return nil, nil, err
		}
		inserted = append(inserted, ev)
	}
	o.CreatedSeq = inserted[0].Seq
	o.UpdatedSeq = inserted[0].Seq
	if err := insertObligation(ctx, tx, o); err != nil {
		return nil, nil, err
	}
	obl, err := getObligation(ctx, tx, o.ID)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return obl, inserted, nil
}

func transitionObligation(ctx context.Context, ex sqlExecer, id string, expectedStatus *string, newStatus, resultJSON string, resolvedGit *GitAnchor, updatedSeq int64) (int64, error) {
	res, err := ex.ExecContext(ctx, `
		UPDATE obligations
		SET status = ?, result_json = COALESCE(NULLIF(?, ''), result_json),
		    resolved_git_json = COALESCE(?, resolved_git_json), updated_seq = ?
		WHERE id = ? AND (? IS NULL OR status = ?)`,
		newStatus, resultJSON, marshalAnchor(resolvedGit), updatedSeq, id, expectedStatus, expectedStatus)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) TransitionObligation(ctx context.Context, id, newStatus, resultJSON string, resolvedGit *GitAnchor, updatedSeq int64) (*Obligation, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	n, err := transitionObligation(ctx, s.wdb, id, nil, newStatus, resultJSON, resolvedGit, updatedSeq)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, ErrNotFound
	}
	return getObligation(ctx, s.wdb, id)
}

// TransitionObligationWithEvent atomically guards the status transition in SQL
// and inserts its event in one transaction. The row records the event's real seq.
func (s *Store) TransitionObligationWithEvent(ctx context.Context, id, expectedStatus, newStatus, resultJSON string, resolvedGit *GitAnchor, e Event) (*Obligation, *Event, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	ev, err := insertFencedEvent(ctx, tx, e, "", "")
	if err != nil {
		return nil, nil, err
	}
	n, err := transitionObligation(ctx, tx, id, &expectedStatus, newStatus, resultJSON, resolvedGit, ev.Seq)
	if err != nil {
		return nil, nil, err
	}
	if n == 0 {
		cur, curErr := getObligation(ctx, tx, id)
		if curErr == ErrNotFound {
			return nil, nil, ErrNotFound
		}
		if curErr != nil {
			return nil, nil, curErr
		}
		return nil, nil, fmt.Errorf("[EINVAL] cannot transition obligation %q from stale status %q (current %q)", id, expectedStatus, cur.Status)
	}
	obl, err := getObligation(ctx, tx, id)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, err
	}
	return obl, ev, nil
}

type sqlQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func getObligation(ctx context.Context, q sqlQueryer, id string) (*Obligation, error) {
	row := q.QueryRowContext(ctx, obligationSelect+" WHERE id=?", id)
	o, err := scanObligation(row)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &o, nil
}

func scanObligation(sc interface{ Scan(...any) error }) (Obligation, error) {
	var o Obligation
	var parentID, resJSON, gitJSON sql.NullString
	var reqClean int
	err := sc.Scan(
		&o.ID, &parentID, &o.Issuer, &o.Assignee, &o.Title, &o.SpecJSON,
		&reqClean, &o.Status, &resJSON, &gitJSON, &o.CreatedSeq, &o.UpdatedSeq,
	)
	if err != nil {
		return Obligation{}, err
	}
	o.ParentID = parentID.String
	o.RequireCleanGit = reqClean != 0
	o.ResultJSON = resJSON.String
	o.ResolvedGit = unmarshalAnchor(gitJSON)
	return o, nil
}

func (s *Store) GetObligation(ctx context.Context, id string) (*Obligation, error) {
	return getObligation(ctx, s.rdb, id)
}

const activeStatuses = "('open','claimed')"
const obligationSelect = "SELECT id, parent_id, issuer, assignee, title, spec_json, require_clean_git, status, result_json, resolved_git_json, created_seq, updated_seq FROM obligations"

// Empty party is the status view (open first, then claimed). A kernel
// frame needs both sides of the assignment in creation order.
func (s *Store) ActiveObligations(ctx context.Context, party string) ([]Obligation, error) {
	const q = " WHERE status IN " + activeStatuses
	if party == "" {
		return s.queryObligations(ctx, q+" ORDER BY status DESC,created_seq")
	}
	return s.queryObligations(ctx, q+" AND (issuer=? OR assignee=?) ORDER BY created_seq", party, party)
}

func (s *Store) ListObligations(ctx context.Context, status, assignee string) ([]Obligation, error) {
	var conds []string
	var args []any
	if status != "" {
		conds = append(conds, "status = ?")
		args = append(args, status)
	}
	if assignee != "" {
		conds = append(conds, "assignee = ?")
		args = append(args, assignee)
	}
	suffix := ""
	if len(conds) > 0 {
		suffix = " WHERE " + strings.Join(conds, " AND ")
	}
	return s.queryObligations(ctx, suffix+" ORDER BY created_seq", args...)
}
func (s *Store) queryObligations(ctx context.Context, suffix string, args ...any) ([]Obligation, error) {
	rows, err := s.rdb.QueryContext(ctx, obligationSelect+suffix, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Obligation
	for rows.Next() {
		o, err := scanObligation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// DeadlockCandidates checks live waits and open work in one snapshot. With
// waits elsewhere, only idle local assignees without a wait merit a warning.
func (s *Store) DeadlockCandidates(ctx context.Context) (ids []string, hasWaits bool, total int, err error) {
	rows, err := s.rdb.QueryContext(ctx, `
		WITH waiting AS (
			SELECT w.agent_id FROM waits w JOIN agents a ON a.id=w.agent_id
			WHERE w.status='armed' AND a.state NOT IN ('fault','stopped') AND a.turns_used < a.max_turns
		)
		SELECT o.id, EXISTS(SELECT 1 FROM waiting),
		       COALESCE(a.state='idle',0) AND o.assignee NOT IN (SELECT agent_id FROM waiting)
		FROM obligations o LEFT JOIN agents a ON a.id=o.assignee
		WHERE o.status IN `+activeStatuses+` ORDER BY o.id`)
	if err != nil {
		return nil, false, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var stalled bool
		if err := rows.Scan(&id, &hasWaits, &stalled); err != nil {
			return nil, false, 0, err
		}
		total++
		if !hasWaits || stalled {
			ids = append(ids, id)
		}
	}
	return ids, hasWaits, total, rows.Err()
}

// --- Leases ---

func (s *Store) AcquireLease(ctx context.Context, resource, caller, scope string, boundTurnID *int64, ttlSec int, nowMs int64) (*Lease, bool, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if nowMs == 0 {
		nowMs = nowMS()
	}
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()

	cur, err := readLease(tx.QueryRowContext(ctx, leaseSelect+" WHERE resource = ?", resource))
	exists := err != sql.ErrNoRows
	if exists && err != nil {
		return nil, false, err
	}
	if exists && cur.Holder != "" && cur.Holder != caller {
		if cur.ExpiresAt == nil || *cur.ExpiresAt > nowMs {
			return &cur, false, nil
		}
	}

	nextEpoch := cur.Epoch + 1
	var nextExp *int64
	if ttlSec > 0 {
		v := nowMs + int64(ttlSec)*1000
		nextExp = &v
	}
	if !exists {
		_, err = tx.ExecContext(ctx,
			`INSERT INTO leases(resource, holder, epoch, scope, bound_turn_id, expires_at) VALUES (?, ?, ?, ?, ?, ?)`,
			resource, caller, nextEpoch, scope, nullInt64(boundTurnID), nullInt64(nextExp))
	} else {
		_, err = tx.ExecContext(ctx,
			`UPDATE leases SET holder = ?, epoch = ?, scope = ?, bound_turn_id = ?, expires_at = ? WHERE resource = ?`,
			caller, nextEpoch, scope, nullInt64(boundTurnID), nullInt64(nextExp), resource)
	}
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return &Lease{
		Resource: resource, Holder: caller, Epoch: nextEpoch, Scope: scope,
		BoundTurnID: boundTurnID, ExpiresAt: nextExp,
	}, true, nil
}

func (s *Store) ReleaseLease(ctx context.Context, resource, caller string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	res, err := s.wdb.ExecContext(ctx,
		`UPDATE leases SET holder = NULL, bound_turn_id = NULL, expires_at = NULL WHERE resource = ? AND holder = ?`,
		resource, caller)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	return nil
}

func (s *Store) TransferLease(ctx context.Context, resource, fromHolder, toHolder string) (*Lease, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	l := Lease{Resource: resource, Holder: toHolder}
	err = tx.QueryRowContext(ctx, `UPDATE leases SET holder=?, epoch=epoch+1,
 bound_turn_id=CASE WHEN scope='turn' THEN (SELECT max(id) FROM turns WHERE agent_id=? AND status='running') END
 WHERE resource=? AND holder=? AND (expires_at IS NULL OR expires_at>unixepoch('subsec')*1000)
 RETURNING epoch,scope,bound_turn_id,expires_at`, toHolder, toHolder, resource, fromHolder).Scan(&l.Epoch, &l.Scope, &l.BoundTurnID, &l.ExpiresAt)
	if err == sql.ErrNoRows {
		var exists bool
		if e := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM leases WHERE resource=?)", resource).Scan(&exists); e != nil {
			return nil, e
		}
		if !exists {
			return nil, ErrNotFound
		}
		return nil, ErrStaleLease
	}
	if err != nil {
		return nil, err
	}
	if resource == "role/master" {
		if err := recordMasterPivot(ctx, tx, fromHolder, toHolder, l.Epoch); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &l, nil
}

// Append to the existing timeline under the same writer lock as the lease.
// A pivot between turns N and N+1 applies only to IDs greater than N.
func recordMasterPivot(ctx context.Context, tx *sql.Tx, from, to string, epoch int64) error {
	_, err := tx.ExecContext(ctx, `
 INSERT INTO instance_meta(key,value_json) VALUES('master_pivots',
 json_array(json_object('from',?,'to',?,'epoch',?,'after_turn',(SELECT COALESCE(MAX(id),0) FROM turns))))
 ON CONFLICT(key) DO UPDATE SET value_json=json_insert(value_json,'$[#]',json_extract(excluded.value_json,'$[0]'))`, from, to, epoch)
	return err
}

func (s *Store) ForceSetMaster(ctx context.Context, agentID string) (*Lease, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var prev string
	if err = tx.QueryRowContext(ctx, `SELECT coalesce((SELECT holder FROM leases WHERE resource='role/master'),'')`).Scan(&prev); err != nil {
		return nil, err
	}
	l := Lease{Resource: "role/master", Holder: agentID, Scope: "manual_role"}
	err = tx.QueryRowContext(ctx, `INSERT INTO leases(resource,holder,epoch,scope) VALUES('role/master',?,1,'manual_role')
 ON CONFLICT(resource) DO UPDATE SET holder=excluded.holder,epoch=epoch+1,scope=excluded.scope,bound_turn_id=NULL,expires_at=NULL RETURNING epoch`, agentID).Scan(&l.Epoch)
	if err != nil {
		return nil, err
	}
	if err = recordMasterPivot(ctx, tx, prev, agentID, l.Epoch); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &l, nil
}

const leaseSelect = "SELECT resource,COALESCE(holder,''),epoch,scope,bound_turn_id,expires_at FROM leases"

func readLease(row interface{ Scan(...any) error }) (Lease, error) {
	var l Lease
	err := row.Scan(&l.Resource, &l.Holder, &l.Epoch, &l.Scope, &l.BoundTurnID, &l.ExpiresAt)
	return l, err
}
func (s *Store) GetLease(ctx context.Context, resource string) (*Lease, error) {
	l, err := readLease(s.rdb.QueryRowContext(ctx, leaseSelect+" WHERE resource = ?", resource))
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &l, nil
}

func (s *Store) ListActiveLeases(ctx context.Context, holderFilter string) ([]Lease, error) {
	q := leaseSelect + ` WHERE holder IS NOT NULL`
	var args []any
	if holderFilter != "" {
		q += ` AND holder = ?`
		args = append(args, holderFilter)
	}
	q += ` ORDER BY resource ASC`
	rows, err := s.rdb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return collectLeases(rows)
}

func collectLeases(rows *sql.Rows) ([]Lease, error) {
	defer rows.Close()
	var out []Lease
	for rows.Next() {
		l, err := readLease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (s *Store) ExpireLeases(ctx context.Context, nowMs int64) ([]Lease, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx,
		leaseSelect+` WHERE holder IS NOT NULL AND expires_at IS NOT NULL AND expires_at <= ?`,
		nowMs)
	if err != nil {
		return nil, err
	}
	expired, err := collectLeases(rows)
	if err != nil {
		return nil, err
	}
	if len(expired) > 0 {
		if _, err := tx.ExecContext(ctx,
			`UPDATE leases SET holder = NULL, bound_turn_id = NULL, expires_at = NULL WHERE holder IS NOT NULL AND expires_at IS NOT NULL AND expires_at <= ?`,
			nowMs); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return expired, nil
}

// --- Turns, Transcripts & File Touches ---

// CommitWakeTurn atomically commits wait trigger, wake_delivered rows, cursor advance,
// optional mask reset, and a status='pending' turn row in a single SQLite transaction (P0-3).
func (s *Store) CommitWakeTurn(ctx context.Context, p WakeCommitParams) (*Turn, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// Reserve under the existing writer lock. Concurrent debounce callbacks
	// may have passed the advisory check on the same tick.
	if err := checkTurnLimit(ctx, tx, p.MaxTotalTurns); err != nil {
		return nil, err
	}
	if p.WakeType == "human_prompt" {
		var current bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM leases WHERE resource='role/master' AND holder=?)`, p.AgentID).Scan(&current); err != nil {
			return nil, err
		}
		if !current {
			return nil, ErrStaleLease
		}
	}
	// Changes between evaluation and commit invalidate this candidate.
	// Leave its events and cursor untouched for the next reconciliation.
	if p.ExpectedWatch != nil {
		current, err := readWatch(ctx, tx, p.AgentID)
		if err != nil {
			return nil, err
		}
		if !reflect.DeepEqual(current, *p.ExpectedWatch) {
			return nil, fmt.Errorf("[ESTALE] subscriptions or mask changed for %q", p.AgentID)
		}
	}

	if p.WaitID != "" {
		trigBy := p.TriggeredBy
		if trigBy == "" {
			b, _ := json.Marshal(p.TriggerSeqs)
			trigBy = string(b)
		}
		res, err := tx.ExecContext(ctx, `UPDATE waits SET status='triggered', triggered_by_json=? WHERE id=? AND agent_id=? AND status='armed'`, trigBy, p.WaitID, p.AgentID)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n != 1 {
			return nil, fmt.Errorf("[ESTALE] wait %q not armed for %q", p.WaitID, p.AgentID)
		}
	}
	if len(p.TriggerSeqs) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO wake_delivered(agent_id, event_seq) VALUES (?, ?)`)
		if err != nil {
			return nil, err
		}
		for _, seq := range p.TriggerSeqs {
			if _, err := stmt.ExecContext(ctx, p.AgentID, seq); err != nil {
				stmt.Close()
				return nil, err
			}
		}
		stmt.Close()
	}
	if p.AdvanceWakeSeq > 0 {
		if _, err := tx.ExecContext(ctx,
			`UPDATE agents SET last_wake_eval_seq = MAX(last_wake_eval_seq, ?) WHERE id = ?`,
			p.AdvanceWakeSeq, p.AgentID); err != nil {
			return nil, err
		}
	}
	if p.ResetMask {
		if _, err := tx.ExecContext(ctx, `UPDATE agents SET mask_non_irq = 0 WHERE id = ?`, p.AgentID); err != nil {
			return nil, err
		}
	}

	trigSeqs := p.TriggerSeqs
	if trigSeqs == nil {
		trigSeqs = []int64{}
	}
	trigJSON, _ := json.Marshal(trigSeqs)
	now := nowMS()
	res, err := tx.ExecContext(ctx, `
		INSERT INTO turns(agent_id, trigger_seqs_json, inherited_ttl, status, wake_type, wait_id, human_prompt, git_start_json, started_at)
		SELECT id, ?, ?, 'pending', ?, ?, ?, ?, ? FROM agents
		WHERE id = ? AND state != 'stopped' AND turns_used < max_turns`,
		string(trigJSON), p.InheritedTTL, nullStr(p.WakeType), nullStr(p.WaitID), nullStr(p.HumanPrompt), marshalAnchor(p.GitStart), now, p.AgentID)
	if err != nil {
		return nil, err
	}
	// A live reduction can race evaluation. Roll back the cursor and wait too.
	if n, err := res.RowsAffected(); err != nil {
		return nil, err
	} else if n == 0 {
		return nil, fmt.Errorf("[EQUOTA] agent %q exhausted max_turns", p.AgentID)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Turn{
		ID: id, AgentID: p.AgentID, TriggerSeqs: trigSeqs, InheritedTTL: p.InheritedTTL,
		Status: "pending", WakeType: p.WakeType, WaitID: p.WaitID, HumanPrompt: p.HumanPrompt,
		GitStart: p.GitStart, StartedAt: now,
	}, nil
}

func (s *Store) MarkTurnRunning(ctx context.Context, turnID int64, gitStart *GitAnchor) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	res, err := s.wdb.ExecContext(ctx,
		`UPDATE turns SET status = 'running', git_start_json = COALESCE(?, git_start_json) WHERE id = ? AND status='pending'`,
		marshalAnchor(gitStart), turnID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return fmt.Errorf("[ESTALE] turn %d is not pending", turnID)
	}
	return err
}

func checkTurnLimit(ctx context.Context, q sqlQueryer, limit int) error {
	if limit <= 0 {
		return nil
	}
	var n int
	if err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM turns").Scan(&n); err != nil {
		return err
	}
	if n >= limit {
		return fmt.Errorf("turn refused: instance max_total_turns=%d reached", limit)
	}
	return nil
}

func (s *Store) CheckTurnLimit(ctx context.Context, limit int) error {
	return checkTurnLimit(ctx, s.rdb, limit)
}

func (s *Store) ListPendingTurns(ctx context.Context, agentID string) ([]Turn, error) {
	q := `SELECT ` + turnCols + ` FROM turns WHERE status = 'pending'`
	var args []any
	if agentID != "" {
		q += ` AND agent_id = ?`
		args = append(args, agentID)
	}
	q += ` ORDER BY id ASC`
	return s.queryTurns(ctx, q, args...)
}

// MarkInterruptedRunningTurns marks any turns left in status='running' from a prior crash as interrupted
// and returns the affected agent IDs (with their latest interrupted turn ID) so they receive recovery notice.
func (s *Store) MarkInterruptedRunningTurns(ctx context.Context) (map[string]int64, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT id, agent_id FROM turns WHERE status = 'running' ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	affected := make(map[string]int64)
	for rows.Next() {
		var id int64
		var aid string
		if err := rows.Scan(&id, &aid); err != nil {
			rows.Close()
			return nil, err
		}
		affected[aid] = id
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Old databases can contain completed turns with unreleased leases.
	// Never release an unrelated binding, a TTL lease, or the manual Master.
	if _, err := tx.ExecContext(ctx, `
   UPDATE leases SET holder=NULL, bound_turn_id=NULL, expires_at=NULL
   WHERE scope='turn' AND EXISTS (
       SELECT 1 FROM turns WHERE id=leases.bound_turn_id AND agent_id=leases.holder
       AND status IN ('running','completed','interrupted')
   )`); err != nil {
		return nil, err
	}
	if len(affected) > 0 {
		// A running turn may already have caused external effects. Charge it
		// exactly once, before static limits are rebuilt from descendant usage.
		if _, err := tx.ExecContext(ctx, `UPDATE agents SET turns_used=turns_used+
 (SELECT COUNT(*) FROM turns WHERE agent_id=agents.id AND status='running')
 WHERE id IN (SELECT agent_id FROM turns WHERE status='running')`); err != nil {
			return nil, err
		}
		now := nowMS()
		if _, err := tx.ExecContext(ctx,
			`UPDATE turns SET status = 'interrupted', stop_reason = 'interrupted', ended_at = ? WHERE status = 'running'`, now); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return affected, nil
}

func (s *Store) StartTurn(ctx context.Context, agentID string, triggerSeqs []int64, inheritedTTL int, gitStart *GitAnchor) (*Turn, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if triggerSeqs == nil {
		triggerSeqs = []int64{}
	}
	trigJSON, _ := json.Marshal(triggerSeqs)
	now := nowMS()
	res, err := s.wdb.ExecContext(ctx, `
		INSERT INTO turns(agent_id, trigger_seqs_json, inherited_ttl, status, git_start_json, started_at)
		VALUES (?, ?, ?, 'running', ?, ?)`,
		agentID, string(trigJSON), inheritedTTL, marshalAnchor(gitStart), now)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	return &Turn{
		ID: id, AgentID: agentID, TriggerSeqs: triggerSeqs,
		InheritedTTL: inheritedTTL, Status: "running", GitStart: gitStart, StartedAt: now,
	}, nil
}

// EndTurn settles one running turn. No observer can see completion without
// its charge, context estimate, and release of exactly its own turn leases.
func (s *Store) EndTurn(ctx context.Context, turnID int64, gitEnd *GitAnchor, inTok, cachedTok, outTok int, stopReason string) (string, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var id, state string
	err = tx.QueryRowContext(ctx, `UPDATE turns SET status='completed',git_end_json=?,input_tokens=?,cached_tokens=?,output_tokens=?,stop_reason=?,ended_at=?
 WHERE id=? AND status='running' RETURNING agent_id`, marshalAnchor(gitEnd), inTok, cachedTok, outTok, stopReason, nowMS(), turnID).Scan(&id)
	if err != nil {
		return "", err
	}
	err = tx.QueryRowContext(ctx, `UPDATE agents SET turns_used=turns_used+1,context_tokens_est=?,
 state=CASE WHEN state='running' THEN 'idle' ELSE state END WHERE id=? RETURNING state`, inTok+outTok, id).Scan(&state)
	if err != nil {
		return "", err
	}
	// Transfer to an idle recipient leaves a turn lease unbound until its next turn ends.
	if _, err = tx.ExecContext(ctx, `UPDATE leases SET holder=NULL,bound_turn_id=NULL,expires_at=NULL
 WHERE holder=? AND scope='turn' AND (bound_turn_id=? OR bound_turn_id IS NULL)`, id, turnID); err != nil {
		return "", err
	}
	return state, tx.Commit()
}

func scanTurn(sc interface{ Scan(...any) error }) (Turn, error) {
	var t Turn
	var trigStr string
	var status, wt, wid, hp, gs, ge, sr sql.NullString
	var ended, acked sql.NullInt64
	err := sc.Scan(
		&t.ID, &t.AgentID, &trigStr, &t.InheritedTTL, &status, &wt, &wid, &hp, &gs, &ge,
		&t.InputTokens, &t.CachedTokens, &t.OutputTokens, &sr, &t.StartedAt, &ended, &acked,
	)
	if err != nil {
		return Turn{}, err
	}
	_ = json.Unmarshal([]byte(trigStr), &t.TriggerSeqs)
	t.Status = status.String
	t.WakeType = wt.String
	t.WaitID = wid.String
	t.HumanPrompt = hp.String
	t.GitStart = unmarshalAnchor(gs)
	t.GitEnd = unmarshalAnchor(ge)
	t.StopReason = sr.String
	t.EndedAt = ptrInt64(ended)
	t.AcknowledgedAt = ptrInt64(acked)
	return t, nil
}

const turnCols = `id, agent_id, trigger_seqs_json, inherited_ttl, status, wake_type, wait_id, human_prompt,
	git_start_json, git_end_json, input_tokens, cached_tokens, output_tokens, stop_reason, started_at, ended_at, acknowledged_at`

func (s *Store) ListPendingInterruptedTurns(ctx context.Context) ([]Turn, error) {
	return s.queryTurns(ctx,
		`SELECT `+turnCols+` FROM turns WHERE status = 'interrupted' AND acknowledged_at IS NULL ORDER BY id ASC`)
}

func (s *Store) AcknowledgeInterruptedTurn(ctx context.Context, turnID int64) (*Turn, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	row := s.wdb.QueryRowContext(ctx, `UPDATE turns SET acknowledged_at = ?
		WHERE id = ? AND status = 'interrupted' AND acknowledged_at IS NULL RETURNING `+turnCols, nowMS(), turnID)
	t, err := scanTurn(row)
	if err == sql.ErrNoRows {
		cur, err := s.GetTurn(ctx, turnID)
		if err != nil {
			return nil, err
		}
		if cur.AcknowledgedAt != nil {
			return nil, fmt.Errorf("[ESTALE] turn %d already acknowledged", turnID)
		}
		return nil, fmt.Errorf("[ESTALE] turn %d is not interrupted (status=%s)", turnID, cur.Status)
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func (s *Store) GetTurn(ctx context.Context, turnID int64) (*Turn, error) {
	row := s.rdb.QueryRowContext(ctx, `SELECT `+turnCols+` FROM turns WHERE id = ?`, turnID)
	t, err := scanTurn(row)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func (s *Store) ListTurns(ctx context.Context, agentID string, limit int) ([]Turn, error) {
	return s.listTurns(ctx, agentID, 0, limit)
}

func (s *Store) ListTurnsBefore(ctx context.Context, agentID string, beforeID int64, limit int) ([]Turn, error) {
	return s.listTurns(ctx, agentID, beforeID, limit)
}

func (s *Store) listTurns(ctx context.Context, agentID string, beforeID int64, limit int) ([]Turn, error) {
	if limit <= 0 {
		limit = 50
	}
	conds := []string{}
	args := []any{}
	if agentID != "" {
		conds = append(conds, "agent_id = ?")
		args = append(args, agentID)
	}
	if beforeID > 0 {
		conds = append(conds, "id < ?")
		args = append(args, beforeID)
	}
	q := `SELECT ` + turnCols + ` FROM turns`
	if len(conds) > 0 {
		q += ` WHERE ` + strings.Join(conds, " AND ")
	}
	q += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)
	return s.queryTurns(ctx, q, args...)
}
func (s *Store) queryTurns(ctx context.Context, q string, args ...any) ([]Turn, error) {
	rows, err := s.rdb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Turn
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) LatestTurnID(ctx context.Context) (int64, error) {
	var id int64
	err := s.rdb.QueryRowContext(ctx, "SELECT COALESCE(MAX(id),0) FROM turns").Scan(&id)
	return id, err
}

func (s *Store) ListTurnsSinceID(ctx context.Context, sinceTurnID int64, limit int) ([]Turn, error) {
	if limit <= 0 {
		limit = 200
	}
	return s.queryTurns(ctx, `SELECT `+turnCols+` FROM turns WHERE id > ? ORDER BY id ASC LIMIT ?`, sinceTurnID, limit)
}

func (s *Store) AppendTranscript(ctx context.Context, item TranscriptItem) (int64, error) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if item.CreatedAt == 0 {
		item.CreatedAt = nowMS()
	}
	var exitCode sql.NullInt64
	if item.ExitCode != nil {
		exitCode = sql.NullInt64{Int64: int64(*item.ExitCode), Valid: true}
	}
	res, err := s.wdb.ExecContext(ctx, `
		INSERT INTO transcript_items(turn_id, agent_id, item_seq, kind, tool_name, exit_code, content_text, raw_json, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		item.TurnID, item.AgentID, item.ItemSeq, item.Kind, nullStr(item.ToolName),
		exitCode, item.ContentText, nullStr(item.RawJSON), item.CreatedAt)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func scanTranscript(row interface{ Scan(...any) error }) (TranscriptItem, error) {
	var it TranscriptItem
	var tool, raw sql.NullString
	err := row.Scan(&it.ID, &it.TurnID, &it.AgentID, &it.ItemSeq, &it.Kind, &tool, &it.ExitCode, &it.ContentText, &raw, &it.CreatedAt)
	it.ToolName = tool.String
	it.RawJSON = raw.String
	return it, err
}

func collectTranscript(rows *sql.Rows) ([]TranscriptItem, error) {
	defer rows.Close()
	var items []TranscriptItem
	for rows.Next() {
		it, err := scanTranscript(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, it)
	}
	return items, rows.Err()
}

func (s *Store) GetTranscriptItems(ctx context.Context, turnID int64) ([]TranscriptItem, error) {
	rows, err := s.rdb.QueryContext(ctx, `
		SELECT id, turn_id, agent_id, item_seq, kind, tool_name, exit_code, content_text, raw_json, created_at
		FROM transcript_items WHERE turn_id = ? ORDER BY item_seq ASC, id ASC`, turnID)
	if err != nil {
		return nil, err
	}
	return collectTranscript(rows)
}

func (s *Store) GetTranscriptItemsBefore(ctx context.Context, turnID, beforeID int64, limit int) ([]TranscriptItem, error) {
	if limit <= 0 {
		limit = 50
	}
	q := `SELECT id, turn_id, agent_id, item_seq, kind, tool_name, exit_code, content_text, NULL, created_at
		FROM transcript_items WHERE turn_id = ?`
	args := []any{turnID}
	if beforeID > 0 {
		q += ` AND id < ?`
		args = append(args, beforeID)
	}
	q += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.rdb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return collectTranscript(rows)
}

func (s *Store) GetTranscriptItemByID(ctx context.Context, itemID int64) (*TranscriptItem, error) {
	it, err := scanTranscript(s.rdb.QueryRowContext(ctx, `
 SELECT id, turn_id, agent_id, item_seq, kind, tool_name, exit_code, content_text, raw_json, created_at
 FROM transcript_items WHERE id = ?`, itemID))
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &it, nil
}

func (s *Store) SearchTranscript(ctx context.Context, agentID string, turnID *int64, query string, limit int) ([]TranscriptItem, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	return s.searchTranscript(ctx, agentID, turnID, 0, query, limit)
}

func (s *Store) SearchTranscriptBefore(ctx context.Context, agentID string, turnID *int64, beforeID int64, query string, limit int) ([]TranscriptItem, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 201 {
		limit = 201
	}
	return s.searchTranscript(ctx, agentID, turnID, beforeID, query, limit)
}

func (s *Store) searchTranscript(ctx context.Context, agentID string, turnID *int64, beforeID int64, query string, limit int) ([]TranscriptItem, error) {
	// Safely quote query for FTS5 whenever it contains non-alphanumeric syntax chars or FTS5 boolean operators.
	ftsQuery := quoteFTS5Query(query)
	q := `
		SELECT ti.id, ti.turn_id, ti.agent_id, ti.item_seq, ti.kind, ti.tool_name, ti.exit_code,
		       snippet(transcript_fts, 3, '[', ']', '...', 16), NULL, ti.created_at
		FROM transcript_fts f
		JOIN transcript_items ti ON ti.id = f.rowid
		WHERE transcript_fts MATCH ?`
	args := []any{ftsQuery}
	if agentID != "" && agentID != "*" {
		q += ` AND ti.agent_id = ?`
		args = append(args, agentID)
	}
	if turnID != nil {
		q += ` AND ti.turn_id = ?`
		args = append(args, *turnID)
	}
	if beforeID > 0 {
		q += ` AND ti.id < ?`
		args = append(args, beforeID)
	}
	q += ` ORDER BY ti.id DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.rdb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("fts search: %w", err)
	}
	return collectTranscript(rows)
}

func (s *Store) RecordFileTouch(ctx context.Context, turnID int64, agentID, filePath, op string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err := s.wdb.ExecContext(ctx,
		`INSERT INTO file_touches(turn_id, agent_id, file_path, op, created_at) VALUES (?, ?, ?, ?, ?)`,
		turnID, agentID, filePath, op, nowMS())
	return err
}

func quoteFTS5Query(query string) string {
	needsQuote := false
	for _, r := range query {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == ' ') {
			needsQuote = true
			break
		}
	}
	if !needsQuote {
		for _, tok := range strings.Fields(query) {
			switch strings.ToUpper(tok) {
			case "AND", "OR", "NOT", "NEAR":
				needsQuote = true
			}
		}
	}
	if needsQuote {
		return `"` + strings.ReplaceAll(query, `"`, `""`) + `"`
	}
	return query
}

func (s *Store) QueryFileTouches(ctx context.Context, filePath string, limit int) ([]FileTouch, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.rdb.QueryContext(ctx, `
		SELECT id, turn_id, agent_id, file_path, op, created_at
		FROM file_touches WHERE file_path = ? ORDER BY turn_id DESC, id DESC LIMIT ?`, filePath, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FileTouch
	for rows.Next() {
		var ft FileTouch
		if err := rows.Scan(&ft.ID, &ft.TurnID, &ft.AgentID, &ft.FilePath, &ft.Op, &ft.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, ft)
	}
	return out, rows.Err()
}

// SuspendUnconfiguredAgent retires a previous runtime without touching its
// checkout, obligations or history. Configured budgets are rebuilt on upsert.
func (s *Store) SuspendUnconfiguredAgent(ctx context.Context, id string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	tx, err := s.wdb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range []string{
		"UPDATE agents SET state='stopped', max_turns=turns_used WHERE id=?",
		"UPDATE waits SET status='cancelled' WHERE status='armed' AND agent_id=?",
		"UPDATE leases SET holder=NULL, bound_turn_id=NULL, expires_at=NULL WHERE holder=?",
	} {
		if _, err := tx.ExecContext(ctx, q, id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// CountTurns is for verbose diagnostics only. Quota checks need only COUNT(*).
func (s *Store) CountTurns(ctx context.Context) (total, running int, err error) {
	err = s.rdb.QueryRowContext(ctx, "SELECT COUNT(*), COUNT(*) FILTER (WHERE status='running') FROM turns").Scan(&total, &running)
	return
}
