-- AED trajectory/monitoring queries. Offline, read-only snapshots of the SQLite
-- store; no payload_json is selected, nothing is written, and no service runs.
-- Run with: sqlite3 -readonly <db> < docs/trajectory.sql
-- Token fields are provider-reported usage, not cost estimates; zero defaults
-- cannot distinguish missing telemetry from a reported zero, so NULL = unknown.

-- 1) Per-agent turn counts and reported token fields, separate, never summed
-- into cost. Only completed turns feed token sums; NULL means unknown/missing
-- and completed_without_reported_tokens marks all-zero completed turns.
WITH t0 AS (
  SELECT t.*, CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END AS done,
         CASE WHEN t.status = 'completed' AND
              (COALESCE(t.input_tokens, 0) <> 0 OR COALESCE(t.cached_tokens, 0) <> 0 OR
               COALESCE(t.output_tokens, 0) <> 0) THEN 1 ELSE 0 END AS reported
  FROM turns t
)
SELECT a.id AS agent_id, COUNT(t.id) AS turns,
       COALESCE(SUM(t.done), 0) AS completed,
       COALESCE(SUM(t.status = 'interrupted'), 0) AS interrupted,
       COALESCE(SUM(t.status = 'pending'), 0) AS pending,
       COALESCE(SUM(t.status = 'running'), 0) AS running,
       COALESCE(SUM(t.reported), 0) AS completed_with_reported_tokens,
       COALESCE(SUM(t.done), 0) - COALESCE(SUM(t.reported), 0) AS completed_without_reported_tokens,
       NULLIF(SUM(CASE WHEN t.status = 'completed' THEN COALESCE(t.input_tokens, 0) ELSE 0 END), 0) AS input_tokens,
       NULLIF(SUM(CASE WHEN t.status = 'completed' THEN COALESCE(t.cached_tokens, 0) ELSE 0 END), 0) AS cached_tokens,
       NULLIF(SUM(CASE WHEN t.status = 'completed' THEN COALESCE(t.output_tokens, 0) ELSE 0 END), 0) AS output_tokens
FROM agents a LEFT JOIN t0 t ON t.agent_id = a.id
GROUP BY a.id ORDER BY a.id;

-- 2) Immediate causal fan-out: distinct child turns directly triggered by each
-- turn's emitted events, via child trigger_seqs_json -> events.causation_turn_id,
-- or causation_seq falling back to the turn whose trigger_seqs_json contains it.
-- Counts each child once despite multi-event/duplicate triggers; one hop only,
-- not a recursive graph or transitive amplification.
WITH links AS (
  SELECT DISTINCT t.id AS child_turn_id,
         COALESCE(e.causation_turn_id,
                  (SELECT p.id FROM turns p
                   CROSS JOIN json_each(p.trigger_seqs_json) jp
                   WHERE e.causation_seq IS NOT NULL AND jp.value = e.causation_seq
                   ORDER BY p.id LIMIT 1)) AS parent_turn_id
  FROM turns t
  CROSS JOIN json_each(t.trigger_seqs_json) jt
  JOIN events e ON e.seq = jt.value
)
SELECT p.id AS parent_turn_id, p.agent_id,
       COUNT(DISTINCT l.child_turn_id) AS immediate_child_turns
FROM turns p LEFT JOIN links l ON l.parent_turn_id = p.id
GROUP BY p.id, p.agent_id ORDER BY p.id;

-- 3) Main database page bytes (page_count * page_size); excludes WAL/SHM files,
-- freelist granularity and filesystem allocation slack.
SELECT (SELECT * FROM pragma_page_count()) AS page_count,
       (SELECT * FROM pragma_page_size()) AS page_size,
       (SELECT * FROM pragma_page_count()) * (SELECT * FROM pragma_page_size()) AS db_page_bytes,
       (SELECT COALESCE(MAX(seq), 0) FROM events) AS max_event_seq;

-- 4) Sequence lag from latest event to each agent's wake eval cursor
-- (last_wake_eval_seq), NOT inbox unread count. Masked/stalled agents can retain
-- large lag; stale cursors below max_event_seq clamp to 0.
SELECT a.id AS agent_id, a.last_wake_eval_seq,
       (SELECT COALESCE(MAX(seq), 0) FROM events) AS max_event_seq,
       MAX(0, (SELECT COALESCE(MAX(seq), 0) FROM events) - a.last_wake_eval_seq) AS seq_lag,
       a.mask_non_irq
FROM agents a ORDER BY a.id;
