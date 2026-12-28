package store

const schemaSQL = `
CREATE TABLE IF NOT EXISTS instance_meta (
    key         TEXT PRIMARY KEY,
    value_json  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
    id                  TEXT PRIMARY KEY,
    parent_id           TEXT REFERENCES agents(id),
    preset              TEXT NOT NULL,
    host                TEXT NOT NULL DEFAULT 'local',
    worktree_mode       TEXT NOT NULL,
    worktree_path       TEXT NOT NULL,
    git_branch          TEXT,
    acp_session_id      TEXT,
    state               TEXT NOT NULL,
    mask_non_irq        INTEGER NOT NULL DEFAULT 0,
    capabilities_json   TEXT NOT NULL,
    turns_used          INTEGER NOT NULL DEFAULT 0,
    max_turns           INTEGER NOT NULL DEFAULT 200,
    expires_at          INTEGER,
    last_inbox_ack_seq  INTEGER NOT NULL DEFAULT 0,
    last_wake_eval_seq  INTEGER NOT NULL DEFAULT 0,
    context_tokens_est  INTEGER NOT NULL DEFAULT 0,
    created_at          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    topic               TEXT NOT NULL,
    effective_target    TEXT,
    sender              TEXT NOT NULL,
    causation_turn_id   INTEGER,
    causation_seq       INTEGER,
    grounding_ttl       INTEGER NOT NULL,
    fence_epoch         INTEGER,
    reply_to            TEXT,
    git_anchor_json     TEXT,
    payload_json        TEXT NOT NULL,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_topic_seq ON events(topic, seq);

CREATE TABLE IF NOT EXISTS subscriptions (
    agent_id            TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    topic_filter        TEXT NOT NULL,
    wake_since_seq      INTEGER,
    created_seq         INTEGER NOT NULL,
    PRIMARY KEY (agent_id, topic_filter)
);

CREATE TABLE IF NOT EXISTS waits (
    id                  TEXT PRIMARY KEY,
    agent_id            TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    armed_at_seq        INTEGER NOT NULL,
    armed_ttl           INTEGER NOT NULL DEFAULT 0,
    any_filters_json    TEXT,
    all_filters_json    TEXT,
    obligation_ids_json TEXT,
    deadline_ms         INTEGER,
    status              TEXT NOT NULL,
    triggered_by_json   TEXT,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_waits_status_agent ON waits(status, agent_id);

CREATE TABLE IF NOT EXISTS slots (
    key                 TEXT PRIMARY KEY,
    version             INTEGER NOT NULL DEFAULT 1,
    content_json        TEXT NOT NULL,
    summary             TEXT NOT NULL,
    updated_by          TEXT NOT NULL,
    updated_turn_id     INTEGER,
    updated_at          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS obligations (
    id                  TEXT PRIMARY KEY,
    parent_id           TEXT REFERENCES obligations(id),
    issuer              TEXT NOT NULL,
    assignee            TEXT NOT NULL,
    title               TEXT NOT NULL,
    spec_json           TEXT NOT NULL,
    require_clean_git   INTEGER NOT NULL DEFAULT 0,
    status              TEXT NOT NULL,
    result_json         TEXT,
    resolved_git_json   TEXT,
    created_seq         INTEGER NOT NULL,
    updated_seq         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_obligations_status ON obligations(status);

CREATE TABLE IF NOT EXISTS leases (
    resource            TEXT PRIMARY KEY,
    holder              TEXT,
    epoch               INTEGER NOT NULL DEFAULT 0,
    scope               TEXT NOT NULL,
    bound_turn_id       INTEGER,
    expires_at          INTEGER
);

CREATE TABLE IF NOT EXISTS turns (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id            TEXT NOT NULL REFERENCES agents(id),
    trigger_seqs_json   TEXT NOT NULL,
    inherited_ttl       INTEGER NOT NULL,
    status              TEXT NOT NULL DEFAULT 'completed',
    wake_type           TEXT,
    wait_id             TEXT,
    human_prompt        TEXT,
    git_start_json      TEXT,
    git_end_json        TEXT,
    input_tokens        INTEGER DEFAULT 0,
    cached_tokens       INTEGER DEFAULT 0,
    output_tokens       INTEGER DEFAULT 0,
    stop_reason         TEXT,
    started_at          INTEGER NOT NULL,
    ended_at            INTEGER,
    acknowledged_at     INTEGER
);

CREATE TABLE IF NOT EXISTS transcript_items (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id             INTEGER NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    agent_id            TEXT NOT NULL,
    item_seq            INTEGER NOT NULL,
    kind                TEXT NOT NULL,
    tool_name           TEXT,
    exit_code           INTEGER,
    content_text        TEXT NOT NULL,
    raw_json            TEXT,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_transcript_turn ON transcript_items(turn_id, item_seq);

CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
    agent_id UNINDEXED,
    kind UNINDEXED,
    tool_name,
    content_text,
    content='transcript_items',
    content_rowid='id'
);

CREATE TRIGGER IF NOT EXISTS transcript_items_ai AFTER INSERT ON transcript_items BEGIN
    INSERT INTO transcript_fts(rowid, agent_id, kind, tool_name, content_text)
    VALUES (new.id, new.agent_id, new.kind, coalesce(new.tool_name, ''), new.content_text);
END;

CREATE TRIGGER IF NOT EXISTS transcript_items_ad AFTER DELETE ON transcript_items BEGIN
    INSERT INTO transcript_fts(transcript_fts, rowid, agent_id, kind, tool_name, content_text)
    VALUES ('delete', old.id, old.agent_id, old.kind, coalesce(old.tool_name, ''), old.content_text);
END;

CREATE TABLE IF NOT EXISTS file_touches (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id             INTEGER NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    agent_id            TEXT NOT NULL,
    file_path           TEXT NOT NULL,
    op                  TEXT NOT NULL,
    created_at          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_file_touches_path ON file_touches(file_path, turn_id DESC);

CREATE TABLE IF NOT EXISTS wake_delivered (
    agent_id            TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    event_seq           INTEGER NOT NULL,
    PRIMARY KEY (agent_id, event_seq)
);
`
