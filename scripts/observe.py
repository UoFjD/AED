#!/usr/bin/env python3
"""Inspect one AED workspace locally. No daemon, credentials or writes required."""
import argparse
import json
from pathlib import Path
import sqlite3


def show(db, section, sql, args=()):
    print(f"[{section}]")
    for row in db.execute(sql, args):
        print(json.dumps(dict(row), ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path, help="resolved instance.workspace directory")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--turn", type=int, help="one turn and its evidence IDs, without bodies")
    mode.add_argument("--summary", action="store_true", help="run docs/trajectory.sql on this instance")
    args = parser.parse_args()
    path = (args.workspace / ".aed/state.db").resolve()
    if not path.is_file():
        parser.error(f"missing {path} (check instance.workspace)")
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("BEGIN")
    if args.summary:
        script = Path(__file__).resolve().parents[1] / "docs/trajectory.sql"
        sections = iter(["usage", "direct fan-out", "database pages", "wake cursor lag"])
        query = ""
        for line in script.read_text().splitlines(True):
            query += line
            if sqlite3.complete_statement(query):
                show(db, next(sections, "summary"), query)
                query = ""
    elif args.turn is not None:
        turn = (args.turn,)
        show(db, "turn", """SELECT id, agent_id, status, wake_type, trigger_seqs_json,
             started_at, ended_at, stop_reason, input_tokens, cached_tokens, output_tokens
             FROM turns WHERE id=?""", turn)
        # Some adapters use the full shell command as the tool title.
        show(db, "items", """SELECT i.id, item_seq, kind, exit_code,
             i.created_at - t.started_at AS recorded_after_ms,
             CASE WHEN tool_name IS NOT NULL THEN dense_rank() OVER (ORDER BY tool_name)
             END AS tool_group,
             length(CAST(content_text AS BLOB)) AS text_bytes FROM transcript_items i
             JOIN turns t ON t.id=i.turn_id WHERE i.turn_id=? ORDER BY item_seq, i.id""", turn)
        show(db, "emitted", """SELECT seq, topic, grounding_ttl, created_at FROM events
             WHERE causation_turn_id=? ORDER BY seq""", turn)
    else:
        show(db, "recent turns", """SELECT id, agent_id, status, wake_type, stop_reason,
             started_at, ended_at, (SELECT count(*) FROM transcript_items
             WHERE turn_id=turns.id AND kind='tool_call') AS calls
             FROM turns ORDER BY id DESC LIMIT 12""")
        show(db, "recent obligations", """SELECT id, issuer, assignee, status, created_seq,
             updated_seq FROM obligations ORDER BY updated_seq DESC LIMIT 12""")
        show(db, "recent events", """SELECT seq, topic, sender, causation_turn_id,
             grounding_ttl, created_at FROM events ORDER BY seq DESC LIMIT 20""")
    db.close()


if __name__ == "__main__":
    main()
