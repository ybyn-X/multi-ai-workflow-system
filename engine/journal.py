"""Durable API projections. LangGraph owns execution and its checkpoints."""

import json
import sqlite3
from datetime import datetime, timezone


def now():
    return datetime.now(timezone.utc).isoformat()


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


class Journal:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY, workflow TEXT NOT NULL, created TEXT NOT NULL,
                status TEXT NOT NULL, revision TEXT NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS runs_by_workflow ON runs(workflow, created);
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run TEXT NOT NULL, type TEXT NOT NULL, data TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS events_by_run ON events(run, id);
            CREATE TABLE IF NOT EXISTS steps (
                run TEXT NOT NULL, checkpoint TEXT NOT NULL, namespace TEXT NOT NULL,
                node TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY (run, checkpoint, node));
        """)

    def insert(self, run_id, workflow_id, revision, inputs, state, origin=None):
        timestamp = now()
        body = dict(run_id=run_id, workflow_id=workflow_id, status="running", inputs=inputs,
                    state=state, current_node=None, pending_interrupt=None, error=None,
                    created_at=timestamp, updated_at=timestamp,
                    summary=str(next(iter(inputs.values()), workflow_id))[:120])
        if origin:
            body.update(origin)
        with self.db:
            self.db.execute("INSERT INTO runs VALUES (?,?,?,?,?,?)",
                            (run_id, workflow_id, timestamp, "running", revision, encode(body)))
        return body

    def detail(self, run_id):
        row = self.db.execute("SELECT body FROM runs WHERE id=?", (run_id,)).fetchone()
        if not row:
            raise KeyError(f"Unknown run {run_id}")
        return json.loads(row[0])

    def revision(self, run_id):
        return self.db.execute("SELECT revision FROM runs WHERE id=?", (run_id,)).fetchone()[0]

    def list_runs(self, workflow_id=None):
        where = "WHERE workflow=?" if workflow_id else ""
        args = (workflow_id,) if workflow_id else ()
        rows = self.db.execute(f"SELECT body FROM runs {where} ORDER BY created DESC", args)
        keys = ("run_id", "workflow_id", "created_at", "updated_at", "summary", "status")
        bodies = (json.loads(raw) for (raw,) in rows)
        return [{key: body[key] for key in keys} for body in bodies]

    def record(self, run_id, changes=None, event=None, step=None):
        with self.db:
            if changes:
                body = self.detail(run_id)
                body.update(changes, updated_at=now())
                self.db.execute("UPDATE runs SET status=?,body=? WHERE id=?",
                                (body["status"], encode(body), run_id))
            if event:
                kind, payload = event
                payload = {"run_id": run_id, "timestamp": now(), **payload}
                self.db.execute("INSERT INTO events(run,type,data) VALUES (?,?,?)",
                                (run_id, kind, encode(payload)))
            if step:
                self.db.execute("""INSERT INTO steps VALUES (?,?,?,?,?)
                    ON CONFLICT(run,checkpoint,node) DO UPDATE SET body=excluded.body""",
                                (run_id, step["checkpoint_id"], step["namespace"], step["node_id"], encode(step)))

    def events(self, run_id, after):
        rows = self.db.execute("SELECT id,type,data FROM events WHERE run=? AND id>? ORDER BY id LIMIT 256",
                               (run_id, after))
        return [dict(id=i, type=kind, data=json.loads(data)) for i, kind, data in rows]

    def checkpoints(self, run_id):
        self.detail(run_id)
        rows = self.db.execute("SELECT body FROM steps WHERE run=? ORDER BY rowid", (run_id,))
        return [json.loads(raw) for (raw,) in rows]

    def checkpoint(self, run_id, checkpoint_id):
        row = self.db.execute("SELECT body FROM steps WHERE run=? AND checkpoint=?",
                              (run_id, checkpoint_id)).fetchone()
        if row is None:
            raise KeyError("Unknown checkpoint for this run")
        return json.loads(row[0])
