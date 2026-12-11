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
        self.redactor = None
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
            CREATE TABLE IF NOT EXISTS sessions (
                session_id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL, title TEXT NOT NULL,
                source TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS node_steps (
                run TEXT NOT NULL, checkpoint TEXT NOT NULL, node TEXT NOT NULL,
                step_index INTEGER NOT NULL, body TEXT NOT NULL,
                PRIMARY KEY (run, checkpoint, node, step_index));
        """)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            columns = {row[1] for row in self.db.execute("PRAGMA table_info(runs)")}
            for name, definition in (("session_id", "TEXT"), ("turn_index", "INTEGER NOT NULL DEFAULT 1"),
                                     ("source", "TEXT NOT NULL DEFAULT 'api'")):
                if name not in columns:
                    self.db.execute(f"ALTER TABLE runs ADD COLUMN {name} {definition}")
            self.db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS runs_by_session
                               ON runs(session_id, turn_index)""")

    def insert(self, run_id, workflow_id, revision, inputs, state, origin=None, *, session_id=None, source="api"):
        timestamp = now()
        body = dict(run_id=run_id, workflow_id=workflow_id, status="running", inputs=inputs,
                    state=state, current_node=None, pending_interrupt=None, error=None,
                    created_at=timestamp, updated_at=timestamp,
                    summary=str(next(iter(inputs.values()), workflow_id))[:120],
                    session_id=session_id, turn_index=1, source=source)
        if origin:
            body.update(origin)
        with self.db:
            if session_id:
                self.db.execute("BEGIN IMMEDIATE")
                body["turn_index"] = self.db.execute(
                    "SELECT COALESCE(MAX(turn_index), 0) + 1 FROM runs WHERE session_id=?", (session_id,)
                ).fetchone()[0]
                self.db.execute("UPDATE sessions SET updated_at=? WHERE session_id=?", (timestamp, session_id))
            self.db.execute("""INSERT INTO runs(id,workflow,created,status,revision,body,session_id,turn_index,source)
                               VALUES (?,?,?,?,?,?,?,?,?)""",
                            (run_id, workflow_id, timestamp, "running", revision, encode(body),
                             session_id, body["turn_index"], source))
        return body

    def _evidence(self, raw):
        record = json.loads(raw)
        if self.redactor:
            self.redactor.evidence(record)
        return record

    def _run(self, raw):
        return {"session_id": None, "turn_index": 1, "source": "api", **self._evidence(raw)}

    def detail(self, run_id):
        row = self.db.execute("SELECT body FROM runs WHERE id=?", (run_id,)).fetchone()
        if not row:
            raise KeyError(f"Unknown run {run_id}")
        return self._run(row[0])

    def revision(self, run_id):
        return self.db.execute("SELECT revision FROM runs WHERE id=?", (run_id,)).fetchone()[0]

    def list_runs(self, workflow_id=None, *, limit=-1):
        where = "WHERE workflow=?" if workflow_id else ""
        args = (workflow_id,) if workflow_id else ()
        rows = self.db.execute(f"SELECT body FROM runs {where} ORDER BY created DESC, rowid DESC LIMIT ?",
                               (*args, limit))
        return [self.summary(self._run(raw)) for (raw,) in rows]

    def panorama_runs(self, limit=50):
        rows = self.db.execute("""
            SELECT body FROM runs
            WHERE status IN ('running', 'waiting_approval') OR rowid IN
                (SELECT rowid FROM runs ORDER BY created DESC, rowid DESC LIMIT ?)
            ORDER BY created DESC, rowid DESC
        """, (limit,))
        return [self.summary(self._run(raw)) for (raw,) in rows]

    @staticmethod
    def summary(body):
        keys = ("run_id", "workflow_id", "created_at", "updated_at", "summary", "status",
                "session_id", "turn_index", "source", "current_node", "error")
        return {key: body[key] for key in keys}

    def create_session(self, session_id, workflow_id, title, source):
        timestamp = now()
        with self.db:
            self.db.execute("INSERT INTO sessions VALUES (?,?,?,?,?,?)",
                            (session_id, workflow_id, title, source, timestamp, timestamp))
        return dict(session_id=session_id, workflow_id=workflow_id, title=title)

    def sessions(self, workflow_id=None, *, session_id=None, active=False):
        rows = self.db.execute("""
            SELECT s.session_id, s.workflow_id, s.title, s.source, s.created_at, s.updated_at,
                   (SELECT COUNT(*) FROM runs WHERE session_id=s.session_id),
                   (SELECT status FROM runs WHERE session_id=s.session_id ORDER BY turn_index DESC LIMIT 1),
                   EXISTS(SELECT 1 FROM runs WHERE session_id=s.session_id AND status='failed')
            FROM sessions AS s
            WHERE (? IS NULL OR s.workflow_id=?) AND (? IS NULL OR s.session_id=?)
              AND (NOT ? OR EXISTS(SELECT 1 FROM runs WHERE session_id=s.session_id
                                   AND status IN ('running', 'waiting_approval')))
            ORDER BY s.updated_at DESC, s.rowid DESC
        """, (workflow_id, workflow_id, session_id, session_id, active))
        fields = ("session_id", "workflow_id", "title", "source", "created_at", "updated_at",
                  "turn_count", "latest_status", "has_error")
        sessions = [{**dict(zip(fields, row)), "has_error": bool(row[-1])} for row in rows]
        if self.redactor:
            for session in sessions:
                session["title"] = self.redactor(session["title"])
        return sessions

    def session(self, session_id):
        sessions = self.sessions(session_id=session_id)
        if not sessions:
            raise KeyError(f"Unknown session {session_id}")
        return sessions[0]

    def turns(self, session_id, *, completed_only=False):
        rows = self.db.execute("""SELECT body FROM runs WHERE session_id=? AND (NOT ? OR status='completed')
                                  ORDER BY turn_index""", (session_id, completed_only))
        return [self._run(raw) for (raw,) in rows]

    def record(self, run_id, changes=None, event=None, step=None, trace=None):
        with self.db:
            if changes:
                body = self.detail(run_id)
                body.update(changes, updated_at=now())
                self.db.execute("UPDATE runs SET status=?,body=? WHERE id=?",
                                (body["status"], encode(body), run_id))
                self.db.execute("UPDATE sessions SET updated_at=? WHERE session_id=?",
                                (body["updated_at"], body["session_id"]))
            if event:
                kind, payload = event
                payload = {"run_id": run_id, "timestamp": now(), **payload}
                self.db.execute("INSERT INTO events(run,type,data) VALUES (?,?,?)",
                                (run_id, kind, encode(payload)))
            if step:
                self.db.execute("""INSERT INTO steps VALUES (?,?,?,?,?)
                    ON CONFLICT(run,checkpoint,node) DO UPDATE SET body=excluded.body""",
                                (run_id, step["checkpoint_id"], step["namespace"], step["node_id"], encode(step)))
            if trace:
                self.db.execute("INSERT INTO node_steps VALUES (?,?,?,?,?)",
                                (run_id, trace["checkpoint_id"], trace["node_id"], trace["step_index"], encode(trace)))

    def events(self, run_id, after):
        where = "AND run=?" if run_id is not None else ""
        args = (after,) if run_id is None else (after, run_id)
        rows = self.db.execute(f"SELECT id,type,data FROM events WHERE id>? {where} ORDER BY id LIMIT 256", args)
        return [dict(id=i, type=kind, data=self._evidence(data)) for i, kind, data in rows]

    def legacy_tokens(self, run_id):
        """Reassemble v1 token boundaries before applying today's credential mask.

        V1 did not emit run_started or redact streamed fragments. Start at the
        first token even for an SSE reconnect in the middle of a credential.
        """
        if not self.redactor or not self.redactor.secrets or self.db.execute(
            "SELECT 1 FROM events WHERE run=? AND type='run_started' LIMIT 1", (run_id,)
        ).fetchone():
            return {}
        tokens, streams, last_ids = {}, {}, {}
        for event_id, raw in self.db.execute(
            "SELECT id,data FROM events WHERE run=? AND type='node_token' ORDER BY id", (run_id,)
        ):
            payload = json.loads(raw)
            key = payload.get("namespace"), payload.get("node_id")
            if key not in streams:
                pieces = []
                streams[key] = self.redactor.tokens(pieces.append), pieces
            feed, pieces = streams[key]
            feed(payload["token"])
            tokens[event_id] = "".join(pieces)
            pieces.clear()
            last_ids[key] = event_id
        for key, (feed, pieces) in streams.items():
            feed(final=True)
            tokens[last_ids[key]] += "".join(pieces)
        return tokens

    def event_cursor(self):
        return self.db.execute("SELECT COALESCE(MAX(id),0) FROM events").fetchone()[0]

    def traces(self, run_id, checkpoint_id, node_id):
        rows = self.db.execute("""SELECT body FROM node_steps WHERE run=? AND checkpoint=? AND node=?
                                  ORDER BY step_index""", (run_id, checkpoint_id, node_id))
        return [self._evidence(raw) for (raw,) in rows]

    def checkpoints(self, run_id):
        self.detail(run_id)
        rows = self.db.execute("SELECT body FROM steps WHERE run=? ORDER BY rowid", (run_id,))
        return [self._evidence(raw) for (raw,) in rows]

    def checkpoint(self, run_id, checkpoint_id, node_id=None):
        row = self.db.execute("""SELECT body FROM steps WHERE run=? AND checkpoint=? AND (? IS NULL OR node=?)
                                 ORDER BY rowid""", (run_id, checkpoint_id, node_id, node_id)).fetchone()
        if row is None:
            raise KeyError("Unknown checkpoint for this run")
        return self._evidence(row[0])
