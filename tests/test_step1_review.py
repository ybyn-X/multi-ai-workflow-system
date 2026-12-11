import asyncio
import json
import sqlite3
import subprocess
import sys

import pytest

from engine.pi_node import _capture, _DIFF_LIMIT, _ProcessTimeout, run_pi
from engine.registry import Registry
from engine.runner import open_runner
from engine.schemas import NodeDef, ReplayRequest, ResumeRequest, SessionCreate


@pytest.mark.parametrize("parent_exits", [False, True])
async def test_timeout_stops_descendant_with_inherited_pipes(tmp_path, parent_exits):
    child = """
from pathlib import Path
import time
print("ready", flush=True)
for _ in range(350):
    if Path("continue").exists():
        break
    time.sleep(.01)
Path("survived").touch()
"""
    parent = """
import subprocess, sys, time
subprocess.Popen([sys.executable, "-c", sys.argv[1]], stdout=sys.stdout, stderr=sys.stderr)
if sys.argv[2] == "wait":
    time.sleep(10)
"""
    with pytest.raises(_ProcessTimeout) as timeout:
        await asyncio.wait_for(_capture([sys.executable, "-c", parent, child, "exit" if parent_exits else "wait"],
                                        tmp_path, 1), 3)
    assert b"ready" in timeout.value.stdout
    (tmp_path / "continue").touch()
    await asyncio.sleep(.2)
    assert not (tmp_path / "survived").exists()


async def test_pi_approval_diff_compares_scoped_worktree_snapshots(project, tmp_path, monkeypatch):
    monkeypatch.setenv("WORKFLOW_MOCK_LLM", "0")
    monkeypatch.setenv("WORKFLOW_MOCK_PI", "0")
    root = tmp_path / "repo"
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    workspace = root / "nested"
    workspace.mkdir()
    edited = workspace / "edited.txt"
    edited.write_text("initial\n", encoding="utf-8")
    (workspace / "removed.txt").write_text("remove this\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "--", "nested"], check=True)
    subprocess.run(["git", "-C", str(root), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                    "-c", "commit.gpgSign=false", "commit", "-qm", "initial"], check=True)
    edited.write_text("staged\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "--", "nested/edited.txt"], check=True)
    index_before = (root / ".git/index").read_bytes()
    edited.write_text("user baseline\n", encoding="utf-8")
    (root / "outside.txt").write_text("private outside", encoding="utf-8")
    (workspace / "unrelated").write_text("existing untracked", encoding="utf-8")
    (workspace / "was-untracked").write_text("also original", encoding="utf-8")

    stub = tmp_path / "pi.py"
    stub.write_text("""
from pathlib import Path
Path("edited.txt").write_text("Pi revision\\n", encoding="utf-8")
Path("added.txt").write_text("new\\n", encoding="utf-8")
Path("removed.txt").unlink()
Path("was-untracked").unlink()
Path("zz-large.txt").write_text("large patch line\\n" * 100000, encoding="utf-8")
""", encoding="utf-8")
    monkeypatch.setattr("engine.pi_node._command", lambda _: [sys.executable, str(stub)])
    node = NodeDef(id="pi", type="pi", input_template="task", output_key="result")
    result = await run_pi(Registry.load(project), node, "update", workspace, lambda _: None)
    assert set(result["changed_files"]) == {"added.txt", "edited.txt", "removed.txt", "was-untracked", "zz-large.txt"}
    diff = result["git_diff"]
    assert len(diff.encode("utf-8")) == _DIFF_LIMIT
    assert "-user baseline" in diff and "+Pi revision" in diff
    assert "-remove this" in diff and "-also original" in diff
    assert "outside" not in diff and "unrelated" not in diff and "-initial" not in diff
    assert (root / ".git/index").read_bytes() == index_before


async def test_capture_caps_both_pipes_while_draining_child(tmp_path):
    script = "import os; os.write(1, b'a' * 2000000); os.write(2, b'b' * 2000000)"
    code, stdout, stderr = await _capture([sys.executable, "-c", script], tmp_path, 10, stdout_limit=1024)
    assert code == 0 and stdout == b"a" * 1024 and stderr == b"b" * 1024


async def test_replay_is_a_new_turn_in_original_session(runner):
    sid = runner.create_session(SessionCreate(workflow_id="data_agent", source="web"))["session_id"]
    first = await runner.create("data_agent", {"user_query": "订单数"}, sid)
    rid = first["run_id"]
    await runner.wait(rid)
    checkpoint = next(s for s in runner.checkpoints(rid) if s["node_id"] == "sql_executor")
    await runner.resume(rid, ResumeRequest(action="reject"))
    assert (await runner.wait(rid))["status"] == "rejected"
    replay = await runner.replay(rid, ReplayRequest(checkpoint_id=checkpoint["checkpoint_id"]))
    assert (replay["session_id"], replay["turn_index"], replay["source_run_id"]) == (sid, 2, rid)
    replay_id = replay["run_id"]
    await runner.wait(replay_id)
    await runner.resume(replay_id, ResumeRequest(action="approve"))
    done = await runner.wait(replay_id)
    assert done["status"] == "completed"
    assert [turn["run_id"] for turn in runner.session(sid)["turns"]] == [rid, replay_id]
    third = await runner.create("data_agent", {"user_query": "按月拆分"}, sid)
    state = (await runner.wait(third["run_id"]))["state"]
    assert state["history"] == [{"turn": 2, "inputs": {"user_query": "订单数"}, "output": done["output"]}]


async def test_panorama_keeps_all_active_runs_plus_latest_fifty(runner):
    journal = runner.journal
    for index in range(55):
        rid = str(index)
        journal.insert(rid, "data_agent", runner.current.revision, {}, {})
        status = {0: "waiting_approval", 1: "running", 54: "running"}.get(index, "completed")
        journal.record(rid, {"status": status})
    stream = runner.panorama()
    rows = (await anext(stream))["data"]["runs"]
    await stream.aclose()
    assert [row["run_id"] for row in rows] == [str(i) for i in [*range(54, 4, -1), 1, 0]]


async def test_legacy_evidence_masked_on_every_read(project, tmp_path, monkeypatch):
    secret = "legacy-synthetic-secret"
    monkeypatch.setenv("DEFAULT_LLM_API_KEY", secret)
    location = tmp_path / "history"
    location.mkdir()
    db = sqlite3.connect(location / "runs.db")
    try:
        db.executescript("""
            CREATE TABLE runs(id TEXT PRIMARY KEY, workflow TEXT, created TEXT, status TEXT, revision TEXT, body TEXT);
            CREATE TABLE steps(run TEXT, checkpoint TEXT, namespace TEXT, node TEXT, body TEXT,
                               PRIMARY KEY (run, checkpoint, node));
            CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT, run TEXT, type TEXT, data TEXT);
        """)
        raw = dict(run_id="old", workflow_id="data_agent", status="failed", created_at="1970", updated_at="1970",
                   summary=secret, current_node="intent_parser", error=secret, state={"note": secret},
                   inputs={"user_query": secret}, pending_interrupt=None)
        step = dict(node_id="intent_parser", workflow_id="data_agent", namespace="", checkpoint_id="cp",
                    status="failed", error=secret, input_snapshot={"note": secret}, output_snapshot={})
        with db:
            db.execute("INSERT INTO runs VALUES(?,?,?,?,?,?)",
                       ("old", "data_agent", "1970", "failed", "v1", json.dumps(raw)))
            db.execute("INSERT INTO steps VALUES(?,?,?,?,?)", ("old", "cp", "", "intent_parser", json.dumps(step)))
            for token in ["prefix legacy-", "synthetic-", "secret suffix"]:
                db.execute("INSERT INTO events(run,type,data) VALUES('old','node_token',?)",
                           (json.dumps({"node_id": "intent_parser", "token": token}),))
            db.execute("INSERT INTO events(run,type,data) VALUES('old','node_error',?)", (json.dumps({"error": secret}),))
    finally:
        db.close()

    async with open_runner(project, location) as runner:
        events = [event async for event in runner.events("old")]
        tokens = [event["data"]["token"] for event in events if event["type"] == "node_token"]
        assert "".join(tokens) == "prefix [REDACTED] suffix"
        resumed = [event async for event in runner.events("old", events[0]["id"])]
        assert resumed == events[1:]
        stream = runner.panorama()
        panorama = (await anext(stream))["data"]
        await stream.aclose()
        diagnostics = runner.diagnostics("old", "cp")
        evidence = [runner.detail("old"), runner.list_runs(), runner.checkpoints("old"), diagnostics, panorama, events]
        assert all(secret not in json.dumps(item) for item in evidence)
        assert diagnostics["root_cause"]["human_reason"] == "[REDACTED]"
