import asyncio
import json
import sqlite3
import subprocess
import sys
from shutil import copytree

import pytest
from fastapi.testclient import TestClient
from langchain_core.messages import AIMessageChunk, ToolMessage
from langgraph.types import interrupt

from engine.diagnostics import Redactor
from engine.journal import Journal
from engine.models import MockChatModel
from engine.pi_node import PiExitError, run_pi
from engine.registry import Registry
from engine.runner import open_runner
from engine.schemas import NodeDef, ResumeRequest, SessionCreate
from engine.server import create_app


def test_legacy_journal_migration_preserves_old_runs(tmp_path):
    path = tmp_path / "runs.db"
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE runs (id TEXT PRIMARY KEY, workflow TEXT NOT NULL, created TEXT NOT NULL,
                                         status TEXT NOT NULL, revision TEXT NOT NULL, body TEXT NOT NULL)""")
        old = dict(run_id="legacy", workflow_id="data_agent", created_at="1970", updated_at="1970",
                   status="completed", summary="example", current_node=None, error=None)
        db.execute("INSERT INTO runs VALUES (?,?,?,?,?,?)", ("legacy", "data_agent", "1970", "completed", "v1", json.dumps(old)))
    for _ in range(2):
        journal = Journal(path)
        try:
            assert journal.detail("legacy") == {**old, "source": "api", "turn_index": 1, "session_id": None}
            assert journal.list_runs() == [journal.detail("legacy")]
        finally:
            journal.db.close()


def test_session_history_api_includes_only_completed_turns(project, tmp_path, monkeypatch):
    respond = MockChatModel.respond

    def respond_or_fail(self, state, node_id, prompt, output_format):
        if state.get("user_query") == "failed":
            raise RuntimeError("failed test turn")
        return respond(self, state, node_id, prompt, output_format)

    monkeypatch.setattr(MockChatModel, "respond", respond_or_fail)
    with TestClient(create_app(project, tmp_path / "runtime")) as client:
        assert client.post("/api/sessions", json={"workflow_id": "absent"}).status_code == 404
        session = client.post("/api/sessions", json={"workflow_id": "data_agent", "title": "追问", "source": "web"})
        assert session.status_code == 201
        session_id = session.json()["session_id"]
        assert client.get(f"/api/sessions/{session_id}").json()["turns"] == []
        client.post("/api/sessions", json={"workflow_id": "executive_brief"})
        assert client.post("/api/runs", json={"workflow_id": "executive_brief", "session_id": session_id,
                                             "inputs": {"user_query": "other"}}).status_code == 409

        def turn(query):
            response = client.post("/api/runs", json={"workflow_id": "data_agent", "inputs": {"user_query": query},
                                                      "session_id": session_id})
            assert response.status_code == 201 and response.json()["source"] == "web"
            url = f"/api/runs/{response.json()['run_id']}"
            assert client.get(f"{url}/stream").status_code == 200
            return url

        first = turn("统计订单数")
        assert client.post(f"{first}/resume", json={"action": "approve"}).status_code == 202
        client.get(f"{first}/stream")
        report = client.get(first).json()["output"]
        assert "数据分析报告" in report
        assert client.get(turn("failed")).json()["status"] == "failed"
        rejected = turn("不要执行")
        client.post(f"{rejected}/resume", json={"action": "reject"})
        client.get(f"{rejected}/stream")
        follow_up = turn("再按月份拆开")
        expected = [{"turn": 1, "inputs": {"user_query": "统计订单数"}, "output": report}]
        assert client.get(follow_up).json()["state"]["history"] == expected
        step = client.get(f"{follow_up}/checkpoints").json()[0]
        assert step["node_id"] == "intent_parser"
        diagnostic = client.get(f"{follow_up}/nodes/{step['checkpoint_id']}/diagnostics").json()
        assert repr(expected) in diagnostic["steps"][0]["messages"][1]["content"]

        detail = client.get(f"/api/sessions/{session_id}").json()
        assert [run["turn_index"] for run in detail["turns"]] == [1, 2, 3, 4]
        assert [run["status"] for run in detail["turns"]] == ["completed", "failed", "rejected", "waiting_approval"]
        filtered = client.get("/api/sessions?workflow_id=data_agent").json()
        assert len(filtered) == 1
        assert filtered[0]["turn_count"] == 4 and filtered[0]["has_error"]
        assert filtered[0]["latest_status"] == "waiting_approval"


def test_whitebox_tool_recovery_redaction_and_429_diagnostics(project, tmp_path, monkeypatch):
    root = tmp_path / "catalog"
    for directory in ("config", "shared", "workflows"):
        copytree(project / directory, root / directory)
    workflow = root / "workflows/data_agent/workflow.yaml"
    workflow.write_text(workflow.read_text(encoding="utf-8").replace(
        "    model: default\n", "    model: default\n    tools: [execute_readonly_sql]\n", 1), encoding="utf-8")
    api_key, password = "secret-model-key-526", "unique/password!"
    monkeypatch.setenv("WORKFLOW_MOCK_LLM", "0")
    monkeypatch.setenv("DEFAULT_LLM_API_KEY", api_key)
    with (root / "config/datasources.yaml").open("a", encoding="utf-8") as handle:
        handle.write("\n  unused:\n    type: postgresql\n    url: postgresql://user:unique%2fpassword%21@localhost/db\n")

    class RateLimitError(Exception):
        status_code = 429

    class LocalModel:
        def __init__(self, **kwargs):
            self.calls = 0

        def bind_tools(self, tools):
            return self

        async def astream(self, messages):
            self.calls += 1
            if self.calls == 3:
                assert isinstance(messages[-1], ToolMessage) and password in messages[-1].content
                raise RateLimitError(f"429 {api_key}")
            if self.calls == 2:
                assert "只读 SELECT" in messages[-1].content
            sql = "DELETE FROM orders" if self.calls == 1 else f"SELECT '{password}' AS value"
            yield AIMessageChunk(content="", tool_calls=[{
                "id": f"tool-{self.calls}", "name": "execute_readonly_sql",
                "args": {"datasource": "sample_ecommerce", "sql": sql},
            }])

    monkeypatch.setattr("engine.models.ChatOpenAI", LocalModel)
    with TestClient(create_app(root, tmp_path / "runtime")) as client:
        run_id = client.post("/api/runs", json={"workflow_id": "data_agent", "inputs": {
            "user_query": f"question {api_key} unique%2fpassword%21"}}).json()["run_id"]
        run_url = f"/api/runs/{run_id}"
        stream = client.get(f"{run_url}/stream").text
        assert stream.count("event: tool_call") == 4
        assert '"phase":"start"' in stream and '"phase":"end"' in stream
        checkpoint = client.get(f"{run_url}/checkpoints").json()[0]
        assert checkpoint["status"] == "failed"
        response = client.get(f"{run_url}/nodes/{checkpoint['checkpoint_id']}/diagnostics")
        result = response.json()
        assert response.status_code == 200 and result["workflow_healthy"]
        assert {unit: info["status"] for unit, info in result["units"].items()} == {
            "prompt": "healthy", "tools": "failed", "middleware": "healthy", "model": "failed"}
        assert result["root_cause"]["category"] == "model_provider"
        assert result["root_cause"]["upstream_status"] == 429
        first, second, third = result["steps"]
        assert [step["step_index"] for step in (first, second, third)] == [1, 2, 3]
        assert first["tools_schema"][0]["function"]["name"] == "execute_readonly_sql"
        assert "只读 SELECT" in first["tool_results"][0]["error"]
        assert json.loads(second["tool_results"][0]["result"]) == [{"value": "[REDACTED]"}]
        assert third["status"] == "error" and third["error_type"] == "RateLimitError"
        assert third["messages"][-1]["role"] == "tool"
        assert third["execution_ms"] >= 0 and first["queue_ms"] >= 0
        assert client.get(f"{run_url}/nodes/missing/diagnostics").status_code == 404
        for secret in (api_key, password, "unique%2fpassword%21"):
            for representation in (stream, response.text, client.get(run_url).text, json.dumps(checkpoint)):
                assert secret not in representation
    with sqlite3.connect(tmp_path / "runtime/runs.db") as db:
        for table in ("runs", "events", "steps", "node_steps"):
            assert api_key not in str(db.execute(f"SELECT * FROM {table}").fetchall())


def test_redacts_a_secret_split_across_tokens(project, monkeypatch):
    monkeypatch.setenv("DEFAULT_LLM_API_KEY", "split-secret-123")
    redactor = Redactor(Registry.load(project))
    tokens = []
    push = redactor.tokens(tokens.append)
    for token in ("answer split-", "secret", "-123 tail"):
        push(token)
    push(final=True)
    assert "".join(tokens) == "answer [REDACTED] tail"


async def test_retry_stays_on_checkpoint_and_never_retries_interrupt(project, tmp_path):
    root = tmp_path / "catalog"
    for directory in ("config", "shared", "workflows"):
        copytree(project / directory, root / directory)
    directory = root / "workflows/retry_example"
    directory.mkdir()
    (directory / "workflow.yaml").write_text("""
id: retry_example
name: Retry example
output_field: answer
input_fields: []
state: {answer: {type: str}}
entry_point: transient
nodes:
  - id: transient
    type: python
    handler: local.run
    retry: {max_attempts: 3, backoff_s: 0.01}
edges: [{from: transient, to: __end__}]
""", encoding="utf-8")
    (directory / "nodes.py").write_text("""
calls = 0

async def run(state, ctx):
    global calls
    calls += 1
    if calls < 3:
        raise TimeoutError('temporary')
    return {'answer': f'attempt {calls}'}

""", encoding="utf-8")
    async with open_runner(root, tmp_path / "runtime") as runner:
        run = await runner.create("retry_example", {})
        run_id = run["run_id"]
        assert (await runner.wait(run_id))["output"] == "attempt 3"
        events = [event async for event in runner.events(run_id) if event]
        retries = [event["data"] for event in events if event["type"] == "node_retry"]
        assert [event["attempt"] for event in retries] == [1, 2]
        steps = runner.checkpoints(run_id)
        assert len(steps) == 1 and steps[0]["status"] == "completed"
        assert {event["checkpoint_id"] for event in retries} == {steps[0]["checkpoint_id"]}

        attempts = []

        async def pause(state, ctx):
            attempts.append(1)
            interrupt("pause")
            return {}

        compiler = runner.current.compiler
        workflow = runner.registry.workflows["retry_example"]
        runner.registry._local[workflow.id]["run"] = pause
        graph = compiler.compile(workflow.id)
        result = await graph.ainvoke({"answer": ""})
        assert result["__interrupt__"] and attempts == [1]


async def test_pi_after_approval_and_panorama(runner):
    session = runner.create_session(SessionCreate(workflow_id="code_assistant", source="api"))
    session_id = session["session_id"]
    async with asyncio.timeout(10):
        live = runner.panorama()
        assert (await anext(live))["data"] == {"runs": [], "sessions": []}
        run = await runner.create("code_assistant", {"task": "Update example"}, session_id)
        run_id = run["run_id"]
        waiting = await runner.wait(run_id)
        assert waiting["status"] == "waiting_approval" and waiting["state"]["final_report"] == ""
        pending = waiting["pending_interrupt"]
        assert pending["node_id"] == "run_pi" and pending["mode"] == "after"
        assert pending["current_values"]["pi_result"]["git_diff"]
        assert pending["editable_fields"] == []

        snapshot = runner.panorama()
        initial = (await anext(snapshot))["data"]
        await snapshot.aclose()
        assert initial["runs"][0]["run_id"] == run_id
        assert initial["sessions"][0]["session_id"] == session_id
        assert "waiting_approval" in {node["status"] for node in initial["runs"][0]["nodes"]}

        await runner.resume(run_id, ResumeRequest(action="approve"))
        assert "example.txt" in (await runner.wait(run_id))["output"]
        observed = []
        async for event in live:
            assert event["data"]["session_id"] == session_id
            observed.append(event["type"])
            if event["type"] == "run_completed":
                break
        await live.aclose()
        assert {"run_started", "node_start", "node_end", "interrupt", "approval_decision", "run_completed"} <= set(observed)
        steps = [step for step in runner.checkpoints(run_id) if step["node_id"] == "run_pi"]
        assert len(steps) == 1 and steps[0]["status"] == "completed"
        trace = runner.diagnostics(run_id, steps[0]["checkpoint_id"])["steps"]
        assert len(trace) == 1 and "Update example" in trace[0]["messages"][0]["content"]


async def test_panorama_http_stream_sends_snapshot(project, tmp_path):
    app = create_app(project, tmp_path / "runtime")
    disconnected = asyncio.Event()
    messages = []

    async def receive():
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body":
            disconnected.set()

    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "method": "GET",
             "path": "/api/stream/panorama", "headers": [], "query_string": b""}
    async with app.router.lifespan_context(app), asyncio.timeout(5):
        await app(scope, receive, send)
    assert messages[0]["status"] == 200
    assert dict(messages[0]["headers"])[b"content-type"].startswith(b"text/event-stream")
    assert b'event: snapshot\ndata: {"runs":[],"sessions":[]}\n\n' in messages[1]["body"]


async def test_real_pi_subprocess_diff_nonzero_and_timeout(project, tmp_path, monkeypatch):
    monkeypatch.setenv("WORKFLOW_MOCK_LLM", "0")
    monkeypatch.setenv("WORKFLOW_MOCK_PI", "0")
    registry = Registry.load(project)
    workspace = tmp_path / "git-workspace"
    workspace.mkdir()
    subprocess.run(["git", "init", "-q", workspace], check=True)
    stub = tmp_path / "fake_pi.py"
    stub.write_text("""
from pathlib import Path
import sys
import time

task = sys.stdin.read()
if task == 'fail':
    print('Pi failed', file=sys.stderr)
    sys.exit(4)
if task == 'timeout':
    print('started', flush=True)
    print('still working', file=sys.stderr, flush=True)
    time.sleep(5)
    Path('timed-out.txt').touch()
else:
    Path('added file.txt').write_text(task, encoding='utf-8')
    print('done')
""", encoding="utf-8")
    monkeypatch.setattr("engine.pi_node._command", lambda _: [sys.executable, str(stub)])
    node = NodeDef(id="pi", type="pi", input_template="prompt", output_key="result", timeout_s=1)
    evidence = []
    result = await run_pi(registry, node, "test & literal", workspace, evidence.append)
    assert result["answer"].strip() == "done" and result["exit_code"] == 0
    assert result["changed_files"] == ["added file.txt"]
    assert "+test & literal" in result["git_diff"]
    with pytest.raises(PiExitError, match="Pi failed"):
        await run_pi(registry, node, "fail", workspace, evidence.append)
    assert evidence[-1].status == "error" and evidence[-1].model_output["exit_code"] == 4
    with pytest.raises(TimeoutError, match="1 秒"):
        await asyncio.wait_for(run_pi(registry, node, "timeout", workspace, evidence.append), timeout=3)
    assert evidence[-1].error_type == "TimeoutError" and not (workspace / "timed-out.txt").exists()
    assert evidence[-1].model_output["answer"].strip() == "started"
    assert evidence[-1].model_output["stderr"].strip() == "still working"
