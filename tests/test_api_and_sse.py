import json
from shutil import copytree

import pytest
from fastapi.testclient import TestClient

from engine.server import create_app


@pytest.fixture
def client(project, tmp_path):
    with TestClient(create_app(project, tmp_path / "runtime")) as session:
        yield session


def events(client, url, last_id=0):
    frames = []
    with client.stream("GET", url, headers={"Last-Event-ID": str(last_id)}) as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        frame = {}
        for line in response.iter_lines():
            if not line:
                if "event" in frame:
                    frames.append((int(frame["id"]), frame["event"], json.loads(frame["data"])))
                frame = {}
            elif not line.startswith(":"):
                key, _, value = line.partition(":")
                frame[key] = value.lstrip()
    assert all(seq > last_id for seq, _, _ in frames)
    assert [seq for seq, _, _ in frames] == sorted({seq for seq, _, _ in frames})
    return frames


def test_approval_stream_checkpoints_and_replay(client):
    response = client.post("/api/runs", json={"workflow_id": "data_agent", "inputs": {"user_query": "统计订单数"}})
    assert response.status_code in (200, 201, 202)
    run_id = response.json()["run_id"]
    url = f"/api/runs/{run_id}"
    initial = events(client, f"{url}/stream")
    assert {"node_start", "node_token", "node_end", "interrupt"} <= {kind for _, kind, _ in initial}
    last_id, kind, payload = initial[-1]
    assert kind == "interrupt" and payload["node_id"] == "sql_executor"
    assert "generated_sql" in payload["current_values"]
    waiting = client.get(url).json()
    assert waiting["status"] == "waiting_approval" and waiting["pending_interrupt"]
    assert client.post(f"{url}/resume", json={"action": "edit", "edits": {"retry_count": 0}}).status_code == 422

    edited = "SELECT 47 AS approved_value"
    decision = client.post(f"{url}/resume", json={"action": "edit", "edits": {"generated_sql": edited}})
    assert decision.status_code in (200, 202)
    tail = events(client, f"{url}/stream", last_id)
    _, kind, payload = tail[-1]
    assert kind == "run_completed" and payload["final_state"]["sql_result"] == [{"approved_value": 47}]
    assert client.get(url).json()["state"]["generated_sql"] == edited
    assert events(client, f"{url}/stream?after={tail[-1][0]}") == []
    assert client.post(f"{url}/resume", json={"action": "approve"}).status_code == 409
    history = client.get("/api/runs", params={"workflow_id": "data_agent"}).json()
    assert [entry["run_id"] for entry in history] == [run_id]
    assert client.get("/api/runs?workflow_id=executive_brief").json() == []

    checkpoints = client.get(f"{url}/checkpoints").json()
    report = next(cp for cp in checkpoints if cp["node_id"] == "report_formatter" and cp["status"] == "completed")
    assert report["duration_ms"] >= 0 and report["input_snapshot"]
    assert report["output_snapshot"]["final_report"]
    replay = client.post(f"{url}/replay", json={
        "checkpoint_id": report["checkpoint_id"], "state_overrides": {"analysis": "复核通过"},
    })
    assert replay.status_code in (200, 201, 202)
    assert replay.json()["resumed_from_checkpoint"] == report["checkpoint_id"]
    replay_id = replay.json()["run_id"]
    assert replay_id != run_id
    replayed = events(client, f"/api/runs/{replay_id}/stream")
    assert "复核通过" in replayed[-1][2]["final_state"]["final_report"]
    assert "复核通过" not in client.get(url).json()["state"]["final_report"]


def test_workflow_queries_and_errors(client):
    workflows = {wf["id"]: wf for wf in client.get("/api/workflows").json()}
    assert workflows["data_agent"]["node_count"] == 6
    assert workflows["executive_brief"]["input_fields"]
    graph = client.get("/api/workflows/data_agent/graph").json()
    assert "type: agent" in graph["yaml_source"]
    assert graph["entry_point"] == "intent_parser"
    assert any(e["source"] == "sql_executor" and e["target"] == "sql_generator" for e in graph["edges"])
    assert "shared.format_data_report" in client.get("/api/registry").json()["shared_nodes"]
    assert client.get("/api/workflows/absent/graph").status_code == 404
    assert client.get("/api/runs/missing/stream").status_code == 404
    assert client.get("/api/runs/missing/checkpoints").status_code == 404
    assert client.post("/api/runs", json={"workflow_id": "data_agent", "inputs": {}}).status_code == 422
    assert client.post("/api/runs", json={"workflow_id": "missing", "inputs": {}}).status_code == 404


def test_reload_publishes_only_a_valid_version(project, tmp_path):
    root = tmp_path / "catalog"
    for folder in ("config", "shared", "workflows"):
        copytree(project / folder, root / folder)
    path = root / "workflows/data_agent/workflow.yaml"
    source = path.read_text(encoding="utf-8")
    with TestClient(create_app(root, tmp_path / "runtime")) as client:
        assert "data_agent" in client.post("/api/workflows/reload").json()["reloaded"]
        path.write_text(source + "\nunknown_field: true\n", encoding="utf-8")
        failure = client.post("/api/workflows/reload").json()
        assert failure["errors"] and not failure["reloaded"]
        assert client.get("/api/workflows/data_agent/graph").json()["yaml_source"] == source
        updated = source.replace("1.0.0", "1.3.0")
        assert updated != source
        path.write_text(updated, encoding="utf-8")
        success = client.post("/api/workflows/reload").json()
        assert success["errors"] == [] and "data_agent" in success["reloaded"]
        listing = {wf["id"]: wf for wf in client.get("/api/workflows").json()}
        assert listing["data_agent"]["version"] == "1.3.0"
