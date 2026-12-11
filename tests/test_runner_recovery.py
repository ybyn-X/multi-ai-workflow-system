import pytest

from engine.runner import open_runner
from engine.schemas import ReplayRequest, ResumeRequest

pytestmark = pytest.mark.asyncio


async def test_reopen_service_and_finish_pending_approval(project, tmp_path):
    location = tmp_path / "persisted"
    async with open_runner(project, location) as first:
        created = await first.create("data_agent", {"user_query": "统计订单数"})
        run_id = created["run_id"]
        waiting = await first.wait(run_id)
        assert waiting["status"] == "waiting_approval"
        interrupt_id = waiting["pending_interrupt"]["interrupt_id"]
        checkpoints = first.checkpoints(run_id)

    async with open_runner(project, location) as second:
        pending = second.detail(run_id)
        assert pending["pending_interrupt"]["interrupt_id"] == interrupt_id
        assert second.checkpoints(run_id) == checkpoints
        await second.resume(run_id, ResumeRequest(action="edit", edits={"generated_sql": "SELECT 51 AS recovered"}))
        done = await second.wait(run_id)
        assert done["status"] == "completed", done["error"]
        assert done["state"]["sql_result"] == [{"recovered": 51}]
        names = [step["node_id"] for step in second.checkpoints(run_id)]
        assert names.count("intent_parser") == 1 and names.count("sql_executor") == 1


async def test_replay_inside_subgraph_continues_into_parent(runner):
    source = await runner.create("executive_brief", {"user_query": "统计订单数"})
    run_id = source["run_id"]
    assert (await runner.wait(run_id))["status"] == "waiting_approval"
    await runner.resume(run_id, ResumeRequest(action="edit", edits={"generated_sql": "SELECT 3 AS original"}))
    original = await runner.wait(run_id)
    assert original["status"] == "completed", original["error"]
    step = next(s for s in runner.checkpoints(run_id) if s["node_id"] == "insight_analyst")
    assert step["namespace"].startswith("run_data_agent:")
    branch = await runner.replay(run_id, ReplayRequest(
        checkpoint_id=step["checkpoint_id"], state_overrides={"sql_result": [{"adjusted": 9901}]},
    ))
    fork = await runner.wait(branch["run_id"])
    assert fork["status"] == "completed", fork["error"]
    assert "adjusted = 9901" in fork["state"]["data_report"]
    assert "adjusted = 9901" in fork["state"]["final_report"]
    assert "original = 3" in runner.detail(run_id)["state"]["final_report"]
    steps = runner.checkpoints(branch["run_id"])
    inside = [s["node_id"] for s in steps if s["namespace"]]
    assert inside == ["insight_analyst", "report_formatter"]
    assert steps[-1]["node_id"] == "polish_brief" and steps[-1]["status"] == "completed"


async def test_failed_node_has_traceback_and_can_retry_with_corrected_input(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    (config / "models.yaml").write_text("models: {}", encoding="utf-8")
    (config / "datasources.yaml").write_text("datasources: {}", encoding="utf-8")
    flow = tmp_path / "workflows" / "ratio"
    flow.mkdir(parents=True)
    (flow / "nodes.py").write_text(
        "def numerator(state, ctx):\n    return {'total': 24}\n\n"
        "def calculate(state, ctx):\n    return {'ratio': state['total'] // state['count']}\n",
        encoding="utf-8",
    )
    (flow / "workflow.yaml").write_text("""
id: ratio
name: Ratio
input_fields: []
state:
  count: {type: int}
  total: {type: int}
  ratio: {type: int}
entry_point: numerator
nodes:
  - {id: numerator, type: python, handler: local.numerator}
  - {id: calculate, type: python, handler: local.calculate}
edges:
  - {from: numerator, to: calculate}
  - {from: calculate, to: __end__}
""", encoding="utf-8")
    async with open_runner(tmp_path, tmp_path / "data") as runner:
        run_id = (await runner.create("ratio", {}))["run_id"]
        detail = await runner.wait(run_id)
        assert detail["status"] == "failed" and detail["current_node"] == "calculate"
        failed = runner.checkpoints(run_id)[-1]
        assert failed["status"] == "failed" and failed["node_id"] == "calculate"
        assert "ZeroDivisionError" in failed["error"] and "Traceback" in failed["error"]
        assert failed["input_snapshot"]["count"] == 0 and failed["input_snapshot"]["total"] == 24
        branch = await runner.replay(run_id, ReplayRequest(checkpoint_id=failed["checkpoint_id"], state_overrides={"count": 6}))
        done = await runner.wait(branch["run_id"])
        assert done["status"] == "completed" and done["state"]["ratio"] == 4
        assert [s["node_id"] for s in runner.checkpoints(branch["run_id"])] == ["calculate"]
        assert runner.detail(run_id)["status"] == "failed"
