import pytest

from engine.schemas import ReplayRequest, ResumeRequest

pytestmark = pytest.mark.asyncio


async def test_nested_interrupt_and_report_mapping(runner):
    run = await runner.create("executive_brief", {"user_query": "第三季度的订单数"})
    run_id = run["run_id"]
    waiting = await runner.wait(run_id)
    assert waiting["status"] == "waiting_approval", waiting.get("error")
    interrupt = waiting["pending_interrupt"]
    assert interrupt["node_id"] == "sql_executor"
    assert interrupt["editable_fields"] == ["generated_sql"]
    await runner.resume(run_id, ResumeRequest(action="edit", edits={"generated_sql": "SELECT 31 AS approved_count"}))
    done = await runner.wait(run_id)
    assert done["status"] == "completed", done.get("error")
    assert "31" in done["state"]["data_report"]
    assert "31" in done["state"]["final_report"]
    assert "管理简报" in done["state"]["final_report"]


async def test_nested_rejection_stops_parent(runner):
    run = await runner.create("executive_brief", {"user_query": "第三季度的订单数"})
    run_id = run["run_id"]
    assert (await runner.wait(run_id))["status"] == "waiting_approval"
    await runner.resume(run_id, ResumeRequest(action="reject"))
    detail = await runner.wait(run_id)
    assert detail["status"] == "rejected"
    assert detail["state"]["final_report"] == ""


async def test_replay_forks_at_selected_step_with_state_overrides(runner):
    run = await runner.create("data_agent", {"user_query": "统计订单数"})
    source_id = run["run_id"]
    assert (await runner.wait(source_id))["status"] == "waiting_approval"
    await runner.resume(source_id, ResumeRequest(action="approve"))
    original = await runner.wait(source_id)
    assert original["status"] == "completed", original.get("error")
    steps = runner.checkpoints(source_id)
    step = next(s for s in steps if s["node_id"] == "report_formatter")
    assert step["duration_ms"] >= 0 and step["input_snapshot"]["sql_result"]
    checkpoint = step["checkpoint_id"]
    replay = await runner.replay(source_id, ReplayRequest(checkpoint_id=checkpoint, state_overrides={"analysis": "复核后的独立结论"}))
    assert replay["run_id"] != source_id
    assert replay["resumed_from_checkpoint"] == checkpoint
    result = await runner.wait(replay["run_id"])
    assert result["status"] == "completed", result.get("error")
    assert "复核后的独立结论" in result["state"]["final_report"]
    assert (await runner.wait(source_id))["state"] == original["state"]
    assert [s["node_id"] for s in runner.checkpoints(replay["run_id"])] == ["report_formatter"]
