import pytest

from engine.schemas import ResumeRequest

pytestmark = pytest.mark.asyncio
QUESTION = {"user_query": "统计 2026 年 Q3 各商品品类的销售额 Top 5 及订单数"}


async def start_at_approval(runner):
    run = await runner.create("data_agent", QUESTION)
    waiting = await runner.wait(run["run_id"])
    assert waiting["status"] == "waiting_approval", waiting.get("error")
    assert waiting["pending_interrupt"]["node_id"] == "sql_executor"
    assert waiting["pending_interrupt"]["editable_fields"] == ["generated_sql"]
    assert "SELECT" in waiting["pending_interrupt"]["current_values"]["generated_sql"]
    assert waiting["state"]["sql_result"] == []
    return run["run_id"]


async def decide(runner, run_id, action, **edits):
    await runner.resume(run_id, ResumeRequest(action=action, edits=edits))
    return await runner.wait(run_id)


async def test_approved_query_executes_on_seeded_database(runner):
    run_id = await start_at_approval(runner)
    detail = await decide(runner, run_id, "approve")
    assert detail["status"] == "completed", detail.get("error")
    rows = detail["state"]["sql_result"]
    assert len(rows) == 5
    assert [r["revenue"] for r in rows] == sorted([r["revenue"] for r in rows], reverse=True)
    assert rows[0]["category"] in detail["state"]["final_report"]


async def test_edited_sql_is_executed_and_reported(runner):
    run_id = await start_at_approval(runner)
    detail = await decide(runner, run_id, "edit", generated_sql="SELECT 42 AS approved_value")
    assert detail["status"] == "completed", detail.get("error")
    assert detail["state"]["sql_result"] == [{"approved_value": 42}]
    assert "42" in detail["state"]["final_report"]
    assert detail["state"]["generated_sql"] == "SELECT 42 AS approved_value"


async def test_rejection_stops_before_execution(runner):
    run_id = await start_at_approval(runner)
    detail = await decide(runner, run_id, "reject")
    assert detail["status"] == "rejected"
    assert detail["state"]["hitl_rejected"]
    assert detail["state"]["sql_result"] == []
    assert detail["state"]["final_report"] == ""


async def test_failed_sql_is_repaired_and_reviewed_again(runner):
    run_id = await start_at_approval(runner)
    waiting = await decide(runner, run_id, "edit", generated_sql="SELECT unknown_column FROM orders")
    assert waiting["status"] == "waiting_approval", waiting.get("error")
    assert waiting["state"]["retry_count"] == 1
    assert "unknown_column" in waiting["state"]["sql_error"]
    assert "unknown_column" not in waiting["pending_interrupt"]["current_values"]["generated_sql"]
    done = await decide(runner, run_id, "approve")
    assert done["status"] == "completed"
    assert done["state"]["sql_result"]
    assert done["state"]["sql_error"] == ""


async def test_sql_retry_limit_returns_error_in_report(runner):
    run_id = await start_at_approval(runner)
    for attempt in range(3):
        detail = await decide(runner, run_id, "edit", generated_sql="SELECT missing FROM orders")
        assert detail["state"]["retry_count"] == attempt + 1
    assert detail["status"] == "completed", detail.get("error")
    assert "missing" in detail["state"]["final_report"]
    assert detail["state"]["sql_result"] == []
