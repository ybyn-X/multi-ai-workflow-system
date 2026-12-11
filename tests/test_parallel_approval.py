import pytest

from engine.runner import open_runner
from engine.schemas import ResumeRequest


@pytest.fixture
async def parallel(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    (config / "models.yaml").write_text("models: {}", encoding="utf-8")
    (config / "datasources.yaml").write_text("datasources: {}", encoding="utf-8")
    flow = tmp_path / "workflows" / "parallel"
    flow.mkdir(parents=True)
    (flow / "nodes.py").write_text(
        "def mark(state, ctx):\n    return {'executed': [ctx.node_id]}\n",
        encoding="utf-8",
    )
    (flow / "workflow.yaml").write_text("""
id: parallel
name: Parallel approvals
input_fields: []
state:
  executed: {type: list, reducer: append}
  hitl_rejected: {type: bool}
entry_point: start
nodes:
  - {id: start, type: python, handler: local.mark}
  - {id: left, type: python, handler: local.mark, hitl: {mode: before, title: Left}}
  - {id: right, type: python, handler: local.mark, hitl: {mode: before, title: Right}}
  - {id: left_next, type: python, handler: local.mark}
  - {id: right_next, type: python, handler: local.mark}
edges:
  - {from: start, to: left}
  - {from: start, to: right}
  - {from: left, to: left_next}
  - {from: right, to: right_next}
""", encoding="utf-8")
    async with open_runner(tmp_path, tmp_path / "data") as runner:
        yield runner


@pytest.mark.parametrize("actions", [["reject"], ["approve", "reject"], ["approve", "approve"]])
async def test_parallel_approvals_agree_before_any_branch_continues(parallel, actions):
    run_id = (await parallel.create("parallel", {}))["run_id"]
    seen = set()
    for action in actions:
        waiting = await parallel.wait(run_id)
        assert waiting["status"] == "waiting_approval", waiting["error"]
        assert waiting["state"]["executed"] == ["start"]
        node = waiting["pending_interrupt"]["node_id"]
        assert node not in seen
        seen.add(node)
        await parallel.resume(run_id, ResumeRequest(action=action))
    done = await parallel.wait(run_id)
    if actions[-1] == "reject":
        assert done["status"] == "rejected", done["error"]
        assert done["state"]["hitl_rejected"]
        assert done["state"]["executed"] == ["start"]
        assert done["pending_interrupt"] is None
        assert all(s["status"] in {"completed", "rejected"} for s in parallel.checkpoints(run_id))
    else:
        assert done["status"] == "completed", done["error"]
        assert sorted(done["state"]["executed"]) == ["left", "left_next", "right", "right_next", "start"]
