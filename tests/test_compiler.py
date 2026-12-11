import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from engine.compiler import Compiler
from engine.conditions import evaluate_condition, validate_condition
from engine.registry import Registry
from engine.schemas import WorkflowDef


def test_route_expressions():
    state = {"count": 2, "flag": False, "status": "ready"}
    expression = "not state.flag and -1 < state.count <= 2 and state.status in ['ready', 'done']"
    validate_condition(expression, state.keys())
    assert evaluate_condition(expression, state)
    assert not evaluate_condition("state.flag == true or state.status not in ['ready']", state)
    assert evaluate_condition("true or state.missing == 0", {})
    with pytest.raises(ValueError, match="Unknown state fields"):
        validate_condition("state.typo == 4", state.keys())


@pytest.mark.parametrize("expression", [
    "state.count + 1", "state.flag.__class__", "state['count']", "bool(state.flag)",
    "2 if true else 0", "[x for x in state]", "state._private",
])
def test_expression_grammar_rejects_unlisted_operations(expression):
    with pytest.raises(ValueError):
        validate_condition(expression)


def make_flow(tmp_path, *, nodes, edges, handlers):
    wf = WorkflowDef.model_validate({
        "id": "survey", "name": "Survey", "input_fields": [],
        "state": {"answers": {"type": "list", "reducer": "append"}},
        "entry_point": nodes[0]["id"], "nodes": nodes, "edges": edges,
    })
    registry = Registry(tmp_path)
    registry.workflows[wf.id] = wf
    registry.shared_nodes.update(handlers)
    return Compiler(registry)


async def test_after_approval_does_not_repeat_node_and_edits_replace_lists(tmp_path):
    calls = []

    def collect(state, ctx):
        calls.append(ctx.node_id)
        return {"answers": ["original"]}

    async def finish(state, ctx):
        return {"answers": ["done"]}

    compiler = make_flow(tmp_path, nodes=[
        {"id": "collect", "type": "python", "handler": "shared.collect",
         "hitl": {"mode": "after", "title": "Review", "editable_fields": ["answers"]}},
        {"id": "finish", "type": "python", "handler": "shared.finish"},
    ], edges=[
        {"from": "collect", "type": "conditional", "condition_ref": "shared.route"},
        {"from": "finish", "to": "__end__"},
    ], handlers={"shared.collect": collect, "shared.finish": finish, "shared.route": lambda state: "finish"})
    graph = compiler.compile("survey", InMemorySaver())
    config = {"configurable": {"thread_id": "survey"}}
    result = await graph.ainvoke(compiler.initial_state("survey", {}), config)
    assert result["__interrupt__"][0].value["current_values"] == {"answers": ["original"]}
    result = await graph.ainvoke(Command(resume={"action": "edit", "edits": {"answers": ["corrected"]}}), config)
    assert calls == ["collect"]
    assert result["answers"] == ["corrected", "done"]


async def test_before_rejection_skips_body_without_explicit_rejection_route(tmp_path):
    def must_skip(state, ctx):
        pytest.fail("node executed after user rejected it")

    compiler = make_flow(tmp_path, nodes=[
        {"id": "collect", "type": "python", "handler": "shared.collect", "hitl": {"mode": "before", "title": "Review"}}
    ], edges=[], handlers={"shared.collect": must_skip})
    graph = compiler.compile("survey", InMemorySaver())
    config = {"configurable": {"thread_id": "reject"}}
    result = await graph.ainvoke(compiler.initial_state("survey", {}), config)
    assert result["__interrupt__"][0].value["node_id"] == "collect"
    result = await graph.ainvoke(Command(resume={"action": "reject"}), config)
    assert result["hitl_rejected"] and result["answers"] == []


async def test_routing_function_and_persisted_loop_limit(tmp_path):
    def again(state, ctx):
        return ctx.workflow_id == "survey"

    compiler = make_flow(tmp_path, nodes=[
        {"id": "collect", "type": "python", "handler": "shared.collect"},
    ], edges=[{"from": "collect", "type": "conditional", "routes": [
        {"condition_ref": "shared.again", "to": "collect", "max_loops": 1}, {"default": "__end__"},
    ]}], handlers={"shared.collect": lambda state, ctx: {"answers": [1]}, "shared.again": again})
    graph = compiler.compile("survey", InMemorySaver())
    config = {"configurable": {"thread_id": "loop-limit"}}
    with pytest.raises(ValueError, match="exceeded max_loops=1"):
        await graph.ainvoke(compiler.initial_state("survey", {}), config)
    assert (await graph.aget_state(config)).values["answers"] == [1, 1]


def test_invalid_expression_fails_at_compile_time(tmp_path):
    compiler = make_flow(tmp_path, nodes=[
        {"id": "collect", "type": "python", "handler": "shared.collect"},
    ], edges=[{"from": "collect", "type": "conditional", "routes": [
        {"when": "state.unknown == true", "to": "collect"}, {"default": "__end__"},
    ]}], handlers={"shared.collect": lambda state, ctx: {}})
    with pytest.raises(ValueError, match="Unknown state fields"):
        compiler.compile("survey")
