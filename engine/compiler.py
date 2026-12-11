"""Compile a registry generation into checkpointed, native LangGraph graphs."""

import asyncio
import inspect
import json
import operator
import time
import traceback
from collections import defaultdict
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from string import Formatter
from typing import Annotated, Any

from langchain_core.runnables import RunnableConfig
from langgraph.config import get_stream_writer
from langgraph.errors import GraphBubbleUp
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Overwrite, interrupt
from typing_extensions import TypedDict

from .conditions import evaluate_condition, validate_condition
from .models import stream_agent
from .registry import Registry
from .schemas import STATE_TYPES, EdgeDef, NodeDef, ResumeRequest, WorkflowDef


_COUNTS = "__flow_loop_counts"
_BEFORE = "__review_before__"
_AFTER = "__review_after__"
_ROUTE = "__route__"


def logical_node(name: str) -> str:
    """Translate a checkpoint task name into the corresponding DSL node ID."""
    for prefix in (_BEFORE, _AFTER, _ROUTE):
        if name.startswith(prefix):
            return name[len(prefix):]
    return name


@dataclass(frozen=True)
class RuntimeContext:
    registry: Registry
    workflow_id: str
    node_id: str
    config: RunnableConfig


def _state_schema(workflow: WorkflowDef):
    fields = {}
    for key, field in workflow.state.items():
        value_type = STATE_TYPES.get(field.type, Any)
        fields[key] = Annotated[list, operator.add] if field.reducer == "append" else value_type
    if "hitl_rejected" in fields and fields["hitl_rejected"] is not bool:
        raise ValueError("hitl_rejected must be a boolean state field")
    if _COUNTS in fields:
        raise ValueError(f"{_COUNTS} is reserved for loop counters")
    if any(_has_limit(edge) for edge in workflow.edges):
        fields[_COUNTS] = Annotated[dict, operator.or_]
    # A veto from any branch terminates the run, including simultaneous vetoes.
    fields["hitl_rejected"] = Annotated[bool, operator.or_]
    return TypedDict(f"{workflow.id}State", fields, total=False)


def _has_limit(edge: EdgeDef) -> bool:
    return edge.max_loops is not None or any(route.max_loops is not None for route in edge.routes)


def _public_state(workflow: WorkflowDef, state: dict) -> dict:
    return {key: deepcopy(value) for key, value in state.items() if key in workflow.state}


def _entry(node: NodeDef) -> str:
    if node.hitl and node.hitl.mode == "before":
        return _BEFORE + node.id
    return node.id


def _approval(workflow: WorkflowDef, node: NodeDef):
    hitl = node.hitl

    def review(state):
        if state.get("hitl_rejected"):
            return {}
        decision = ResumeRequest.model_validate(interrupt({
            "workflow_id": workflow.id,
            "node_id": node.id,
            "mode": hitl.mode,
            "title": hitl.title,
            "description": hitl.description,
            "editable_fields": hitl.editable_fields,
            "current_values": {key: state.get(key) for key in hitl.editable_fields},
        }))
        if decision.action == "reject":
            return {"hitl_rejected": True}
        if decision.action == "approve":
            if decision.edits:
                raise ValueError("Use action=edit to modify state")
            return {}
        if extra := decision.edits.keys() - set(hitl.editable_fields):
            raise ValueError(f"Fields cannot be edited at {node.id}: {sorted(extra)}")
        workflow.validate_patch(decision.edits)
        return {
            key: Overwrite(value) if workflow.state[key].reducer == "append" else value
            for key, value in decision.edits.items()
        }

    return review


async def _invoke(function, *args):
    if inspect.iscoroutinefunction(function):
        return await function(*args)
    result = await asyncio.to_thread(function, *args)
    return await result if inspect.isawaitable(result) else result


def _agent_executor(registry: Registry, workflow: WorkflowDef, node: NodeDef):
    template = registry.agents.get(node.agent_ref)
    model = registry.models[node.model or (template.model if template else "default")]
    system = node.system_prompt if node.system_prompt is not None else (template.system_prompt if template else "")
    names = node.tools if node.tools is not None else (template.tools if template else [])
    tools = {name: registry.tools[name] for name in names}
    output_format = node.output_format or (template.output_format if template else "text")
    for _, field, fmt, _ in Formatter().parse(node.input_template):
        if field is not None and (field not in workflow.state or "{" in fmt or "}" in fmt):
            raise ValueError(f"{workflow.id}.{node.id}: invalid prompt field {field!r}")

    async def generate(state, emit):
        parts = []
        async for token in stream_agent(
            model=model, system_prompt=system, prompt=node.input_template.format_map(state),
            tools=tools, state=state, node_id=node.id, output_format=output_format, registry=registry,
        ):
            parts.append(token)
            emit("node_token", token=token)
        output = "".join(parts)
        if output_format == "json":
            output = json.loads(output)
            if not isinstance(output, (dict, list)):
                raise ValueError("JSON agent output must be an object or an array")
        return {node.output_key: output}

    return generate


class Compiler:
    def __init__(self, registry: Registry):
        self.registry = registry

    def initial_state(self, workflow_id: str, inputs: dict) -> dict:
        return self.registry.workflows[workflow_id].initial_state(inputs)

    def compile(self, workflow_id: str, checkpointer=None):
        workflow = self.registry.workflows[workflow_id]
        graph = StateGraph(_state_schema(workflow))
        nodes = {node.id: node for node in workflow.nodes}
        entries = {name: _entry(node) for name, node in nodes.items()}
        entries[END] = END
        outgoing = defaultdict(list)
        for edge in workflow.edges:
            outgoing[edge.source].append(edge)
            for route in edge.routes:
                if route.when:
                    validate_condition(route.when, workflow.state.keys() | {"hitl_rejected"})

        for node in workflow.nodes:
            graph.add_node(node.id, self._body(workflow, node))
            last = node.id
            if node.hitl:
                before = node.hitl.mode == "before"
                gate = (_BEFORE if before else _AFTER) + node.id
                graph.add_node(gate, _approval(workflow, node))
                source, target = (gate, node.id) if before else (node.id, gate)
                graph.add_conditional_edges(source, self._unless_rejected(target), [target, END])
                if not before:
                    last = gate
            self._connect(graph, workflow, node, last, outgoing[node.id], entries)

        graph.add_edge(START, entries[workflow.entry_point])
        return graph.compile(checkpointer=checkpointer, name=workflow.id)

    @staticmethod
    def _unless_rejected(target):
        def route(state):
            return END if state.get("hitl_rejected") else target
        return route

    def _body(self, workflow: WorkflowDef, node: NodeDef):
        child = self.compile(node.workflow_ref) if node.type == "subgraph" else None
        generate = _agent_executor(self.registry, workflow, node) if node.type == "agent" else None
        handler = self.registry.handler(workflow.id, node.handler) if node.type == "python" else None

        async def execute(state, config: RunnableConfig):
            # A sibling gate may have scheduled this task before another gate
            # vetoed the superstep. Never enter the handler after that veto.
            if state.get("hitl_rejected"):
                return {}
            writer = get_stream_writer()

            def emit(event, **fields):
                writer({"type": event, "workflow_id": workflow.id, "node_id": node.id,
                        "timestamp": datetime.now(timezone.utc).isoformat(), **fields})

            values = _public_state(workflow, state)
            started = time.perf_counter()
            emit("node_start", input_snapshot=deepcopy(values))
            try:
                if child is not None:
                    inputs = {dst: values[src] for src, dst in node.input_mapping.items()}
                    child_state = await child.ainvoke(self.initial_state(node.workflow_ref, inputs))
                    update = {dst: child_state[src] for src, dst in node.output_mapping.items()}
                    workflow.validate_patch(update)
                    if child_state.get("hitl_rejected"):
                        update["hitl_rejected"] = True
                elif generate is not None:
                    update = workflow.validate_patch(await generate(values, emit))
                else:
                    ctx = RuntimeContext(self.registry, workflow.id, node.id, config)
                    update = await _invoke(handler, values, ctx)
                    if not isinstance(update, dict):
                        raise TypeError(f"{workflow.id}.{node.id} must return a state update dictionary")
                    workflow.validate_patch(update)
            except GraphBubbleUp:
                # Native child interrupts must reach the parent Pregel loop.
                raise
            except Exception as exc:
                emit("node_error", error=str(exc), traceback=traceback.format_exc(),
                     input_snapshot=_public_state(workflow, state), duration_ms=round((time.perf_counter() - started) * 1000))
                raise
            emit("node_end", output=update, output_snapshot=update,
                 duration_ms=round((time.perf_counter() - started) * 1000))
            return update

        return execute

    async def _named_route(self, ref: str, state: dict, ctx: RuntimeContext):
        handler = self.registry.handler(ctx.workflow_id, ref)
        try:
            inspect.signature(handler).bind(state, ctx)
        except TypeError:
            return await _invoke(handler, state)
        return await _invoke(handler, state, ctx)

    async def _select(self, edge: EdgeDef, state: dict, ctx: RuntimeContext):
        if edge.to:
            return edge.to, edge.max_loops
        if edge.condition_ref:
            dest = await self._named_route(edge.condition_ref, state, ctx)
            return dest, edge.max_loops
        for route in edge.routes:
            if route.default:
                return route.default, edge.max_loops
            applies = (evaluate_condition(route.when, state) if route.when
                       else await self._named_route(route.condition_ref, state, ctx))
            if applies:
                return route.to, route.max_loops or edge.max_loops
        raise ValueError(f"Missing default route at {ctx.node_id}")

    def _connect(self, graph, workflow, node, source, edges, entries):
        possible = {END}
        for edge in edges:
            if edge.condition_ref:
                possible.update(entries.values())
            elif edge.to:
                possible.add(entries[edge.to])
            else:
                possible.update(entries[r.to or r.default] for r in edge.routes)

        async def select(state, config):
            if state.get("hitl_rejected"):
                return [END], {}
            targets, increments = [], {}
            ctx = RuntimeContext(self.registry, workflow.id, node.id, config)
            values = _public_state(workflow, state)
            values.setdefault("hitl_rejected", False)
            for index, edge in enumerate(edges):
                dest, limit = await self._select(edge, values, ctx)
                if not isinstance(dest, str) or dest not in entries:
                    raise ValueError(f"{workflow.id}.{node.id}: unknown route destination {dest!r}")
                if limit is not None:
                    key = f"{node.id}:{index}:{dest}"
                    count = state.get(_COUNTS, {}).get(key, 0) + 1
                    if count > limit:
                        raise ValueError(f"{workflow.id}: {node.id} -> {dest} exceeded max_loops={limit}")
                    increments[key] = count
                targets.append(entries[dest])
            return targets or [END], increments

        if any(_has_limit(edge) for edge in edges):
            async def dispatch(state, config: RunnableConfig):
                targets, counts = await select(state, config)
                return Command(update={_COUNTS: counts}, goto=targets)

            router = _ROUTE + node.id
            graph.add_node(router, dispatch, destinations=tuple(sorted(possible)))
            graph.add_edge(source, router)
        else:
            async def route(state, config: RunnableConfig):
                targets, _ = await select(state, config)
                return targets

            graph.add_conditional_edges(source, route, sorted(possible))
