"""Run, inspect and fork checkpointed LangGraph threads in a single local service."""

import asyncio
import hashlib
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from langgraph.types import Command

from .checkpointer import fork_checkpoint, open_checkpointer
from .compiler import Compiler, logical_node
from .diagnostics import diagnose
from .env import environment
from .journal import Journal, encode, now
from .registry import Registry


class RunConflict(Exception):
    """The requested action does not apply to the run's current state."""


class Generation:
    def __init__(self, root, saver):
        self.registry = Registry.load(root)
        self.compiler = Compiler(self.registry)
        self.graphs = {key: self.compiler.compile(key, checkpointer=saver) for key in self.registry.workflows}
        digest = hashlib.sha256()
        for directory in ("config", "shared", "workflows"):
            for path in sorted((root / directory).rglob("*")):
                if path.suffix in {".py", ".yaml"}:
                    digest.update(path.relative_to(root).as_posix().encode())
                    digest.update(path.read_text(encoding="utf-8-sig").encode())
        # Credentials may rotate independently of a workflow's semantics.
        for collection in (self.registry.models, self.registry.datasources):
            digest.update(encode({key: value.model_dump() for key, value in collection.items()}).encode())
        self.revision = digest.hexdigest()

    def workflow_at(self, root_workflow, namespace):
        workflow = self.registry.workflows[root_workflow]
        for part in filter(None, namespace.split("|")):
            name = part.split(":", 1)[0]
            node = next(node for node in workflow.nodes if node.id == name)
            workflow = self.registry.workflows[node.workflow_ref]
        return workflow


class Runner:
    def __init__(self, root, saver, journal):
        self.root = root
        self.saver = saver
        self.journal = journal
        self.generations = {}
        self.tasks = {}
        self.signal = asyncio.Event()
        self.reload()
        for record in self.list_runs():
            if record["status"] == "running":
                self._fail(record["run_id"], "服务在执行期间停止。可从已保存的节点快照重跑。")

    @property
    def registry(self):
        return self.current.registry

    def reload(self):
        candidate = Generation(self.root, self.saver)
        self.journal.redactor = candidate.compiler.redact
        self.current = candidate
        self.generations[candidate.revision] = candidate
        return {"reloaded": sorted(candidate.graphs), "errors": []}

    def _generation(self, run_id):
        revision = self.journal.revision(run_id)
        if revision not in self.generations:
            raise RunConflict("此运行使用旧版工作流。请恢复原配置并重新加载，以继续此版本的运行。")
        return self.generations[revision]

    def detail(self, run_id):
        return self.journal.detail(run_id)

    def list_runs(self, workflow_id=None):
        return self.journal.list_runs(workflow_id)

    def checkpoints(self, run_id):
        return self.journal.checkpoints(run_id)

    def create_session(self, request):
        workflow = self.registry.workflows[request.workflow_id]
        title = self.current.compiler.redact((request.title or "").strip() or workflow.name)
        return self.journal.create_session(str(uuid4()), workflow.id, title, request.source)

    def session(self, session_id):
        session = self.journal.session(session_id)
        turns = [{**self.journal.summary(run), "inputs": run["inputs"], "output": run.get("output")}
                 for run in self.journal.turns(session_id)]
        return {**session, "turns": turns}

    def diagnostics(self, run_id, checkpoint_id, node_id=None):
        step = self.journal.checkpoint(run_id, checkpoint_id, node_id)
        if not step.get("node_type") and (workflow := self.registry.workflows.get(step["workflow_id"])):
            step["node_type"] = next((node.type for node in workflow.nodes if node.id == step["node_id"]), None)
        return diagnose(run_id, step, self.journal.traces(run_id, checkpoint_id, step["node_id"]))

    def _record(self, run_id, changes=None, event=None, step=None, trace=None):
        self.journal.record(run_id, changes, event, step, trace)
        self.signal.set()
        self.signal = asyncio.Event()

    def _fail(self, run_id, error, generation=None):
        error = (generation or self.current).compiler.redact(error)
        node_id = self.detail(run_id)["current_node"]
        self._record(run_id, {"status": "failed", "error": error, "pending_interrupt": None},
                     ("run_error", {"node_id": node_id, "error": error}))

    def _launch(self, run, generation, value):
        run_id = run["run_id"]
        task = asyncio.create_task(self._drive(run, generation, value), name=run_id)
        self.tasks[run_id] = task
        task.add_done_callback(lambda done: self.tasks.pop(run_id, None) if self.tasks.get(run_id) is done else None)
        return {key: run[key] for key in ("run_id", "workflow_id", "session_id", "turn_index", "source")} | {
            "status": "running"}

    async def create(self, workflow_id, inputs, session_id=None, source=None):
        generation = self.current
        workflow = generation.registry.workflows[workflow_id]
        session_id = session_id or None
        state = generation.compiler.initial_state(workflow_id, inputs)
        if session_id:
            session = self.journal.session(session_id)
            if session["workflow_id"] != workflow_id:
                raise RunConflict("会话与所选工作流不匹配。")
            source = source or session["source"]
            history = workflow.state.get("history")
            if history and history.type == "list":
                state["history"] = [dict(turn=run["turn_index"], inputs=run["inputs"], output=run["output"])
                                    for run in self.journal.turns(session_id, completed_only=True)]
        redact = generation.compiler.redact
        run = self.journal.insert(str(uuid4()), workflow_id, generation.revision, redact(inputs), redact(state),
                                  session_id=session_id, source=source or "api")
        self._record(run["run_id"], event=("run_started", self.journal.summary(run)))
        return self._launch(run, generation, state)

    async def resume(self, run_id, request):
        run = self.detail(run_id)
        if run["status"] != "waiting_approval":
            raise RunConflict("此运行当前没有待处理的审批。")
        pending = run["pending_interrupt"]
        if request.edits and (request.action != "edit" or set(request.edits) - set(pending["editable_fields"])):
            raise ValueError("只能在编辑审批时提交所列的可编辑字段。")
        generation = self._generation(run_id)
        workflow = generation.registry.workflows[pending["workflow_id"]]
        workflow.validate_patch(request.edits)
        decision = request.model_dump()
        step = next((s for s in reversed(self.checkpoints(run_id)) if
                     s["node_id"] == pending["node_id"] and s["workflow_id"] == pending["workflow_id"] and
                     s["status"] == "waiting_approval"), None)
        if step:
            step["status"] = ("rejected" if request.action == "reject" else
                              "completed" if pending.get("mode") == "after" else "running")
        audit = {"node_id": pending["node_id"], "workflow_id": workflow.id, **generation.compiler.redact(decision)}
        self._record(run_id, {"status": "running", "pending_interrupt": None}, ("approval_decision", audit), step)
        reply = {pending["interrupt_id"]: decision} if "interrupt_id" in pending else decision
        if request.action == "reject" and pending.get("parallel_interrupt_ids"):
            reply = {key: decision for key in pending["parallel_interrupt_ids"]}
        return self._launch(run, generation, Command(resume=reply))

    async def replay(self, run_id, request):
        source = self.detail(run_id)
        step = self.journal.checkpoint(run_id, request.checkpoint_id)
        generation = self._generation(run_id)
        workflow = generation.registry.workflows[step["workflow_id"]]
        overrides = workflow.validate_patch(request.state_overrides)
        target = str(uuid4())
        await fork_checkpoint(self.saver, run_id, target, step["namespace"], request.checkpoint_id, overrides)
        origin = {"source_run_id": run_id, "resumed_from_checkpoint": request.checkpoint_id}
        run = self.journal.insert(target, source["workflow_id"], generation.revision, source["inputs"], {}, origin,
                                  session_id=source["session_id"], source=source["source"])
        self._record(run["run_id"], event=("run_started", self.journal.summary(run)))
        return {**self._launch(run, generation, None), **origin}

    async def wait(self, run_id):
        if task := self.tasks.get(run_id):
            await asyncio.shield(task)
        return self.detail(run_id)

    async def events(self, run_id, after=0):
        legacy_tokens = {}
        if run_id is not None:
            self.detail(run_id)
            legacy_tokens = self.journal.legacy_tokens(run_id)
        while True:
            signal = self.signal
            rows = self.journal.events(run_id, after)
            for row in rows:
                after = row["id"]
                if after in legacy_tokens:
                    row["data"]["token"] = legacy_tokens[after]
                yield row
            if rows:
                continue
            if run_id is not None and self.detail(run_id)["status"] != "running":
                return
            try:
                await asyncio.wait_for(signal.wait(), timeout=12)
            except TimeoutError:
                yield None

    async def panorama(self):
        cursor = self.journal.event_cursor()
        recent = self.journal.panorama_runs()
        node_fields = ("node_id", "workflow_id", "namespace", "checkpoint_id", "status", "error")
        for run in recent:
            latest = {(step["namespace"], step["node_id"]): step for step in self.checkpoints(run["run_id"])}
            run["nodes"] = [{key: step[key] for key in node_fields} for step in latest.values()]
        yield {"id": cursor, "type": "snapshot", "data": {"runs": recent, "sessions": self.journal.sessions(active=True)}}
        kinds = {"run_started", "node_start", "node_end", "node_error", "node_retry", "route_error", "interrupt",
                 "approval_decision", "run_completed", "run_error", "tool_call"}
        async for event in self.events(None, cursor):
            if event is None:
                yield None
            elif event["type"] in kinds:
                data = event["data"]
                run = self.detail(data["run_id"])
                yield {**event, "data": {**data, "workflow_id": run["workflow_id"],
                                         "node_workflow_id": data.get("workflow_id"),
                                         "session_id": run["session_id"], "turn_index": run["turn_index"],
                                         "source": run["source"]}}

    async def _drive(self, run, generation, value):
        run_id, workflow_id = run["run_id"], run["workflow_id"]
        graph = generation.graphs[workflow_id]
        config = {"configurable": {"thread_id": run_id}, "recursion_limit": 250}
        trace = ExecutionTrace(self, run_id, workflow_id, generation)
        try:
            async for namespace, mode, payload in graph.astream(
                value, config, stream_mode=["checkpoints", "custom"], subgraphs=True, durability="sync"
            ):
                ns = "|".join(namespace)
                if mode == "checkpoints":
                    trace.checkpoint(ns, payload)
                else:
                    trace.event(ns, payload)
            snapshot = await graph.aget_state(config)
            state = trace.public_state(workflow_id, snapshot.values)
            if snapshot.interrupts:
                pending = {**snapshot.interrupts[0].value, "interrupt_id": snapshot.interrupts[0].id}
                pending["current_values"] = generation.compiler.redact(pending["current_values"])
                for key in ("title", "description"):
                    pending[key] = generation.compiler.redact(pending[key])
                if len(snapshot.interrupts) > 1:
                    pending["parallel_interrupt_ids"] = [item.id for item in snapshot.interrupts]
                trace.interrupted(pending)
                self._record(run_id, dict(state=state, status="waiting_approval", pending_interrupt=pending,
                                          current_node=pending["node_id"]), ("interrupt", pending))
            else:
                status = "rejected" if snapshot.values.get("hitl_rejected") else "completed"
                if status == "rejected":
                    for step in self.checkpoints(run_id):
                        if step["status"] in {"running", "waiting_approval"}:
                            self._record(run_id, step={**step, "status": "rejected"})
                field = generation.registry.workflows[workflow_id].output_field
                value = generation.compiler.redact(snapshot.values.get(field))
                output = (value if isinstance(value, str) else encode(value)) if value is not None else ""
                if status != "completed":
                    output = None
                self._record(run_id, dict(state=state, status=status, current_node=None, pending_interrupt=None,
                                          output=output),
                             ("run_completed", {"status": status, "final_state": state, "output": output}))
        except Exception as exc:
            self._fail(run_id, str(exc) or type(exc).__name__, generation)


class ExecutionTrace:
    """Associate DSL node events with the checkpoint immediately before that node."""

    def __init__(self, runner, run_id, workflow_id, generation):
        self.runner = runner
        self.run_id = run_id
        self.workflow_id = workflow_id
        self.generation = generation
        self.step_counts = {}
        self.open_steps = {(s["namespace"], s["node_id"]): s for s in runner.checkpoints(run_id)
                           if s["status"] in {"running", "waiting_approval"}}

    def public_state(self, workflow_id, state):
        return self.generation.compiler.redact({k: v for k, v in state.items()
                                               if k in self.generation.registry.workflows[workflow_id].state})

    def checkpoint(self, namespace, data):
        config = data["config"]["configurable"]
        namespace = config["checkpoint_ns"]
        workflow = self.generation.workflow_at(self.workflow_id, namespace)
        state = self.public_state(workflow.id, data["values"])
        if not namespace:
            self.runner._record(self.run_id, {"state": state})
        if data["values"].get("hitl_rejected"):
            return
        nodes = {node.id: node.type for node in workflow.nodes}
        for name in data["next"]:
            node = logical_node(name)
            if node not in nodes or name.startswith(("__route__", "__review_after__")):
                continue
            key = namespace, node
            existing = self.open_steps.get(key)
            # A before-review and its body are one inspectable and replayable step.
            if existing and existing["status"] in {"running", "waiting_approval"}:
                continue
            parent = (data.get("parent_config") or {}).get("configurable", {})
            step = dict(checkpoint_id=config["checkpoint_id"], parent_id=parent.get("checkpoint_id"),
                        node_id=node, node_type=nodes[node], workflow_id=workflow.id, namespace=namespace, status="running",
                        started_at=data.get("created_at") or now(), duration_ms=None,
                        input_snapshot=state, output_snapshot={}, error=None)
            self.open_steps[key] = step
            self.runner._record(self.run_id, step=step)

    def interrupted(self, pending):
        # An after-review pauses after the body's node_end, when its step has
        # already left open_steps. Use the latest matching execution in both cases.
        for step in reversed(self.runner.checkpoints(self.run_id)):
            if step["node_id"] == pending["node_id"] and step["workflow_id"] == pending["workflow_id"]:
                step["status"] = "waiting_approval"
                self.runner._record(self.run_id, step=step)
                return

    def event(self, namespace, payload):
        kind = payload["type"]
        node = payload["node_id"]
        key = namespace, node
        step = self.open_steps.get(key)
        if kind == "route_error":
            step = next((s for s in reversed(self.runner.checkpoints(self.run_id))
                         if s["namespace"] == namespace and s["node_id"] == node), None)
        if kind == "step_trace":
            if step:
                trace = payload["trace"]
                checkpoint_id = step["checkpoint_id"]
                count_key = checkpoint_id, node
                if count_key not in self.step_counts:
                    self.step_counts[count_key] = len(self.runner.journal.traces(self.run_id, checkpoint_id, node))
                self.step_counts[count_key] += 1
                trace = {**trace, "checkpoint_id": checkpoint_id, "node_id": node,
                         "attempt": payload["attempt"], "step_index": self.step_counts[count_key]}
                if trace["step_index"] == 1 and "execution_started_at" in step:
                    queue = datetime.fromisoformat(step["execution_started_at"]) - datetime.fromisoformat(step["started_at"])
                    trace["queue_ms"] = max(0, round(queue.total_seconds() * 1000))
                self.runner._record(self.run_id, trace=trace)
            return
        info = {k: v for k, v in payload.items() if k != "type"}
        info["namespace"] = namespace
        if step:
            info["checkpoint_id"] = step["checkpoint_id"]
        changes = {"current_node": node} if kind == "node_start" else None
        if kind == "node_start" and step:
            step.update(status="running", input_snapshot=payload["input_snapshot"],
                        execution_started_at=payload["timestamp"])
        if kind in {"node_end", "node_error", "route_error"} and step:
            output = payload.get("output_snapshot", payload.get("output", {}))
            info["output"] = output
            step.update(status="completed" if kind == "node_end" else "failed",
                        output_snapshot=step["output_snapshot"] if kind == "route_error" else output,
                        duration_ms=payload.get("duration_ms", step["duration_ms"]),
                        error=payload.get("traceback") or payload.get("error"), failure=payload.get("failure"))
            if kind == "node_end" and (error := output.get("sql_error")):
                step["failure"] = {"category": "tool_execution", "error_message": error}
            self.open_steps.pop(key, None)
        self.runner._record(self.run_id, changes, (kind, info), step if kind in {
            "node_start", "node_end", "node_error", "route_error"} else None)


@asynccontextmanager
async def open_runner(root: Path, data_dir: Path, checkpoint_url=None):
    root, data_dir = Path(root).resolve(), Path(data_dir).resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    url = checkpoint_url or environment(root).get("CHECKPOINT_URL") or None
    async with open_checkpointer(data_dir, url) as saver:
        journal = Journal(data_dir / "runs.db")
        try:
            runner = Runner(root, saver, journal)
            try:
                yield runner
            finally:
                tasks = list(runner.tasks.values())
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            journal.db.close()
