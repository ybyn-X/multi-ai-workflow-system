"""Local workflow catalogue, execution API and resumable server-sent events."""

import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

from dotenv import load_dotenv
from fastapi import FastAPI, Header, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from .runner import RunConflict, open_runner
from .schemas import ReplayRequest, ResumeRequest, RunCreate, SessionCreate, WorkflowDef


def _graph(workflow: WorkflowDef, source: str) -> dict:
    edges = []
    for edge in workflow.edges:
        if edge.to:
            edges.append({"source": edge.source, "target": edge.to})
        elif edge.condition_ref:
            # A named router can return any DSL node ID or END at runtime.
            for destination in [*(node.id for node in workflow.nodes), "__end__"]:
                edges.append({"source": edge.source, "target": destination, "label": edge.condition_ref})
        else:
            for route in edge.routes:
                edges.append({
                    "source": edge.source,
                    "target": route.to or route.default,
                    "label": route.when or route.condition_ref or "default",
                })
    return {
        "nodes": [node.model_dump(exclude_none=True, exclude=None if node.type == "pi" else {
            "workspace", "timeout_s", "extra_args"}) for node in workflow.nodes],
        "edges": edges, "entry_point": workflow.entry_point, "output_field": workflow.output_field, "yaml_source": source,
    }


def _event_stream(events):
    async def frames():
        async for event in events:
            if event is None:
                yield ": heartbeat\n\n"
            else:
                data = json.dumps(event["data"], ensure_ascii=False, separators=(",", ":"))
                yield f"id: {event['id']}\nevent: {event['type']}\ndata: {data}\n\n"

    return StreamingResponse(frames(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"})


def create_app(root: Path | None = None, data_dir: Path | None = None, checkpoint_url: str | None = None):
    root = Path(root or Path(__file__).resolve().parents[1]).resolve()
    load_dotenv(root / ".env", override=False)
    location = data_dir or os.getenv("WORKFLOW_DATA_DIR") or "data"
    storage = root / location
    origins = os.getenv("WORKFLOW_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with open_runner(root, storage, checkpoint_url) as runner:
            app.state.runner = runner
            yield

    app = FastAPI(title="个人 AI 工作流平台", version="1.0.0", lifespan=lifespan,
                  description="读取声明式链路、启动运行、通过 SSE 跟踪节点、审批和历史重跑。")
    app.add_middleware(
        CORSMiddleware, allow_origins=[origin.strip() for origin in origins.split(",") if origin.strip()],
        allow_methods=["GET", "POST"], allow_headers=["Content-Type", "Last-Event-ID"],
    )

    @app.exception_handler(KeyError)
    async def missing(request: Request, exc: KeyError):
        return JSONResponse({"detail": f"找不到请求的资源：{exc.args[0]}"}, status_code=404)

    @app.exception_handler(RunConflict)
    async def conflict(request: Request, exc: RunConflict):
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.exception_handler(ValueError)
    async def invalid(request: Request, exc: ValueError):
        return JSONResponse({"detail": str(exc)}, status_code=422)

    @app.get("/api/workflows", tags=["工作流"], summary="查询链路目录和输入表单")
    async def workflows():
        return [
            {**wf.model_dump(include={"id", "name", "description", "version", "input_fields", "output_field"}),
             "node_count": len(wf.nodes)}
            for wf in app.state.runner.registry.workflows.values()
        ]

    @app.get("/api/workflows/{workflow_id}/graph", tags=["工作流"], summary="获取节点、边和 YAML 原文")
    async def graph(workflow_id: str):
        runner = app.state.runner
        registry = runner.registry
        return runner.current.compiler.redact(_graph(registry.workflows[workflow_id], registry.sources[workflow_id]))

    @app.post("/api/workflows/reload", tags=["工作流"], summary="扫描资产并发布通过编译的新版本")
    async def reload_workflows():
        try:
            return app.state.runner.reload()
        except Exception as exc:
            # A broken trusted plugin can raise any exception while importing.
            return {"reloaded": [], "errors": [str(exc) or type(exc).__name__]}

    @app.get("/api/registry", tags=["工作流"], summary="查看共享模型、数据源、工具、Agent 和节点")
    async def registry():
        return app.state.runner.registry.inventory()

    @app.get("/api/sessions", tags=["会话"], summary="按最近更新列出会话")
    async def sessions(workflow_id: str | None = None):
        return app.state.runner.journal.sessions(workflow_id)

    @app.post("/api/sessions", status_code=201, tags=["会话"], summary="创建空会话")
    async def create_session(body: SessionCreate):
        return app.state.runner.create_session(body)

    @app.get("/api/sessions/{session_id}", tags=["会话"], summary="查询会话及轮次")
    async def session_detail(session_id: str):
        return app.state.runner.session(session_id)

    @app.get("/api/runs", tags=["运行"], summary="按创建时间倒序查询运行历史")
    async def list_runs(workflow_id: str | None = None):
        return app.state.runner.list_runs(workflow_id)

    @app.post("/api/runs", status_code=201, tags=["运行"], summary="校验输入并开始一次运行")
    async def create_run(body: RunCreate):
        return await app.state.runner.create(body.workflow_id, body.inputs, body.session_id, body.source)

    @app.get("/api/runs/{run_id}", tags=["运行"], summary="获取运行状态和待处理审批")
    async def get_run(run_id: str):
        return app.state.runner.detail(run_id)

    @app.get("/api/runs/{run_id}/checkpoints", tags=["运行"], summary="查看节点快照、耗时和错误")
    async def checkpoints(run_id: str):
        return app.state.runner.checkpoints(run_id)

    @app.get("/api/runs/{run_id}/nodes/{checkpoint_id}/diagnostics", tags=["运行"], summary="获取节点诊断和白盒证据")
    async def diagnostics(run_id: str, checkpoint_id: str, node_id: str | None = None):
        return app.state.runner.diagnostics(run_id, checkpoint_id, node_id)

    @app.post("/api/runs/{run_id}/resume", status_code=202, tags=["运行"], summary="提交审批决策")
    async def resume(run_id: str, body: ResumeRequest):
        return await app.state.runner.resume(run_id, body)

    @app.post("/api/runs/{run_id}/replay", status_code=201, tags=["运行"], summary="从历史快照创建独立运行")
    async def replay(run_id: str, body: ReplayRequest):
        return await app.state.runner.replay(run_id, body)

    @app.get(
        "/api/runs/{run_id}/stream", tags=["事件"], summary="流式跟踪运行或重放历史事件",
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}, "description": "带递增 id 的 SSE，审批或终态后结束。"}},
    )
    async def stream(run_id: str, after: Annotated[int, Query(ge=0)] = 0,
                     last_event_id: Annotated[int, Header(alias="Last-Event-ID", ge=0)] = 0):
        runner = app.state.runner
        runner.detail(run_id)

        return _event_stream(runner.events(run_id, after=max(after, last_event_id)))

    @app.get("/api/stream/panorama", tags=["事件"], summary="全景快照和跨运行事件", response_class=StreamingResponse)
    async def panorama():
        return _event_stream(app.state.runner.panorama())

    return app


app = create_app()
