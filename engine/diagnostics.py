"""Redact execution evidence and explain node failures from recorded facts."""

import json
import re
from dataclasses import dataclass, field
from urllib.parse import quote, quote_plus

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


@dataclass
class StepTrace:
    step_index: int
    system_prompt: str
    messages: list
    tools_schema: list
    model_output: str | dict | None = None
    tool_results: list = field(default_factory=list)
    queue_ms: int = 0
    execution_ms: int = 0
    status: str = "ok"
    error_type: str | None = None
    error_message: str | None = None


class Redactor:
    marker = "[REDACTED]"

    # User/provider-controlled payloads. Preserve the journal envelope: e.g. a
    # password equal to "run" must not rename run_id or break checkpoint lookup.
    evidence_fields = frozenset("""
        inputs state output summary error input_snapshot output_snapshot final_state
        traceback system_prompt messages tools_schema model_output tool_results error_message
        args result token current_values edits title description comment
    """.split())

    def evidence(self, record):
        for key in self.evidence_fields.intersection(record):
            record[key] = self(record[key])
        for key in ("pending_interrupt", "failure"):
            if isinstance(record.get(key), dict):
                self.evidence(record[key])

    def __init__(self, registry):
        secrets = {model.api_key for model in registry.models.values() if model.api_key}
        for datasource in registry.datasources.values():
            try:
                password = make_url(datasource.url).password
            except ArgumentError:
                continue
            if password:
                secrets.update((password, quote(password, safe=""), quote_plus(password)))
                # Preserve percent-encoding case as it appears in configuration.
                authority = datasource.url.split("://", 1)[-1].rsplit("@", 1)
                if len(authority) == 2 and ":" in authority[0]:
                    secrets.add(authority[0].split(":", 1)[1])
        secrets.update(json.dumps(secret, ensure_ascii=False)[1:-1] for secret in tuple(secrets))
        self.secrets = sorted(secrets, key=lambda secret: (-len(secret), secret))
        self.pattern = re.compile("|".join(map(re.escape, [self.marker, *self.secrets])))

    def __call__(self, value):
        if isinstance(value, str):
            return self.pattern.sub(lambda _: self.marker, value)
        if isinstance(value, dict):
            return {self(key): self(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [self(item) for item in value]
        return value

    def tokens(self, emit):
        """Hold any suffix that could start a secret split across stream chunks."""
        pending = ""

        def feed(token="", *, final=False):
            nonlocal pending
            pending += token
            cut = len(pending)
            if not final:
                for secret in self.secrets:
                    start = max(0, len(pending) - len(secret) + 1)
                    for index in range(start, cut):
                        if secret.startswith(pending[index:]):
                            cut = index
                            break
            # A complete match crossing the cut must be consumed as a whole.
            for match in self.pattern.finditer(pending):
                if match.start() < cut < match.end():
                    cut = match.end()
            if cut:
                emit(self(pending[:cut]))
                pending = pending[cut:]

        return feed


def upstream_status(exc):
    status = getattr(exc, "status_code", None) or getattr(getattr(exc, "response", None), "status_code", None)
    return status if isinstance(status, int) else None


def error_details(exc, category):
    return {"category": category, "error_type": type(exc).__name__,
            "error_message": str(exc) or type(exc).__name__, "upstream_status": upstream_status(exc)}


_CAUSES = {
    "model_provider": ("model", "compiler -> models.stream_agent -> ChatOpenAI", "engine/models.py:stream_agent"),
    "tool_execution": ("tools", "compiler -> node/tool", "engine/compiler.py:Compiler._body"),
    "prompt_schema": ("prompt", "compiler -> agent template/output", "engine/compiler.py:_agent_executor"),
    "pi_execution": (None, "compiler -> pi subprocess", "engine/pi_node.py:run_pi"),
    "orchestration": (None, "compiler -> LangGraph", "engine/compiler.py:Compiler._connect"),
}


def diagnose(run_id, step, steps):
    node_type = step.get("node_type")
    failure = step.get("failure")
    tool_error = next((tool for trace in reversed(steps) for tool in reversed(trace["tool_results"])
                       if tool.get("error")), None)
    if not failure and tool_error:
        failure = {"category": "tool_execution", "error_message": tool_error["error"]}
    if not failure and step.get("error"):
        category = {"agent": "model_provider", "pi": "pi_execution", "python": "tool_execution"}
        failure = {"category": category.get(node_type, "orchestration"), "error_message": step["error"]}
    category = failure["category"] if failure else None
    root = None
    units = {
        "prompt": {"status": "healthy" if steps and node_type == "agent" else "unused",
                   "summary": "已记录发送给模型的提示词" if steps and node_type == "agent" else "暂无执行证据"},
        "tools": {"status": "healthy" if any(t["tool_results"] for t in steps) else "unused",
                  "summary": "工具执行已记录" if any(t["tool_results"] for t in steps) else "暂无执行证据"},
        "middleware": {"status": "healthy", "summary": "执行证据已脱敏"},
        "model": {"status": "healthy" if steps and node_type == "agent" else "unused",
                  "summary": "模型调用已记录" if steps and node_type == "agent" else "暂无执行证据"},
    }
    if tool_error:
        units["tools"] = {"status": "failed", "summary": tool_error["error"]}
    if failure:
        unit, layer, location = _CAUSES[category]
        status = failure.get("upstream_status")
        reason = failure["error_message"]
        if category == "model_provider":
            if status == 429:
                reason = "上游模型接口返回 HTTP 429（请求限流或额度耗尽），工作流调度引擎正常。"
            elif status in (401, 403):
                reason = f"上游模型接口返回 HTTP {status}（认证失败或访问受限）。"
            elif status and 500 <= status < 600:
                reason = f"上游模型服务返回 HTTP {status}。"
            elif "Timeout" in failure.get("error_type", ""):
                reason = "上游模型请求超时。"
        if unit:
            units[unit] = {"status": "failed", "summary": reason}
        root = {"category": category, "human_reason": reason, "arch_layer": layer, "code_location": location,
                "upstream_status": status, "queue_ms": sum(t["queue_ms"] for t in steps),
                "execution_ms": step.get("duration_ms") or sum(t["execution_ms"] for t in steps)}
    return {"run_id": run_id, "checkpoint_id": step["checkpoint_id"], "node_id": step["node_id"],
            "node_type": node_type, "workflow_healthy": category != "orchestration",
            "units": units, "root_cause": root, "steps": steps}
