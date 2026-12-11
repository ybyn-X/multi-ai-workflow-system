"""Text streams from an OpenAI-compatible chat model or the offline test model."""

import inspect
import json
import os
import re
import time

from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage, convert_to_openai_messages
from langchain_core.tools import StructuredTool
from langchain_core.utils.function_calling import convert_to_openai_tool
from langchain_openai import ChatOpenAI
from langgraph.errors import GraphBubbleUp

from engine.datasources import tool_datasources
from engine.env import environment
from .diagnostics import Redactor, StepTrace


class MockChatModel:
    """Deterministic fixture responses. Database rows still come from real queries."""

    def respond(self, state, node_id, prompt, output_format):
        question = state.get("user_query", "")
        if output_format == "json":
            return json.dumps({"result": prompt}, ensure_ascii=False)
        if node_id == "intent_parser":
            return question
        if node_id == "sql_generator":
            where = "o.status = 'paid'"
            if re.search(r"Q3|第三季度|三季度", question, re.IGNORECASE):
                year = re.search(r"\b20\d\d|20\d\d年", question)
                year = year.group()[:4] if year else "2026"
                where += f" AND o.order_date >= '{year}-07-01' AND o.order_date < '{year}-10-01'"
            if "订单数" in question and not any(x in question for x in ("品类", "销售额", "分类")):
                return f"SELECT COUNT(*) AS order_count FROM orders AS o WHERE {where}"
            return ("SELECT p.category AS category, ROUND(SUM(o.total_amount), 2) AS revenue, "
                    "COUNT(*) AS order_count\nFROM orders AS o JOIN products AS p ON p.id = o.product_id\n"
                    f"WHERE {where}\nGROUP BY p.category ORDER BY revenue DESC LIMIT 5")
        if node_id == "insight_analyst":
            if state.get("sql_error"):
                return f"查询失败：{state['sql_error']}。请核对查询条件与字段后重试。"
            rows = state.get("sql_result", [])
            if not rows:
                return "当前筛选条件下没有记录。"
            first = "，".join(f"{k} = {v}" for k, v in rows[0].items())
            return f"查询返回 {len(rows)} 行。首行指标为 {first}。"
        if node_id == "polish_brief":
            report = state.get("data_report", "") or prompt
            analysis = report.split("## 洞察\n\n")[-1].split("\n\n")[0].strip()
            return ("# 管理简报\n\n"
                    f"1. **数据结论**　{analysis}\n"
                    "2. **复核范围**　将报告的筛选条件与业务口径对齐。\n"
                    "3. **建议行动**　结合上期同口径指标复核变化，再确定后续投入。")
        return prompt

    async def stream(self, state, node_id, prompt, output_format):
        answer = self.respond(state, node_id, prompt, output_format)
        for i in range(0, len(answer), 16):
            yield answer[i:i + 16]


def _text(content):
    if isinstance(content, str):
        return content
    return "".join(block if isinstance(block, str) else block.get("text", "") for block in content)


def _tool(name, function):
    is_async = inspect.iscoroutinefunction(function)
    return StructuredTool.from_function(
        func=None if is_async else function, coroutine=function if is_async else None,
        name=name, description=inspect.getdoc(function) or name,
    )


async def stream_agent(*, model, system_prompt, prompt, tools, state, node_id, registry, output_format="text",
                       on_step=None, emit=None):
    key = model.api_key
    settings = environment(registry.root)
    testing = settings.get("WORKFLOW_TEST_MODE") == "1" or "PYTEST_CURRENT_TEST" in os.environ
    mock = model.provider == "mock" or settings.get("WORKFLOW_MOCK_LLM") == "1" or (testing and not key)
    redact = Redactor(registry)
    bound = {name: _tool(name, fn) for name, fn in tools.items()}
    tools_schema = [convert_to_openai_tool(tool) for tool in bound.values()]
    if output_format == "json":
        system_prompt += "\nReturn a valid JSON object or array without Markdown fences or other text."
    messages = [SystemMessage(content=system_prompt), HumanMessage(content=prompt)]
    runnable = None
    for index in range(1, 10):
        trace = StepTrace(index, system_prompt, convert_to_openai_messages(messages), tools_schema)
        started = time.perf_counter()
        try:
            if mock:
                pieces = []
                async for token in MockChatModel().stream(state, node_id, prompt, output_format):
                    pieces.append(token)
                    yield token
                trace.model_output = "".join(pieces)
                return
            if runnable is None:
                if not key:
                    raise ValueError("请配置模型 API Key，或设置 WORKFLOW_MOCK_LLM=1 使用离线模式。")
                client = ChatOpenAI(model=model.model, base_url=model.base_url, api_key=key,
                                    temperature=model.temperature, streaming=True, max_retries=0)
                runnable = client.bind_tools(list(bound.values())) if bound else client
            response = None
            pieces = []
            async for chunk in runnable.astream(messages):
                response = chunk if response is None else response + chunk
                piece = _text(chunk.content)
                if piece:
                    pieces.append(piece)
                    if not bound:
                        yield piece
            if response is None:
                raise ValueError("模型返回空响应。")
            trace.model_output = "".join(pieces)
            if not response.tool_calls:
                if bound:
                    for piece in pieces:
                        yield piece
                return
            trace.model_output = {"content": response.content, "tool_calls": response.tool_calls}
            messages.append(response)
            with tool_datasources(registry):
                for call in response.tool_calls:
                    result = await _call_tool(bound, call, index, redact, emit)
                    trace.tool_results.append(result)
                    if result["error"]:
                        trace.status = "error"
                        trace.error_type = result["error_type"]
                        trace.error_message = result["error"]
                    messages.append(ToolMessage(content=result["error"] or result["result"],
                                                tool_call_id=call["id"] or ""))
            if index == 9:
                raise ValueError("模型超过工具调用轮数上限。")
        except GraphBubbleUp:
            raise
        except Exception as exc:
            if trace.model_output is None and not mock and runnable is not None:
                trace.model_output = "".join(pieces)
            trace.status, trace.error_type = "error", type(exc).__name__
            trace.error_message = str(exc) or trace.error_type
            raise
        finally:
            trace.execution_ms = round((time.perf_counter() - started) * 1000)
            if on_step:
                on_step(StepTrace(**{key: redact(value) for key, value in vars(trace).items()}))


async def _call_tool(bound, call, index, redact, emit):
    result = dict(step_index=index, tool_name=call["name"], args=call["args"],
                  result=None, error=None, duration_ms=None, error_type=None)
    if emit:
        emit("tool_call", phase="start", **{key: redact(value) for key, value in result.items()})
    started = time.perf_counter()
    try:
        if call["name"] not in bound:
            raise ValueError(f"模型请求了未绑定的工具 {call['name']!r}")
        value = await bound[call["name"]].ainvoke(call["args"])
        result["result"] = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    except GraphBubbleUp:
        raise
    except Exception as exc:
        result["error_type"] = type(exc).__name__
        result["error"] = redact(str(exc) or result["error_type"])
    result["duration_ms"] = round((time.perf_counter() - started) * 1000)
    if emit:
        emit("tool_call", phase="end", **{key: redact(value) for key, value in result.items()})
    return result
