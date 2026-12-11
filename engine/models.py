"""Text streams from an OpenAI-compatible chat model or the offline test model."""

import inspect
import json
import os
import re

from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage
from langchain_core.tools import StructuredTool
from langchain_openai import ChatOpenAI

from engine.datasources import tool_datasources
from engine.env import environment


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


async def stream_agent(*, model, system_prompt, prompt, tools, state, node_id, registry, output_format="text"):
    key = model.api_key
    if hasattr(key, "get_secret_value"):
        key = key.get_secret_value()
    settings = environment(registry.root)
    testing = settings.get("WORKFLOW_TEST_MODE") == "1" or "PYTEST_CURRENT_TEST" in os.environ
    if model.provider == "mock" or settings.get("WORKFLOW_MOCK_LLM") == "1" or (testing and not key):
        async for token in MockChatModel().stream(state, node_id, prompt, output_format):
            yield token
        return
    if not key:
        raise ValueError("请配置模型 API Key，或设置 WORKFLOW_MOCK_LLM=1 使用离线模式。")
    client = ChatOpenAI(model=model.model, base_url=model.base_url, api_key=key,
                        temperature=model.temperature, streaming=True)
    bound = {name: _tool(name, fn) for name, fn in tools.items()}
    runnable = client.bind_tools(list(bound.values())) if bound else client
    if output_format == "json":
        system_prompt += "\nReturn a valid JSON object or array without Markdown fences or other text."
    messages = [SystemMessage(content=system_prompt), HumanMessage(content=prompt)]
    for _ in range(9):
        response = None
        pieces = []
        async for chunk in runnable.astream(messages):
            response = chunk if response is None else response + chunk
            piece = _text(chunk.content)
            if piece:
                if bound:
                    pieces.append(piece)
                else:
                    yield piece
        if response is None:
            raise ValueError("模型返回空响应。")
        if not response.tool_calls:
            for piece in pieces:
                yield piece
            return
        messages.append(response)
        with tool_datasources(registry):
            for call in response.tool_calls:
                if call["name"] not in bound:
                    raise ValueError(f"模型请求了未绑定的工具 {call['name']!r}")
                result = await bound[call["name"]].ainvoke(call["args"])
                content = result if isinstance(result, str) else json.dumps(result, ensure_ascii=False, default=str)
                messages.append(ToolMessage(content=content, tool_call_id=call["id"]))
    raise ValueError("模型超过工具调用轮数上限。")
