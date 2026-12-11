import sqlite3

import pytest
from langchain_core.messages import AIMessageChunk, ToolMessage
from sqlalchemy.engine import make_url

from engine.datasources import DataSources
from engine.models import stream_agent
from engine.registry import Registry
from scripts.seed_sample_db import seed


def test_seed_and_read_boundary(project):
    registry = Registry.load(project)
    db = DataSources(registry)
    name = "sample_ecommerce"
    assert "orders(" in db.schema(name)
    sql = "WITH sales AS (SELECT id FROM orders) SELECT COUNT(*) AS n FROM sales"
    assert db.execute(name, sql) == [{"n": 240}]
    path = make_url(registry.datasources[name].url).database
    seed(path)
    assert db.execute(name, sql) == [{"n": 240}]
    for statement in ("DELETE FROM orders", "UPDATE orders SET status='paid'", "DROP TABLE users",
                      "WITH ids AS (SELECT 1) DELETE FROM orders", "PRAGMA query_only=off",
                      "SELECT 1; SELECT 2", "ATTACH DATABASE ':memory:' AS another"):
        with pytest.raises((ValueError, sqlite3.DatabaseError)):
            db.execute(name, statement)
    assert db.execute(name, "SELECT 'DROP; DELETE' AS note") == [{"note": "DROP; DELETE"}]
    registry.datasources[name].read_only = False
    assert db.execute(name, "UPDATE orders SET status='review' WHERE id=1") == []
    with pytest.raises(ValueError):
        db.execute(name, "UPDATE orders SET status='draft'", force_read_only=True)


@pytest.mark.asyncio
async def test_tool_binding_and_streamed_response(project, monkeypatch):
    registry = Registry.load(project)
    monkeypatch.setenv("WORKFLOW_MOCK_LLM", "0")
    model = registry.models["default"].model_copy(update={"api_key": "test-only"})
    tool_id = "execute_readonly_sql"

    class LocalModel:
        def __init__(self, **config):
            assert config["streaming"]

        def bind_tools(self, tools):
            assert [t.name for t in tools] == [tool_id]
            return self

        async def astream(self, messages):
            if isinstance(messages[-1], ToolMessage):
                assert messages[-1].content == '[{"n": 240}]'
                yield AIMessageChunk(content="240")
                yield AIMessageChunk(content=" orders")
            else:
                yield AIMessageChunk(content="", tool_calls=[{
                    "name": tool_id, "id": "call1",
                    "args": {"datasource": "sample_ecommerce", "sql": "SELECT count(*) AS n FROM orders"},
                }])

    monkeypatch.setattr("engine.models.ChatOpenAI", LocalModel)
    pieces = [part async for part in stream_agent(
        model=model, system_prompt="Count orders", prompt="Use the sample source.", node_id="count",
        state={}, tools={tool_id: registry.tools[tool_id]}, registry=registry,
    )]
    assert pieces == ["240", " orders"]
