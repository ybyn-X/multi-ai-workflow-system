import asyncio

from engine.datasources import current_datasources
from engine.registry import register_tool


@register_tool("inspect_schema")
async def inspect_schema(datasource: str) -> str:
    """List tables and column types for a registered SQL data source."""
    return await asyncio.to_thread(current_datasources().schema, datasource)


@register_tool("execute_readonly_sql")
async def execute_readonly_sql(datasource: str, sql: str) -> list[dict]:
    """Run a single read-only SELECT against a registered data source."""
    return await asyncio.to_thread(current_datasources().execute, datasource, sql, force_read_only=True)
