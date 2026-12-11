import sqlite3

from sqlalchemy.exc import SQLAlchemyError

from engine.datasources import tool_datasources


async def inspect_schema(state, ctx):
    with tool_datasources(ctx.registry):
        schema = await ctx.registry.tools["inspect_schema"](state["datasource"])
    return {"db_schema": schema}


async def execute_readonly_sql(state, ctx):
    try:
        with tool_datasources(ctx.registry):
            rows = await ctx.registry.tools["execute_readonly_sql"](state["datasource"], state["generated_sql"])
    except (ValueError, sqlite3.DatabaseError, SQLAlchemyError) as exc:
        return {"sql_result": [], "sql_error": str(exc), "retry_count": state["retry_count"] + 1}
    return {"sql_result": rows, "sql_error": ""}
