"""SQL read boundaries for the named data sources in a registry snapshot."""

import sqlite3
import time
from contextlib import closing, contextmanager
from contextvars import ContextVar
from datetime import date, time as day_time
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import sqlparse
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

_current = ContextVar("workflow_data_sources")
ROW_LIMIT = 1000


@contextmanager
def tool_datasources(registry):
    token = _current.set(DataSources(registry))
    try:
        yield
    finally:
        _current.reset(token)


def current_datasources():
    return _current.get()


def validate_sql(sql: str, read_only: bool) -> None:
    statements = sqlparse.parse(sql.strip())
    if len(statements) != 1:
        raise ValueError("请提交一条独立 SQL。")
    if read_only and statements[0].get_type() != "SELECT":
        raise ValueError("该查询仅允许只读 SELECT 或 WITH ... SELECT。")


def _authorize(action, first, second, database, source):
    if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_RECURSIVE):
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and (second or "").lower() != "load_extension":
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _json_value(value):
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, (date, day_time)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID)):
        return str(value)
    return value


def _rows(result, columns):
    rows = result.fetchmany(ROW_LIMIT + 1)
    if len(rows) > ROW_LIMIT:
        raise ValueError(f"结果超过 {ROW_LIMIT} 行，请使用聚合、过滤或 LIMIT 缩小查询。")
    return [{key: _json_value(value) for key, value in zip(columns, row)} for row in rows]


class DataSources:
    def __init__(self, registry):
        self.root = Path(registry.root)
        self.config = registry.datasources

    def _source(self, name):
        if name not in self.config:
            raise ValueError(f"未注册的数据源 {name!r}")
        source = self.config[name]
        url = make_url(source.url)
        if url.get_backend_name() not in ("sqlite", "postgresql"):
            raise ValueError(f"不支持的数据源类型 {url.get_backend_name()!r}")
        return source, url

    def _sqlite(self, url, readonly):
        if not url.database or url.database == ":memory:":
            raise ValueError("请配置文件型 SQLite 数据源。")
        path = (self.root / url.database).resolve()
        return sqlite3.connect(path.as_uri() + ("?mode=ro" if readonly else "?mode=rw"), uri=True)

    @contextmanager
    def _postgres(self, url):
        if url.drivername == "postgresql":
            url = url.set(drivername="postgresql+psycopg")
        engine = create_engine(url, poolclass=NullPool, hide_parameters=True)
        try:
            with engine.begin() as conn:
                yield conn
        finally:
            engine.dispose()

    def schema(self, name: str) -> str:
        _, url = self._source(name)
        dialect = url.get_backend_name()
        tables = []
        if dialect == "sqlite":
            with closing(self._sqlite(url, True)) as conn:
                names = conn.execute("""SELECT name FROM sqlite_schema
                                      WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name""")
                for (table,) in names:
                    cols = conn.execute("SELECT name, type FROM pragma_table_info(?)", (table,))
                    tables.append(f"{table}(" + ", ".join(f"{k} {v}" for k, v in cols) + ")")
        else:
            with self._postgres(url) as conn:
                reader = inspect(conn)
                for table in sorted(reader.get_table_names()):
                    columns = reader.get_columns(table)
                    tables.append(f"{table}(" + ", ".join(f"{c['name']} {c['type']}" for c in columns) + ")")
        return "\n".join([dialect, *tables])

    def execute(self, name: str, sql: str, *, force_read_only: bool = False) -> list[dict]:
        source, url = self._source(name)
        readonly = source.read_only or force_read_only
        validate_sql(sql, readonly)
        if url.get_backend_name() == "sqlite":
            with closing(self._sqlite(url, readonly)) as conn, conn:
                if readonly:
                    conn.execute("PRAGMA query_only = ON")
                    conn.execute("PRAGMA trusted_schema = OFF")
                    conn.set_authorizer(_authorize)
                deadline = time.monotonic() + 15
                conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
                cursor = conn.execute(sql)
                if cursor.description:
                    return _rows(cursor, [c[0] for c in cursor.description])
                return []
        with self._postgres(url) as conn:
            if readonly:
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            conn.exec_driver_sql("SET LOCAL statement_timeout = '15s'")
            result = conn.exec_driver_sql(sql)
            return _rows(result, result.keys()) if result.returns_rows else []
