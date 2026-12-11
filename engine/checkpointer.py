"""Checkpoint backends and portable forks of a specific execution step."""

from contextlib import asynccontextmanager
from copy import deepcopy
from pathlib import Path

from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver


@asynccontextmanager
async def open_checkpointer(data_dir: Path, url: str | None):
    if url and url.startswith(("postgresql://", "postgres://")):
        from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

        manager = AsyncPostgresSaver.from_conn_string(url)
    elif url is None or url == ":memory:" or url.startswith("sqlite:///"):
        path = url.removeprefix("sqlite:///") if url else str(data_dir / "checkpoints.db")
        manager = AsyncSqliteSaver.from_conn_string(path)
    else:
        raise ValueError("CHECKPOINT_URL must use sqlite:/// or postgresql://")
    async with manager as saver:
        await saver.setup()
        yield saver


async def fork_checkpoint(saver, source_id, target_id, namespace, checkpoint_id, overrides):
    def source(ns, key):
        return {"configurable": {"thread_id": source_id, "checkpoint_ns": ns, "checkpoint_id": key}}

    selected = await saver.aget_tuple(source(namespace, checkpoint_id))
    if selected is None:
        raise KeyError("Checkpoint is unavailable")
    # Parent task IDs derive from their checkpoint IDs. Preserve them in the new
    # thread so a nested graph resumes at exactly the selected child step.
    ancestry = selected.metadata.get("parents", {})
    for ns, key in [*ancestry.items(), (namespace, checkpoint_id)]:
        record = selected if ns == namespace else await saver.aget_tuple(source(ns, key))
        if record is None:
            raise KeyError("Parent checkpoint is unavailable")
        checkpoint = deepcopy(record.checkpoint)
        if ns == namespace:
            checkpoint["channel_values"].update(overrides)
        target = {"configurable": {"thread_id": target_id, "checkpoint_ns": ns}}
        await saver.aput(target, checkpoint, record.metadata, checkpoint["channel_versions"])
