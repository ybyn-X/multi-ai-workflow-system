from pathlib import Path

import pytest

from scripts.seed_sample_db import seed


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Run the repository's workflows against an isolated, seeded database."""
    database = seed(tmp_path / "sales.db")
    monkeypatch.setenv("WORKFLOW_MOCK_LLM", "1")
    monkeypatch.setenv("SAMPLE_ECOMMERCE_URL", f"sqlite:///{database.as_posix()}")
    return Path(__file__).resolve().parents[1]


@pytest.fixture
async def runner(project, tmp_path):
    from engine.runner import open_runner

    async with open_runner(project, tmp_path / "runs") as manager:
        yield manager
