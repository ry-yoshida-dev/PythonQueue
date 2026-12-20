from collections.abc import Iterator
from pathlib import Path

import pytest

from python_queue import JobStore, MemoryJobStore, SqliteJobStore


@pytest.fixture(params=["memory", "sqlite"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[JobStore]:
    kind: str = request.param
    job_store: JobStore = MemoryJobStore() if kind == "memory" else SqliteJobStore(tmp_path / "jobs.db")
    with job_store:
        yield job_store
