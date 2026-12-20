import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path

import pytest

from python_queue import (
    Job,
    JobFailure,
    JobId,
    JobNotFoundError,
    JobOrder,
    JobProgress,
    JobQuery,
    JobState,
    JobStore,
    SqliteJobStore,
)
from python_queue.jobs import JobDraft

NOW: datetime = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)


def draft(job_id: str, *, task_name: str = "a", priority: int = 0, delay_seconds: float = 0.0) -> JobDraft:
    return JobDraft(
        job_id=JobId(job_id),
        task_name=task_name,
        payload='{"n":1}',
        label=f"label {job_id}",
        priority=priority,
        is_preemptible=True,
        created_at=NOW,
        available_at=NOW + timedelta(seconds=delay_seconds),
    )


def test_insert_numbers_jobs_and_get_reads_them(store: JobStore) -> None:
    first: Job = store.insert(draft("1"))
    second: Job = store.insert(draft("2"))
    assert second.sequence > first.sequence
    assert store.get(JobId("1")) == first
    assert first.state is JobState.QUEUED
    assert store.get(JobId("missing")) is None


def test_insert_refuses_a_duplicate_identifier(store: JobStore) -> None:
    _ = store.insert(draft("1"))
    with pytest.raises(ValueError, match="exists"):
        _ = store.insert(draft("1"))


def test_find_next_takes_highest_priority_then_oldest(store: JobStore) -> None:
    for job_id, priority in [("low", 0), ("high-old", 5), ("high-new", 5)]:
        _ = store.insert(draft(job_id, priority=priority))
    found: Job | None = store.find_next(["a"], NOW)
    assert found is not None and found.job_id == "high-old"


def test_find_next_skips_other_tasks_and_unavailable_jobs(store: JobStore) -> None:
    _ = store.insert(draft("other", task_name="b", priority=9))
    _ = store.insert(draft("later", priority=5, delay_seconds=60))
    _ = store.insert(draft("now"))
    found: Job | None = store.find_next(["a"], NOW)
    assert found is not None and found.job_id == "now"
    assert store.find_next([], NOW) is None
    assert store.next_available_at(["a"], NOW) == NOW + timedelta(seconds=60)
    assert store.next_available_at(["b"], NOW) is None


def test_find_next_follows_the_time_of_delayed_jobs(store: JobStore) -> None:
    _ = store.insert(draft("now"))
    delayed: Job = store.insert(draft("delayed", priority=5, delay_seconds=60))

    def next_id(seconds: float) -> str | None:
        found: Job | None = store.find_next(["a"], NOW + timedelta(seconds=seconds))
        return None if found is None else found.job_id

    assert next_id(59) == "now"
    assert next_id(60) == "delayed"
    # The clock is set back.
    assert next_id(0) == "now"
    assert store.next_available_at(["a"], NOW) == NOW + timedelta(seconds=60)
    # A job that was ready waits again, as for a retry.
    store.update(replace(delayed, available_at=NOW + timedelta(seconds=120)))
    assert next_id(60) == "now"
    assert next_id(120) == "delayed"
    store.update(replace(delayed, priority=-1))
    assert next_id(120) == "now"
    store.delete([JobId("now")])
    assert next_id(59) is None
    assert next_id(60) == "delayed"
    store.delete([JobId("delayed")])
    assert next_id(120) is None


def test_next_available_at_follows_updates_and_deletions(store: JobStore) -> None:
    for job_id, task_name, delay_seconds in [("1", "a", 30), ("2", "b", 10), ("3", "a", 20)]:
        _ = store.insert(draft(job_id, task_name=task_name, delay_seconds=delay_seconds))
    assert store.next_available_at(["a", "b"], NOW) == NOW + timedelta(seconds=10)
    assert store.next_available_at(["a"], NOW + timedelta(seconds=20)) == NOW + timedelta(seconds=30)
    store.delete([JobId("3")])
    assert store.next_available_at(["a"], NOW) == NOW + timedelta(seconds=30)
    first: Job | None = store.get(JobId("1"))
    assert first is not None
    store.update(replace(first, available_at=NOW))
    assert store.next_available_at(["a"], NOW) is None


def test_update_moves_jobs_in_and_out_of_the_queue(store: JobStore) -> None:
    job: Job = store.insert(draft("1"))
    running: Job = replace(job, state=JobState.RUNNING, started_at=NOW)
    store.update(running)
    assert store.find_next(["a"], NOW) is None
    finished: Job = replace(
        running,
        state=JobState.FAILED,
        finished_at=NOW,
        failure_count=1,
        progress=JobProgress(completed=2, total=3, message="m"),
        failure=JobFailure(error_type="E", message="boom", traceback="tb"),
        is_cancel_requested=True,
        orphan_count=2,
    )
    store.update(finished)
    assert store.get(JobId("1")) == finished
    requeued: Job = replace(finished, state=JobState.QUEUED, priority=3, finished_at=None)
    store.update(requeued)
    assert store.find_next(["a"], NOW) == requeued


def test_update_of_a_missing_job_raises(store: JobStore) -> None:
    job: Job = store.insert(draft("1"))
    store.delete([job.job_id])
    with pytest.raises(JobNotFoundError):
        store.update(job)


def test_list_jobs_filters_orders_and_pages(store: JobStore) -> None:
    for job_id, priority in [("1", 0), ("2", 2), ("3", 1)]:
        _ = store.insert(draft(job_id, priority=priority))
    _ = store.insert(draft("4", task_name="b"))
    done: Job | None = store.get(JobId("1"))
    assert done is not None
    store.update(replace(done, state=JobState.SUCCEEDED, finished_at=NOW, result="1"))

    def ids(query: JobQuery) -> list[str]:
        return [job.job_id for job in store.list_jobs(query)]

    assert ids(JobQuery()) == ["1", "2", "3", "4"]
    assert ids(JobQuery(order=JobOrder.NEWEST_FIRST)) == ["4", "3", "2", "1"]
    assert ids(JobQuery(task_names=frozenset({"a"}), order=JobOrder.RUN_ORDER)) == ["2", "3", "1"]
    assert ids(JobQuery(states=frozenset({JobState.QUEUED}), limit=2, offset=1)) == ["3", "4"]
    assert ids(JobQuery(finished_before=NOW + timedelta(seconds=1))) == ["1"]
    assert ids(JobQuery(finished_before=NOW)) == []


def test_delete_ignores_unknown_identifiers(store: JobStore) -> None:
    _ = store.insert(draft("1"))
    store.delete([JobId("1"), JobId("missing")])
    assert store.list_jobs(JobQuery()) == []
    assert store.find_next(["a"], NOW) is None


def test_sqlite_store_keeps_jobs_across_connections(tmp_path: Path) -> None:
    path: Path = tmp_path / "jobs.db"
    with SqliteJobStore(path) as first:
        job: Job = first.insert(draft("1"))
    with SqliteJobStore(path) as second:
        assert second.get(JobId("1")) == job
        assert second.insert(draft("2")).sequence > job.sequence


def test_sqlite_store_refuses_a_newer_layout(tmp_path: Path) -> None:
    path: Path = tmp_path / "jobs.db"
    with closing(sqlite3.connect(path)) as connection:
        _ = connection.execute(f"PRAGMA user_version = {SqliteJobStore.SCHEMA_VERSION + 1}")
    with pytest.raises(sqlite3.DatabaseError, match="newer"):
        _ = SqliteJobStore(path)


def test_drafts_refuse_text_no_store_can_write() -> None:
    with pytest.raises(ValueError):
        _ = replace(draft("1"), label="\ud800")


def test_sqlite_store_locks_its_file_until_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path: Path = tmp_path / "jobs.db"
    monkeypatch.setattr(sqlite3, "connect", partial(sqlite3.connect, timeout=0.01))
    with SqliteJobStore(path), pytest.raises(sqlite3.OperationalError, match="locked"):
        _ = SqliteJobStore(path)
    with SqliteJobStore(path) as store:
        assert store.list_jobs(JobQuery()) == []


@pytest.mark.parametrize("version", [1, 2])
def test_sqlite_store_upgrades_older_layouts(tmp_path: Path, version: int) -> None:
    path: Path = tmp_path / "jobs.db"
    with SqliteJobStore(path) as store:
        job: Job = store.insert(draft("1"))
    with closing(sqlite3.connect(path)) as connection:
        for index in ("jobs_waiting", "jobs_run_order"):
            _ = connection.execute(f"DROP INDEX {index}")
        _ = connection.execute("CREATE INDEX jobs_run_order ON jobs (state, task_name, priority DESC, sequence)")
        for column in ("is_ready", *(("is_cancel_requested", "orphan_count") if version == 1 else ())):
            _ = connection.execute(f"ALTER TABLE jobs DROP COLUMN {column}")
        _ = connection.execute(f"PRAGMA user_version = {version}")
    for _ in range(2):
        with SqliteJobStore(path) as upgraded:
            assert upgraded.get(JobId("1")) == job
            assert upgraded.find_next(["a"], NOW) == job


def test_sqlite_store_finds_the_next_job_through_its_indexes(monkeypatch: pytest.MonkeyPatch) -> None:
    connection: sqlite3.Connection = sqlite3.connect(":memory:", autocommit=True)

    def connect(*_args: object, **_options: object) -> sqlite3.Connection:
        return connection

    monkeypatch.setattr(sqlite3, "connect", connect)
    statements: list[str] = []
    with SqliteJobStore(":memory:") as store:
        job: Job = store.insert(draft("1"))
        connection.set_trace_callback(statements.append)
        assert store.find_next(["a"], NOW) == job
        connection.set_trace_callback(None)
        plans: list[list[str]] = [
            [str(row["detail"]) for row in connection.execute(f"EXPLAIN QUERY PLAN {statement}")]
            for statement in statements
        ]
    assert plans == [
        ["SEARCH jobs USING INDEX jobs_waiting (available_at<?)"],
        ["SEARCH jobs USING INDEX jobs_run_order (state=? AND is_ready=? AND task_name=?)"],
    ]


def test_sqlite_store_deletes_all_jobs_or_none(tmp_path: Path) -> None:
    path: Path = tmp_path / "jobs.db"
    with SqliteJobStore(path) as store:
        for job_id in ("1", "2"):
            _ = store.insert(draft(job_id))
    with closing(sqlite3.connect(path)) as connection:
        _ = connection.execute(
            "CREATE TRIGGER keep BEFORE DELETE ON jobs WHEN OLD.job_id = '2' BEGIN SELECT RAISE(ABORT, 'kept'); END"
        )
    with SqliteJobStore(path) as store:
        with pytest.raises(sqlite3.IntegrityError, match="kept"):
            store.delete([JobId("1"), JobId("2")])
        assert len(store.list_jobs(JobQuery())) == 2


def test_find_next_passes_over_skipped_jobs(store: JobStore) -> None:
    for job_id, priority in [("first", 5), ("second", 5), ("third", 0)]:
        _ = store.insert(draft(job_id, priority=priority))
    found: Job | None = store.find_next(["a"], NOW, [JobId("first")])
    assert found is not None and found.job_id == "second"
    found = store.find_next(["a"], NOW, {JobId("first"), JobId("second")})
    assert found is not None and found.job_id == "third"
    assert store.find_next(["a"], NOW, [JobId("first"), JobId("second"), JobId("third")]) is None
