import math
from collections.abc import Callable
from datetime import UTC, datetime

import pytest

import python_queue
from python_queue import JobProgress, JobQuery, JobQueue, MemoryJobStore, RetryPolicy
from python_queue.jobs import JobDraft, JobId

from .support import CallTask, StepTask


def build_draft(
    *, task_name: str = "steps", created_at: datetime | None = None, available_at: datetime | None = None
) -> JobDraft:
    return JobDraft(
        job_id=JobId("a"),
        task_name=task_name,
        payload="1",
        label="",
        priority=0,
        is_preemptible=False,
        created_at=created_at or datetime.now(UTC),
        available_at=available_at or datetime.now(UTC),
    )


@pytest.mark.parametrize(
    ("build", "name"),
    [
        (lambda: JobQueue(MemoryJobStore(), worker_count=0), "worker_count"),
        (lambda: JobQueue(MemoryJobStore(), max_orphan_requeues=-1), "max_orphan_requeues"),
        (lambda: JobQueue(MemoryJobStore(), progress_save_interval_seconds=-0.1), "progress_save_interval_seconds"),
        (lambda: JobQueue(MemoryJobStore(), progress_save_interval_seconds=math.nan), "progress_save_interval_seconds"),
        (lambda: JobQueue(MemoryJobStore(), resources={"gpu": 0}), "'gpu' needs a capacity"),
        (lambda: RetryPolicy(max_attempts=0), "max_attempts"),
        (lambda: RetryPolicy(initial_delay_seconds=-1), "initial_delay_seconds"),
        (lambda: RetryPolicy(max_delay_seconds=-1), "max_delay_seconds"),
        (lambda: RetryPolicy(max_delay_seconds=math.inf), "max_delay_seconds"),
        (lambda: RetryPolicy(backoff_factor=0.9), "backoff_factor"),
        (lambda: RetryPolicy().delay_seconds(0), "failure_count"),
        (lambda: JobQuery(limit=-1), "limit"),
        (lambda: JobQuery(offset=-1), "offset"),
        (lambda: JobProgress(completed=-1), "completed"),
        (lambda: build_draft(task_name=""), "task_name"),
        (lambda: build_draft(created_at=datetime(2026, 1, 1)), "timezone-aware"),
        (lambda: build_draft(available_at=datetime(2026, 1, 1)), "timezone-aware"),
    ],
)
def test_values_out_of_range_are_refused(build: Callable[[], object], name: str) -> None:
    with pytest.raises(ValueError, match=name):
        _ = build()


def test_smallest_values_are_accepted() -> None:
    queue: JobQueue = JobQueue(
        MemoryJobStore(),
        worker_count=1,
        max_orphan_requeues=0,
        progress_save_interval_seconds=0,
        retention_seconds=0,
        resources={"gpu": 1},
    )
    assert queue.resource_capacities == {"gpu": 1}
    assert JobQuery(limit=0, offset=0).limit == 0


def test_tasks_need_a_name_and_whole_units() -> None:
    queue: JobQueue = JobQueue(MemoryJobStore(), resources={"gpu": 1})
    with pytest.raises(ValueError, match="name must not be empty"):
        queue.register(StepTask(""))
    with pytest.raises(ValueError, match="at least 1 unit of 'gpu'"):
        queue.register(CallTask("idle", lambda payload, _: payload, resources={"gpu": 0}))


def test_purge_refuses_a_time_without_a_zone() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        _ = JobQueue(MemoryJobStore()).purge(datetime(2026, 1, 1))


def test_a_running_queue_cannot_be_started_again() -> None:
    with JobQueue(MemoryJobStore()) as queue, pytest.raises(RuntimeError, match="already runs"):
        queue.start()


def test_the_package_names_what_it_does_not_have() -> None:
    with pytest.raises(AttributeError, match="NoSuchTask"):
        _ = getattr(python_queue, "NoSuchTask")  # noqa: B009
