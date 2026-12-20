import sqlite3
import threading
import time
from collections.abc import Callable

import pytest

from python_queue import (
    Job,
    JobCancelledError,
    JobContext,
    JobEvent,
    JobEventKind,
    JobFailedError,
    JobHandle,
    JobQueue,
    JobState,
    JobStore,
    MemoryJobStore,
    QueueLifecycle,
    RetryPolicy,
)
from python_queue.jobs import MAX_DELAY_SECONDS, MAX_PRIORITY

from .support import CallTask, StepTask, wait_until


class FaultyStore(MemoryJobStore):
    """Refuses to store succeeded jobs a number of times."""

    def __init__(self, failure_count: int) -> None:
        super().__init__()
        self.remaining_failures: int = failure_count

    def update(self, job: Job) -> None:
        if job.state is JobState.SUCCEEDED and self.remaining_failures > 0:
            self.remaining_failures -= 1
            raise sqlite3.OperationalError("database is locked")
        super().update(job)


def exit_process(payload: int, context: JobContext[int, None]) -> int:
    raise SystemExit(payload)


def raise_undecodable(payload: int, context: JobContext[int, None]) -> int:
    raise ValueError("bad file \udcff")


def run_until_stopped(payload: int, context: JobContext[int, None]) -> int:
    while not context.is_stop_requested:
        # Jobs of different payloads notice a stop at different times.
        time.sleep(0.002 + 0.01 * payload)
    return 0


@pytest.mark.parametrize("function", [exit_process, raise_undecodable])
def test_a_worker_survives_any_error_of_a_task(
    store: JobStore, function: Callable[[int, JobContext[int, None]], int], caplog: pytest.LogCaptureFixture
) -> None:
    failing: CallTask = CallTask("failing", function)
    healthy: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(failing)
        queue.register(healthy)
        with pytest.raises(JobFailedError):
            _ = queue.submit(failing, 1).result(5)
        assert queue.submit(healthy, 1).result(5) == 1
    assert "failed" in caplog.text


def test_the_end_of_a_job_is_stored_again_after_a_store_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(JobQueue, "STORE_ERROR_RETRY_SECONDS", 0.001)
    task: StepTask = StepTask()
    with JobQueue(FaultyStore(2)) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        assert handle.result(5) == 1
        assert handle.job.state is JobState.SUCCEEDED
    assert task.starts == [1]


def test_a_persistent_store_error_reaches_the_waiter_and_frees_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(JobQueue, "STORE_ERROR_RETRY_SECONDS", 0.001)
    task: StepTask = StepTask()
    with JobQueue(FaultyStore(JobQueue.STORE_ATTEMPTS)) as queue:
        queue.register(task)
        with pytest.raises(sqlite3.OperationalError):
            _ = queue.submit(task, 1).result(5)
        assert queue.submit(task, 2).result(5) == 2


def test_the_longest_delay_does_not_stop_the_scheduler(store: JobStore) -> None:
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        _ = queue.submit(task, 9, delay_seconds=MAX_DELAY_SECONDS)
        assert queue.submit(task, 1).result(5) == 1
        # The scheduler has computed its wait for the delayed job by now or does so here.
        assert queue.submit(task, 2).result(5) == 2


@pytest.mark.parametrize("delay_seconds", [-1.0, MAX_DELAY_SECONDS * 2, float("inf"), float("nan")])
def test_submit_refuses_delays_out_of_range(delay_seconds: float) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(MemoryJobStore())
    queue.register(task)
    with pytest.raises(ValueError, match="delay_seconds"):
        _ = queue.submit(task, 1, delay_seconds=delay_seconds)


def test_priorities_out_of_range_are_refused(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    with pytest.raises(ValueError, match="priority"):
        _ = queue.submit(task, 1, priority=MAX_PRIORITY + 1)
    handle: JobHandle[int] = queue.submit(task, 1, priority=MAX_PRIORITY)
    with pytest.raises(ValueError, match="priority"):
        _ = queue.set_priority(handle.job_id, MAX_PRIORITY + 1)


def test_a_cancelled_job_is_not_retried(store: JobStore) -> None:
    started: threading.Event = threading.Event()
    proceed: threading.Event = threading.Event()
    runs: list[int] = []

    def fail(payload: int, context: JobContext[int, None]) -> int:
        runs.append(payload)
        started.set()
        _ = proceed.wait(5)
        raise ConnectionError("lost")

    task: CallTask = CallTask("failing", fail, retry_policy=RetryPolicy(max_attempts=3, initial_delay_seconds=0))
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        assert started.wait(5)
        _ = handle.cancel()
        proceed.set()
        with pytest.raises(JobCancelledError):
            _ = handle.result(5)
        assert handle.job.failure is not None
    assert runs == [1]


def test_a_job_outliving_its_queue_no_longer_writes_to_the_store(store: JobStore) -> None:
    started: threading.Event = threading.Event()
    proceed: threading.Event = threading.Event()
    reported: threading.Event = threading.Event()

    def outlive(payload: int, context: JobContext[int, None]) -> int:
        started.set()
        _ = proceed.wait(5)
        context.report_progress(1, 2)
        context.replace_payload(99)
        reported.set()
        return payload

    task: CallTask = CallTask("steps", outlive)
    old: JobQueue = JobQueue(store, progress_save_interval_seconds=0)
    old.register(task)
    old.start()
    handle: JobHandle[int] = old.submit(task, 1)
    assert started.wait(5)
    assert not old.stop(0)
    successor: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(successor)
        wait_until(lambda: queue.get(handle.job_id).state is JobState.SUCCEEDED)
    finished: Job | None = store.get(handle.job_id)
    proceed.set()
    assert reported.wait(5)
    assert old.stop(5)
    assert store.get(handle.job_id) == finished


def test_capacity_freed_for_a_job_is_kept_for_it(store: JobStore) -> None:
    background: CallTask = CallTask("background", run_until_stopped, resources={"device": 1})
    urgent: StepTask = StepTask("urgent", resources={"device": 2})
    started: list[str] = []
    with JobQueue(store, worker_count=3, resources={"device": 2}) as queue:
        queue.register(background)
        queue.register(urgent)
        _ = queue.subscribe(
            lambda event: started.append(event.job.task_name) if event.kind is JobEventKind.STARTED else None
        )
        for payload in range(2):
            _ = queue.submit(background, payload, is_preemptible=True)
        wait_until(lambda: len(started) == 2)
        assert queue.submit(urgent, 1, priority=10).result(5) == 1
    assert started[:3] == ["background", "background", "urgent"]


def test_only_the_jobs_that_make_room_are_interrupted(store: JobStore) -> None:
    plain: CallTask = CallTask("plain", run_until_stopped)
    device: CallTask = CallTask("device", run_until_stopped, resources={"device": 1})
    urgent: StepTask = StepTask("urgent", resources={"device": 1})
    requeued: list[str] = []
    with JobQueue(store, worker_count=2, resources={"device": 1}) as queue:
        for task in (plain, device):
            queue.register(task)
        queue.register(urgent)
        handles: list[JobHandle[int]] = [
            queue.submit(plain, 0, is_preemptible=True),
            queue.submit(device, 0, priority=1, is_preemptible=True),
        ]
        wait_until(lambda: all(handle.job.state is JobState.RUNNING for handle in handles))
        subscription = queue.subscribe(
            lambda event: requeued.append(event.job.task_name) if event.kind is JobEventKind.REQUEUED else None
        )
        assert queue.submit(urgent, 1, priority=9).result(5) == 1
        subscription.close()
    assert requeued == ["device"]


def test_a_blocked_job_does_not_keep_the_next_one_from_interrupting(store: JobStore) -> None:
    fixed: StepTask = StepTask("fixed", resources={"a": 1}, is_proceeding=False)
    background: CallTask = CallTask("background", run_until_stopped, resources={"b": 1})
    blocked: StepTask = StepTask("blocked", resources={"a": 1})
    second: StepTask = StepTask("second", resources={"b": 1})
    with JobQueue(store, worker_count=3, resources={"a": 1, "b": 1}) as queue:
        for task in (fixed, blocked, second):
            queue.register(task)
        queue.register(background)
        _ = queue.submit(fixed, 1)
        low: JobHandle[int] = queue.submit(background, 0, is_preemptible=True)
        wait_until(lambda: low.job.state is JobState.RUNNING and fixed.starts == [1])
        waiting: JobHandle[int] = queue.submit(blocked, 1, priority=10)
        assert queue.submit(second, 1, priority=5).result(5) == 1
        assert waiting.job.state is JobState.QUEUED


def test_a_listener_may_stop_the_queue() -> None:
    results: list[bool] = []
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(MemoryJobStore())
    queue.register(task)

    def stop(event: JobEvent) -> None:
        if event.kind is JobEventKind.FINISHED:
            results.append(queue.stop(5))

    _ = queue.subscribe(stop)
    queue.start()
    _ = queue.submit(task, 1)
    wait_until(lambda: results == [False])
    assert queue.lifecycle is QueueLifecycle.STOPPED
    assert queue.stop(5)


def test_orphans_of_a_stopped_queue_are_read_from_the_store(store: JobStore) -> None:
    proceed: threading.Event = threading.Event()
    task: CallTask = CallTask("waiting", lambda payload, context: int(proceed.wait(5)))
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    queue.start()
    handle: JobHandle[int] = queue.submit(task, 1)
    wait_until(lambda: handle.job.state is JobState.RUNNING)
    assert not queue.stop(0)
    assert handle.job == store.get(handle.job_id)
    proceed.set()
    assert queue.stop(5)
