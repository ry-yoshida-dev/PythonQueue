import sqlite3
import sys
import threading
import time
from collections.abc import Callable, Collection
from concurrent.futures import Future
from dataclasses import replace
from datetime import UTC, datetime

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
    JsonValue,
    MemoryJobStore,
    QueueLifecycle,
    QueueStoppedError,
    RetryPolicy,
    Serializer,
    StandardJsonSerializer,
    Task,
)
from python_queue.execution.job_board import JobBoard
from python_queue.execution.scheduler import Scheduler
from python_queue.execution.worker_pool import WorkerPool
from python_queue.jobs import MAX_DELAY_SECONDS, MAX_PRIORITY, JobId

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


class UnreadableError(Exception):
    def __str__(self) -> str:
        raise RuntimeError("no message")


def raise_unreadable(payload: int, context: JobContext[int, None]) -> int:
    raise UnreadableError


@pytest.mark.parametrize("function", [exit_process, raise_undecodable, raise_unreadable])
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
    monkeypatch.setattr(JobBoard, "STORE_ERROR_RETRY_SECONDS", 0.001)
    task: StepTask = StepTask()
    with JobQueue(FaultyStore(2)) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        assert handle.result(5) == 1
        assert handle.job.state is JobState.SUCCEEDED
    assert task.starts == [1]


def test_a_persistent_store_error_reaches_the_waiter_and_frees_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(JobBoard, "STORE_ERROR_RETRY_SECONDS", 0.001)
    task: StepTask = StepTask()
    with JobQueue(FaultyStore(WorkerPool.STORE_ATTEMPTS)) as queue:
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


def test_undecodable_progress_messages_are_escaped(store: JobStore) -> None:
    def report(payload: int, context: JobContext[int, None]) -> int:
        context.report_progress(1, message="file \udcff")
        return payload

    task: CallTask = CallTask("reporting", report)
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        assert handle.result(5) == 1
        assert handle.job.progress.message == "file \\udcff"


def test_counts_too_large_to_store_fail_the_job(store: JobStore) -> None:
    def report(payload: int, context: JobContext[int, None]) -> int:
        context.report_progress(2**63)
        return payload

    task: CallTask = CallTask("reporting", report)
    with JobQueue(store) as queue:
        queue.register(task)
        with pytest.raises(JobFailedError, match="must not exceed"):
            _ = queue.submit(task, 1).result(5)


def test_an_error_storing_progress_does_not_fail_the_job() -> None:
    class ProgressRefusingStore(MemoryJobStore):
        def update(self, job: Job) -> None:
            if job.state is JobState.RUNNING and job.progress.completed > 0:
                raise sqlite3.OperationalError("database is locked")
            super().update(job)

    def report(payload: int, context: JobContext[int, None]) -> int:
        context.report_progress(1)
        return payload

    task: CallTask = CallTask("reporting", report)
    with JobQueue(ProgressRefusingStore(), progress_save_interval_seconds=0) as queue:
        queue.register(task)
        assert queue.submit(task, 1).result(5) == 1


@pytest.mark.parametrize("kind", [JobEventKind.STARTED, JobEventKind.FINISHED])
def test_a_listener_that_exits_does_not_end_a_thread_of_the_queue(kind: JobEventKind) -> None:
    def leave(event: JobEvent) -> None:
        if event.kind is kind:
            sys.exit(1)

    task: StepTask = StepTask()
    with JobQueue(MemoryJobStore()) as queue:
        queue.register(task)
        _ = queue.subscribe(leave)
        for payload in (1, 2, 3):
            assert queue.submit(task, payload).result(5) == payload


def test_an_error_after_an_interruption_is_kept_and_logged(store: JobStore, caplog: pytest.LogCaptureFixture) -> None:
    def fail_when_stopped(payload: int, context: JobContext[int, None]) -> int:
        _ = run_until_stopped(payload, context)
        raise KeyError("cleanup")

    task: CallTask = CallTask("failing", fail_when_stopped)
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    queue.start()
    handle: JobHandle[int] = queue.submit(task, 0)
    wait_until(lambda: handle.job.state is JobState.RUNNING)
    assert queue.stop(5)
    job: Job = handle.job
    assert job.state is JobState.QUEUED and job.failure_count == 0
    assert job.failure is not None and job.failure.error_type == "builtins.KeyError"
    assert "asked to stop" in caplog.text


def test_stop_checks_its_timeout_and_accepts_an_endless_one() -> None:
    queue: JobQueue = JobQueue(MemoryJobStore())
    queue.start()
    for timeout_seconds in (-1.0, float("nan")):
        with pytest.raises(ValueError, match="timeout_seconds"):
            _ = queue.stop(timeout_seconds)
    assert queue.stop(float("inf"))


@pytest.mark.parametrize("is_cancelled_by_stop", [False, True])
def test_a_cancellation_outlives_the_queue(store: JobStore, is_cancelled_by_stop: bool) -> None:
    proceed: threading.Event = threading.Event()
    runs: list[int] = []

    def wait(payload: int, context: JobContext[int, None]) -> int:
        runs.append(payload)
        _ = proceed.wait(5)
        return payload

    task: CallTask = CallTask("waiting", wait)
    old: JobQueue = JobQueue(store)
    old.register(task)
    old.start()
    handle: JobHandle[int] = old.submit(task, 1)
    wait_until(lambda: runs == [1])
    if not is_cancelled_by_stop:
        assert handle.cancel().is_cancel_requested
    assert not old.stop(0, is_cancelling_running=is_cancelled_by_stop)
    with JobQueue(store) as queue:
        queue.register(task)
        assert queue.get(handle.job_id).state is JobState.CANCELLED
    proceed.set()
    assert old.stop(5)
    assert runs == [1]


def test_a_job_orphaned_too_often_fails(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    handle: JobHandle[int] = queue.submit(task, 1)
    assert queue.stop()
    states: list[JobState] = []
    for _ in range(3):
        # As a process that ended during the run leaves it.
        store.update(replace(queue.get(handle.job_id), state=JobState.RUNNING))
        with JobQueue(store, max_orphan_requeues=2) as successor:
            states.append(successor.get(handle.job_id).state)
    assert states == [JobState.QUEUED, JobState.QUEUED, JobState.FAILED]


def test_a_callback_of_a_future_may_wait_for_another_thread_that_uses_the_queue(store: JobStore) -> None:
    is_blocked: list[bool] = []
    called: threading.Event = threading.Event()
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)

        def use_queue_elsewhere(_: Future[int]) -> None:
            other: threading.Thread = threading.Thread(target=queue.list_jobs, daemon=True)
            other.start()
            other.join(2)
            is_blocked.append(other.is_alive())
            called.set()

        finished: JobHandle[int] = queue.submit(task, 1, delay_seconds=0.05)
        finished.future.add_done_callback(use_queue_elsewhere)
        assert called.wait(5)
        called.clear()
        cancelled: JobHandle[int] = queue.submit(task, 1, delay_seconds=60)
        cancelled.future.add_done_callback(use_queue_elsewhere)
        _ = cancelled.cancel()
        assert called.wait(5)
        called.clear()
        abandoned: JobHandle[int] = queue.submit(task, 1, delay_seconds=60)
        abandoned.future.add_done_callback(use_queue_elsewhere)
    assert called.wait(5)
    assert is_blocked == [False, False, False]


def test_stop_settles_every_waiter_though_a_callback_uses_the_queue(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    handles: list[JobHandle[int]] = [queue.submit(task, payload) for payload in range(3)]

    def cancel_next(_future: Future[int]) -> None:
        _ = handles[1].cancel()

    handles[0].future.add_done_callback(cancel_next)
    assert queue.stop()
    for handle in handles:
        with pytest.raises(QueueStoppedError):
            _ = handle.result(0)
        assert handle.job.state is JobState.QUEUED


def test_jobs_are_settled_once_the_queue_is_idle(store: JobStore) -> None:
    task: StepTask = StepTask()
    with JobQueue(store, worker_count=4) as queue:
        queue.register(task)
        for _ in range(50):
            handles: list[JobHandle[int]] = [queue.submit(task, 0) for _ in range(4)]
            assert queue.wait_until_idle(5)
            assert all(handle.is_done for handle in handles)


def test_a_shorter_stop_does_not_cut_a_longer_one_short(store: JobStore) -> None:
    proceed: threading.Event = threading.Event()
    task: CallTask = CallTask("waiting", lambda payload, context: payload if proceed.wait(5) else -1)
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    queue.start()
    handle: JobHandle[int] = queue.submit(task, 7)
    wait_until(lambda: handle.job.state is JobState.RUNNING)
    results: list[bool] = []
    longer: threading.Thread = threading.Thread(target=lambda: results.append(queue.stop(10)))
    longer.start()
    wait_until(lambda: queue.lifecycle is QueueLifecycle.STOPPING)
    assert not queue.stop(0)
    proceed.set()
    longer.join(5)
    assert results == [True]
    assert handle.result(0) == 7
    assert handle.job.state is JobState.SUCCEEDED
    assert queue.lifecycle is QueueLifecycle.STOPPED


def test_a_queue_whose_threads_cannot_start_is_stopped(store: JobStore, monkeypatch: pytest.MonkeyPatch) -> None:
    start: Callable[[threading.Thread], None] = threading.Thread.start

    def refuse_second_worker(thread: threading.Thread) -> None:
        if thread.name.endswith("worker-2"):
            raise RuntimeError("can't start new thread")
        start(thread)

    monkeypatch.setattr(threading.Thread, "start", refuse_second_worker)
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store, worker_count=2, thread_name="refused")
    queue.register(task)
    handle: JobHandle[int] = queue.submit(task, 1)
    with pytest.raises(RuntimeError, match="can't start new thread"):
        queue.start()
    assert queue.lifecycle is QueueLifecycle.STOPPED
    with pytest.raises(QueueStoppedError):
        _ = handle.result(0)
    assert handle.job.state is JobState.QUEUED
    assert not [thread for thread in threading.enumerate() if thread.name.startswith("refused")]


def test_a_job_left_running_can_be_cancelled_before_the_start(store: JobStore) -> None:
    task: StepTask = StepTask()
    old: JobQueue = JobQueue(store)
    old.register(task)
    job_id = old.submit(task, 1).job_id
    assert old.stop()
    # As a process that ended during the run leaves it.
    store.update(replace(old.get(job_id), state=JobState.RUNNING))
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    assert queue.cancel(job_id).state is JobState.CANCELLED
    with queue:
        assert queue.wait_until_idle(5)
        assert queue.get(job_id).state is JobState.CANCELLED
    assert task.starts == []


def test_a_job_whose_end_could_not_be_stored_can_be_cancelled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(JobBoard, "STORE_ERROR_RETRY_SECONDS", 0.001)
    task: StepTask = StepTask()
    with JobQueue(FaultyStore(WorkerPool.STORE_ATTEMPTS)) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        with pytest.raises(sqlite3.OperationalError):
            _ = handle.result(5)
        assert handle.job.state is JobState.RUNNING
        assert handle.cancel().state is JobState.CANCELLED


def test_a_stopped_queue_no_longer_changes_the_store(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    handle: JobHandle[int] = queue.submit(task, 1)
    cancelled: JobHandle[int] = queue.submit(task, 1)
    _ = cancelled.cancel()
    assert queue.stop()
    jobs: list[Job] = queue.list_jobs()
    with pytest.raises(QueueStoppedError):
        _ = handle.cancel()
    with pytest.raises(QueueStoppedError):
        _ = queue.set_priority(handle.job_id, 5)
    with pytest.raises(QueueStoppedError):
        _ = queue.purge(datetime.max.replace(tzinfo=UTC))
    assert queue.list_jobs() == jobs


def test_urgent_jobs_of_one_task_interrupt_together(store: JobStore) -> None:
    stopping: threading.Semaphore = threading.Semaphore(0)
    proceed: threading.Event = threading.Event()

    def end_slowly(payload: int, context: JobContext[int, None]) -> int:
        while not context.is_stop_requested:
            time.sleep(0.002)
        stopping.release()
        _ = proceed.wait(5)
        return payload

    background: CallTask = CallTask("background", end_slowly)
    urgent: StepTask = StepTask("urgent")
    with JobQueue(store, worker_count=4) as queue:
        queue.register(background)
        queue.register(urgent)
        low: list[JobHandle[int]] = [queue.submit(background, 0, is_preemptible=True) for _ in range(4)]
        wait_until(lambda: all(handle.job.state is JobState.RUNNING for handle in low))
        high: list[JobHandle[int]] = [queue.submit(urgent, payload, priority=5) for payload in range(3)]
        # None of the interrupted jobs has returned yet.
        assert all(stopping.acquire(timeout=2) for _ in high)
        # One job is left alone, as three make enough room.
        assert not stopping.acquire(timeout=0.05)
        proceed.set()
        assert [handle.result(5) for handle in high] == [0, 1, 2]


def test_the_scheduler_tries_again_after_a_store_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(JobBoard, "STORE_ERROR_RETRY_SECONDS", 0.001)

    class UnstartableStore(FaultyStore):
        def update(self, job: Job) -> None:
            if job.state is JobState.RUNNING and self.remaining_failures > 0:
                self.remaining_failures -= 1
                raise sqlite3.OperationalError("database is locked")
            super().update(job)

    task: StepTask = StepTask()
    with JobQueue(UnstartableStore(2)) as queue:
        queue.register(task)
        assert queue.submit(task, 1).result(5) == 1
    assert task.starts == [1]
    assert caplog.text.count("Scheduling jobs failed") == 2


def test_an_error_deleting_expired_jobs_does_not_stop_the_queue(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(Scheduler, "MIN_PURGE_INTERVAL_SECONDS", 0.01)
    errors: list[Exception] = [sqlite3.OperationalError("database is locked")]

    class UndeletableStore(MemoryJobStore):
        def delete(self, job_ids: Collection[JobId]) -> None:
            if job_ids and errors:
                raise errors.pop()
            super().delete(job_ids)

    task: StepTask = StepTask()
    with JobQueue(UndeletableStore(), retention_seconds=0) as queue:
        queue.register(task)
        assert queue.submit(task, 1).result(5) == 1
        wait_until(lambda: queue.list_jobs() == [])
    assert errors == []
    assert "Deleting expired jobs failed" in caplog.text


class WriteOnlySerializer(StandardJsonSerializer):
    def decode(self, text: str) -> JsonValue:
        raise LookupError("unknown format")


class UnreadableTask(Task[JsonValue, JsonValue, None]):
    """Gives a result its own serializer cannot read."""

    @property
    def name(self) -> str:
        return "unreadable"

    @property
    def payload_serializer(self) -> Serializer[JsonValue]:
        return StandardJsonSerializer()

    @property
    def result_serializer(self) -> Serializer[JsonValue]:
        return WriteOnlySerializer()

    def run(self, payload: JsonValue, context: JobContext[JsonValue, None]) -> JsonValue:
        return payload


def test_an_unreadable_result_reaches_the_waiter(store: JobStore) -> None:
    task: UnreadableTask = UnreadableTask()
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[JsonValue] = queue.submit(task, 1)
        with pytest.raises(LookupError, match="unknown format"):
            _ = handle.result(5)
        assert handle.job.state is JobState.SUCCEEDED
