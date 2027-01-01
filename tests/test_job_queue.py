import asyncio
import threading
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from python_queue import (
    InvalidPayloadError,
    Job,
    JobCancelledError,
    JobContext,
    JobEvent,
    JobEventKind,
    JobFailedError,
    JobHandle,
    JobQueue,
    JobState,
    JobStateError,
    JobStore,
    MemoryJobStore,
    OrphanPolicy,
    QueueStoppedError,
    RetryPolicy,
    UnknownTaskError,
)
from python_queue.execution.scheduler import Scheduler
from python_queue.jobs import JobDraft, JobId

from .support import CallTask, FlakyTask, StepTask, wait_until


def test_a_job_runs_and_returns_its_result(store: JobStore) -> None:
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 3, label="three")
        assert handle.result(5) == 3
        job: Job = handle.job
    assert job.state is JobState.SUCCEEDED
    assert job.result == "3"
    assert job.label == "three"
    assert job.progress.completed == 3 and job.progress.total == 3
    assert store.get(job.job_id) == job


def test_jobs_run_by_priority_then_submission(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    handles: list[JobHandle[int]] = [
        queue.submit(task, payload, priority=priority) for payload, priority in [(1, 0), (2, 5), (3, 5), (4, 9)]
    ]
    with queue:
        for handle in handles:
            _ = handle.result(5)
    assert task.starts == [4, 2, 3, 1]


def test_cancelling_a_queued_job_settles_its_handle(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    handle: JobHandle[int] = queue.submit(task, 1)
    assert handle.cancel().state is JobState.CANCELLED
    with pytest.raises(JobCancelledError):
        _ = handle.result(1)
    with queue:
        pass
    assert task.starts == []


def test_cancelling_a_running_job_stops_a_cooperative_task(store: JobStore) -> None:
    task: StepTask = StepTask(is_proceeding=False)
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 5)
        wait_until(lambda: task.starts == [5])
        _ = handle.cancel()
        with pytest.raises(JobCancelledError):
            _ = handle.result(5)


def test_a_stop_the_task_never_sees_does_not_change_the_outcome(store: JobStore) -> None:
    task: StepTask = StepTask(is_cooperative=False, is_proceeding=False)
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 2)
        wait_until(lambda: task.starts == [2])
        _ = handle.cancel()
        task.allow(None)
        assert handle.result(5) == 2
    assert handle.job.state is JobState.SUCCEEDED


def test_a_higher_priority_job_interrupts_a_preemptible_one_which_resumes(store: JobStore) -> None:
    background: StepTask = StepTask("background", resources={"device": 1}, is_proceeding=False)
    urgent: StepTask = StepTask("urgent", resources={"device": 1})
    with JobQueue(store, worker_count=2, resources={"device": 1}) as queue:
        queue.register(background)
        queue.register(urgent)
        long_job: JobHandle[int] = queue.submit(background, 5, is_preemptible=True)
        wait_until(lambda: background.starts == [5])
        background.allow(2)
        wait_until(lambda: long_job.job.progress.completed == 2)
        urgent_job: JobHandle[int] = queue.submit(urgent, 1, priority=10)
        assert urgent_job.result(5) == 1
        background.allow(None)
        assert long_job.result(5) == 3
    # The second run starts from the payload replaced by the first: the steps that remained.
    assert background.starts == [5, 3]
    assert long_job.job.state is JobState.SUCCEEDED


def test_non_preemptible_jobs_are_not_interrupted(store: JobStore) -> None:
    background: StepTask = StepTask("background", resources={"device": 1}, is_proceeding=False)
    urgent: StepTask = StepTask("urgent", resources={"device": 1})
    with JobQueue(store, worker_count=2, resources={"device": 1}) as queue:
        queue.register(background)
        queue.register(urgent)
        first: JobHandle[int] = queue.submit(background, 2)
        wait_until(lambda: background.starts == [2])
        second: JobHandle[int] = queue.submit(urgent, 1, priority=10)
        background.allow(None)
        assert first.result(5) == 2
        assert second.result(5) == 1
    assert background.starts == [2]


def test_resources_limit_how_many_jobs_run_at_once(store: JobStore) -> None:
    task: StepTask = StepTask(resources={"connection": 1}, is_proceeding=False)
    free: StepTask = StepTask("free")
    with JobQueue(store, worker_count=4, resources={"connection": 2}) as queue:
        queue.register(task)
        queue.register(free)
        handles: list[JobHandle[int]] = [queue.submit(task, 1) for _ in range(4)]
        wait_until(lambda: len(task.starts) == 2)
        # A task that needs no resource still finds an idle worker.
        assert queue.submit(free, 1).result(5) == 1
        task.allow(None)
        for handle in handles:
            _ = handle.result(5)
    assert task.max_active_count == 2


def test_register_validates_resources() -> None:
    queue: JobQueue = JobQueue(MemoryJobStore(), resources={"connection": 1})
    with pytest.raises(ValueError, match="Unknown resource"):
        queue.register(StepTask(resources={"device": 1}))
    with pytest.raises(ValueError, match="exceed"):
        queue.register(StepTask(resources={"connection": 2}))
    queue.register(StepTask())
    with pytest.raises(ValueError, match="registered"):
        queue.register(StepTask())


def test_failed_jobs_are_retried_after_a_delay(store: JobStore) -> None:
    task: FlakyTask = FlakyTask(RetryPolicy(max_attempts=3, initial_delay_seconds=0.01))
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[str] = queue.submit(task, 3)
        assert handle.result(5) == "done after 3"
    assert task.attempts == [1, 2, 3]
    assert handle.job.failure_count == 2


def test_a_job_fails_once_attempts_run_out(store: JobStore) -> None:
    task: FlakyTask = FlakyTask(RetryPolicy(max_attempts=2, initial_delay_seconds=0.01))
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[str] = queue.submit(task, 5)
        with pytest.raises(JobFailedError, match="attempt 2"):
            _ = handle.result(5)
    job: Job = handle.job
    assert job.state is JobState.FAILED and job.failure_count == 2
    assert job.failure is not None and job.failure.error_type == "builtins.ConnectionError"


def test_errors_that_are_not_retryable_fail_at_once(store: JobStore) -> None:
    policy: RetryPolicy = RetryPolicy(max_attempts=3, initial_delay_seconds=0.01, retryable_errors=(ConnectionError,))
    task: FlakyTask = FlakyTask(policy, error_type=KeyError)
    with JobQueue(store) as queue:
        queue.register(task)
        with pytest.raises(JobFailedError):
            _ = queue.submit(task, 2).result(5)
    assert task.attempts == [1]


def test_a_delayed_job_waits(store: JobStore) -> None:
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1, delay_seconds=0.2)
        assert handle.job.state is JobState.QUEUED
        assert handle.result(5) == 1
    job: Job = handle.job
    assert job.started_at is not None and job.started_at - job.created_at >= timedelta(seconds=0.2)


def test_partial_results_and_events_arrive_in_order(store: JobStore) -> None:
    task: StepTask = StepTask()
    partials: list[int] = []
    events: list[JobEventKind] = []
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    subscription = queue.subscribe(lambda event: events.append(event.kind))
    with queue:
        handle: JobHandle[int] = queue.submit(task, 3, partial_listener=partials.append)
        _ = handle.result(5)
    subscription.close()
    assert partials == [3, 2, 1]
    assert events == [
        JobEventKind.SUBMITTED,
        JobEventKind.STARTED,
        JobEventKind.PROGRESSED,
        JobEventKind.PROGRESSED,
        JobEventKind.PROGRESSED,
        JobEventKind.FINISHED,
    ]


def test_a_failing_listener_does_not_stop_the_queue(store: JobStore) -> None:
    def fail(event: JobEvent) -> None:
        raise RuntimeError(f"listener broke on {event.kind}")

    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        _ = queue.subscribe(fail)
        assert queue.submit(task, 2).result(5) == 2


def test_orphaned_jobs_are_requeued_or_failed(store: JobStore) -> None:
    now: datetime = datetime.now(UTC)
    for job_id in ("1", "2"):
        job: Job = store.insert(
            JobDraft(
                job_id=JobId(job_id),
                task_name="steps",
                payload="2",
                label="",
                priority=0,
                is_preemptible=False,
                created_at=now,
                available_at=now,
            )
        )
        store.update(replace(job, state=JobState.RUNNING, started_at=now))
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        wait_until(lambda: all(job.state is JobState.SUCCEEDED for job in queue.list_jobs()))
    assert task.starts == [2, 2]

    other: Job | None = store.get(JobId("1"))
    assert other is not None
    store.update(replace(other, state=JobState.RUNNING, finished_at=None))
    with JobQueue(store, orphan_policy=OrphanPolicy.FAIL) as queue:
        failed: Job = queue.get(JobId("1"))
    assert failed.state is JobState.FAILED
    assert failed.failure is not None and failed.failure.error_type == "OrphanedJob"


def test_stopping_requeues_running_jobs_and_releases_waiters(store: JobStore) -> None:
    task: StepTask = StepTask(is_proceeding=False)
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    queue.start()
    running: JobHandle[int] = queue.submit(task, 3, is_preemptible=False)
    waiting: JobHandle[int] = queue.submit(task, 1)
    wait_until(lambda: task.starts == [3])
    assert queue.stop(5)
    for handle in (running, waiting):
        with pytest.raises(QueueStoppedError):
            _ = handle.result(1)
    states: list[JobState] = [job.state for job in queue.list_jobs()]
    assert states == [JobState.QUEUED, JobState.QUEUED]
    with pytest.raises(QueueStoppedError):
        _ = queue.submit(task, 1)


def test_stopping_can_cancel_running_jobs(store: JobStore) -> None:
    task: StepTask = StepTask(is_proceeding=False)
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    queue.start()
    handle: JobHandle[int] = queue.submit(task, 3)
    wait_until(lambda: task.starts == [3])
    assert queue.stop(5, is_cancelling_running=True)
    with pytest.raises(JobCancelledError):
        _ = handle.result(1)


def test_submit_refuses_tasks_that_are_not_registered() -> None:
    queue: JobQueue = JobQueue(MemoryJobStore())
    queue.register(StepTask())
    with pytest.raises(UnknownTaskError):
        _ = queue.submit(StepTask(), 1)
    with pytest.raises(UnknownTaskError):
        _ = queue.submit_encoded("missing", "1")


def test_submit_encoded_validates_the_payload(store: JobStore) -> None:
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        with pytest.raises(InvalidPayloadError):
            _ = queue.submit_encoded("steps", '"not a number"')
        job: Job = queue.submit_encoded("steps", "2", priority=3)
        wait_until(lambda: queue.get(job.job_id).state is JobState.SUCCEEDED)
        assert queue.read_result(task, job.job_id) == 2


def test_read_result_requires_a_succeeded_job_of_the_task(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    handle: JobHandle[int] = queue.submit(task, 1)
    with pytest.raises(JobStateError):
        _ = queue.read_result(task, handle.job_id)
    with pytest.raises(UnknownTaskError):
        _ = queue.read_result(StepTask("other"), handle.job_id)


def test_set_priority_reorders_queued_jobs(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    first: JobHandle[int] = queue.submit(task, 1)
    second: JobHandle[int] = queue.submit(task, 2)
    assert queue.set_priority(second.job_id, 5).priority == 5
    with queue:
        _ = first.result(5)
        _ = second.result(5)
        with pytest.raises(JobStateError):
            _ = queue.set_priority(first.job_id, 1)
    assert task.starts == [2, 1]


def test_purge_deletes_finished_jobs(store: JobStore) -> None:
    task: StepTask = StepTask()
    deleted: list[JobId] = []
    with JobQueue(store) as queue:
        queue.register(task)
        _ = queue.subscribe(
            lambda event: deleted.append(event.job.job_id) if event.kind is JobEventKind.DELETED else None
        )
        done: JobHandle[int] = queue.submit(task, 1)
        _ = done.result(5)
        waiting: JobHandle[int] = queue.submit(task, 1, delay_seconds=60)
        assert queue.purge(datetime.now(UTC) + timedelta(seconds=1)) == 1
        assert [job.job_id for job in queue.list_jobs()] == [waiting.job_id]
    assert deleted == [done.job_id]


def test_progress_is_visible_while_running(store: JobStore) -> None:
    task: StepTask = StepTask(is_proceeding=False)
    with JobQueue(store, progress_save_interval_seconds=0) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 100)
        wait_until(lambda: task.starts == [100])
        stepped: threading.Event = threading.Event()
        _ = queue.subscribe(lambda event: stepped.set() if event.kind is JobEventKind.PROGRESSED else None)
        task.allow(1)
        assert stepped.wait(5)
        progress = queue.get(handle.job_id).progress
        assert progress.total == 100 and progress.completed >= 1
        stored: Job | None = store.get(handle.job_id)
        assert stored is not None and stored.progress.completed >= 1
        task.allow(None)


def test_stop_is_safe_to_repeat_before_and_after_start() -> None:
    unstarted: JobQueue = JobQueue(MemoryJobStore())
    assert unstarted.stop() and unstarted.stop()
    with pytest.raises(QueueStoppedError):
        unstarted.start()
    started: JobQueue = JobQueue(MemoryJobStore())
    started.start()
    assert started.stop() and started.stop()


def test_small_jobs_do_not_overtake_one_that_waits_for_several_units(store: JobStore) -> None:
    releases: list[threading.Event] = [threading.Event() for _ in range(4)]
    started: list[str] = []

    def wait(payload: int, context: JobContext[int, None]) -> int:
        _ = releases[payload].wait(5)
        return payload

    small: CallTask = CallTask("small", wait, resources={"device": 1})
    large: StepTask = StepTask("large", resources={"device": 2})
    free: StepTask = StepTask("free")
    with JobQueue(store, worker_count=4, resources={"device": 2}) as queue:
        queue.register(small)
        queue.register(large)
        queue.register(free)
        _ = queue.subscribe(
            lambda event: started.append(event.job.task_name) if event.kind is JobEventKind.STARTED else None
        )
        smalls: list[JobHandle[int]] = [queue.submit(small, payload) for payload in range(4)]
        wait_until(lambda: len(started) == 2)
        big: JobHandle[int] = queue.submit(large, 1, priority=10)
        releases[0].set()
        assert smalls[0].result(5) == 0
        # The worker kept free by the waiting job still serves jobs that need no unit.
        assert queue.submit(free, 1).result(5) == 1
        for release in releases:
            release.set()
        assert big.result(5) == 1
        assert queue.wait_until_idle(5)
    assert started == ["small", "small", "free", "large", "small", "small"]


def test_a_run_over_its_time_limit_fails_and_is_retried(store: JobStore) -> None:
    attempts: list[int] = []

    def run(payload: int, context: JobContext[int, None]) -> int:
        attempts.append(context.attempt_number)
        wait_until(lambda: context.is_stop_requested)
        return payload

    policy: RetryPolicy = RetryPolicy(max_attempts=2, initial_delay_seconds=0)
    task: CallTask = CallTask("slow", run, retry_policy=policy, time_limit_seconds=0.02)
    with JobQueue(store) as queue:
        queue.register(task)
        with pytest.raises(JobFailedError, match="time limit"):
            _ = queue.submit(task, 1).result(5)
        with pytest.raises(ValueError, match="time limit"):
            queue.register(CallTask("invalid", run, time_limit_seconds=0))
    assert attempts == [1, 2]


def test_failed_and_cancelled_jobs_can_be_retried(store: JobStore) -> None:
    is_broken: threading.Event = threading.Event()
    is_broken.set()

    def run(payload: int, context: JobContext[int, None]) -> int:
        if is_broken.is_set():
            raise ConnectionError("down")
        return payload

    task: CallTask = CallTask("job", run)
    queue: JobQueue = JobQueue(store)
    queue.register(task)
    cancelled: JobHandle[int] = queue.submit(task, 1)
    with pytest.raises(JobStateError):
        _ = queue.retry(cancelled.job_id)
    _ = cancelled.cancel()
    with queue:
        failed: JobHandle[int] = queue.submit(task, 2)
        with pytest.raises(JobFailedError):
            _ = failed.result(5)
        is_broken.clear()
        for handle in (cancelled, failed):
            job: Job = queue.retry(handle.job_id)
            assert job.state is JobState.QUEUED and job.failure_count == 0 and job.finished_at is None
        assert queue.wait_until_idle(5)
        assert [queue.read_result(task, handle.job_id) for handle in (cancelled, failed)] == [1, 2]
    with pytest.raises(QueueStoppedError):
        _ = queue.retry(failed.job_id)


def test_waiting_until_idle_covers_delayed_jobs_and_ends_with_the_queue(store: JobStore) -> None:
    task: StepTask = StepTask()
    queue: JobQueue = JobQueue(store)
    with queue:
        queue.register(task)
        assert queue.wait_until_idle(0)
        _ = queue.submit(task, 1, delay_seconds=0.05)
        assert not queue.wait_until_idle(0)
        assert queue.wait_until_idle(5)
        assert task.starts == [1]
        _ = queue.submit(task, 1, delay_seconds=60)
        stopper: threading.Timer = threading.Timer(0.02, queue.stop)
        stopper.start()
        with pytest.raises(QueueStoppedError):
            _ = queue.wait_until_idle()
        stopper.join()


def test_finished_jobs_are_deleted_after_their_retention(store: JobStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Scheduler, "MIN_PURGE_INTERVAL_SECONDS", 0.01)
    task: StepTask = StepTask()
    with JobQueue(store, retention_seconds=0.02) as queue:
        queue.register(task)
        assert queue.submit(task, 1).result(5) == 1
        waiting: JobHandle[int] = queue.submit(task, 1, delay_seconds=60)
        wait_until(lambda: [job.job_id for job in queue.list_jobs()] == [waiting.job_id])
    with pytest.raises(ValueError, match="retention_seconds"):
        _ = JobQueue(store, retention_seconds=-1)


def test_a_result_can_be_awaited(store: JobStore) -> None:
    task: StepTask = StepTask()
    failing: FlakyTask = FlakyTask(RetryPolicy())
    with JobQueue(store) as queue:
        queue.register(task)
        queue.register(failing)
        assert asyncio.run(queue.submit(task, 2).result_async()) == 2
        with pytest.raises(JobFailedError, match="attempt 1"):
            _ = asyncio.run(queue.submit(failing, 2).result_async())


def test_cancelling_the_wait_for_a_result_keeps_the_job(store: JobStore) -> None:
    task: StepTask = StepTask(is_proceeding=False)

    async def give_up(handle: JobHandle[int]) -> None:
        async with asyncio.timeout(0.01):
            _ = await handle.result_async()

    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        with pytest.raises(TimeoutError):
            asyncio.run(give_up(handle))
        task.allow(None)
        assert handle.result(5) == 1


def test_an_error_of_a_run_over_its_time_limit_counts_as_the_time_limit(store: JobStore) -> None:
    def run(payload: int, context: JobContext[int, None]) -> int:
        wait_until(lambda: context.is_stop_requested)
        raise OSError("connection lost")

    task: CallTask = CallTask("slow", run, time_limit_seconds=0.02)
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        with pytest.raises(JobFailedError, match="time limit"):
            _ = handle.result(5)
    assert handle.job.failure is not None
    assert handle.job.failure.error_type.endswith("TimeoutError")


def test_an_error_after_a_cancellation_is_kept(store: JobStore) -> None:
    def run(payload: int, context: JobContext[int, None]) -> int:
        wait_until(lambda: context.is_stop_requested)
        raise OSError("connection lost")

    task: CallTask = CallTask("stubborn", run)
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        wait_until(lambda: handle.job.state is JobState.RUNNING)
        _ = handle.cancel()
        with pytest.raises(JobCancelledError):
            _ = handle.result(5)
    assert handle.job.state is JobState.CANCELLED
    assert handle.job.failure is not None
    assert handle.job.failure.message == "connection lost"


@pytest.mark.parametrize(("interval_seconds", "saved_steps"), [(0.0, [1, 2, 3]), (1000.0, [])])
def test_progress_is_stored_once_per_interval_but_always_published(
    interval_seconds: float, saved_steps: list[int]
) -> None:
    saved: list[int] = []
    published: list[int] = []

    class RecordingStore(MemoryJobStore):
        def update(self, job: Job) -> None:
            if job.state is JobState.RUNNING and job.progress.completed not in (0, *saved):
                saved.append(job.progress.completed)
            super().update(job)

    def run(payload: int, context: JobContext[int, None]) -> int:
        for step in range(payload):
            context.report_progress(step + 1, payload)
        return payload

    def note(event: JobEvent) -> None:
        if event.kind is JobEventKind.PROGRESSED:
            published.append(event.job.progress.completed)

    task: CallTask = CallTask("counting", run)
    with JobQueue(RecordingStore(), progress_save_interval_seconds=interval_seconds) as queue:
        queue.register(task)
        _ = queue.subscribe(note)
        assert queue.submit(task, 3).result(5) == 3
        assert queue.wait_until_idle(5)
    assert saved == saved_steps
    assert published == [1, 2, 3]


def test_a_changed_priority_of_a_running_job_outlives_its_run(store: JobStore) -> None:
    task: StepTask = StepTask(is_proceeding=False)
    with JobQueue(store) as queue:
        queue.register(task)
        handle: JobHandle[int] = queue.submit(task, 1)
        wait_until(lambda: handle.job.state is JobState.RUNNING)
        _ = queue.set_priority(handle.job_id, 7)
        task.allow(None)
        _ = handle.result(5)
        assert handle.job.priority == 7


def test_a_closed_subscription_receives_nothing_more(store: JobStore) -> None:
    received: list[JobEvent] = []
    task: StepTask = StepTask()
    with JobQueue(store) as queue:
        queue.register(task)
        with queue.subscribe(received.append):
            _ = queue.submit(task, 1).result(5)
            assert queue.wait_until_idle(5)
        count: int = len(received)
        assert count > 0
        _ = queue.submit(task, 1).result(5)
        assert queue.wait_until_idle(5)
    assert len(received) == count
