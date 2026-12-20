import logging
import time
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import Thread
from typing import ClassVar

from ..events import JobEventKind
from ..jobs import Job, JobId, JobState
from ..tasks import TaskBinding
from .capacity_plan import CapacityPlan
from .job_board import JobBoard
from .lifecycle import QueueLifecycle
from .running_job import RunningJob
from .stop_reason import StopReason
from .worker_pool import WorkerPool

LOGGER: logging.Logger = logging.getLogger(__name__)


class Scheduler:
    """Thread that starts jobs when they may run, stops runs over their time limit and deletes expired jobs."""

    MAX_WAIT_SECONDS: ClassVar[float] = 3600.0
    MIN_PURGE_INTERVAL_SECONDS: ClassVar[float] = 1.0
    MAX_PURGE_INTERVAL_SECONDS: ClassVar[float] = 60.0

    def __init__(self, board: JobBoard, workers: WorkerPool, retention_seconds: float | None, thread_name: str) -> None:
        """
        Prepare the thread; it does not run before its ``start``.

        Parameters
        ----------
        board : JobBoard
            State of the queue.
        workers : WorkerPool
            Threads that run the started jobs.
        retention_seconds : float | None
            How long finished jobs are kept; forever when ``None``.
        thread_name : str
            Prefix of the name of the thread.
        """
        self._board: JobBoard = board
        self._workers: WorkerPool = workers
        self._retention_seconds: float | None = retention_seconds
        self._next_purge_at: float = 0.0
        self._last_pass_at: datetime = datetime.now(UTC)
        self.thread: Thread = Thread(target=self._run, name=f"{thread_name}-scheduler", daemon=True)

    def _run(self) -> None:
        wait_seconds: float = 0.0
        while True:
            with self._board.condition:
                while not self._board.is_schedule_requested and self._board.lifecycle is QueueLifecycle.RUNNING:
                    if not self._board.condition.wait(wait_seconds):
                        break
                if self._board.lifecycle is not QueueLifecycle.RUNNING:
                    return
                self._board.is_schedule_requested = False
                try:
                    self._stop_overdue_jobs()
                    self._start_ready_jobs()
                    self._purge_expired_jobs()
                    wait_seconds = self._seconds_to_next_pass()
                except Exception:
                    wait_seconds = self._board.STORE_ERROR_RETRY_SECONDS
                    LOGGER.exception("Scheduling jobs failed; trying again in %s seconds.", wait_seconds)
            self._board.outbox.flush()

    def _stop_overdue_jobs(self) -> None:
        now: float = time.monotonic()
        for running in self._board.running.values():
            if running.deadline is not None and running.deadline <= now:
                running.request_stop(StopReason.TIMEOUT)

    def _start_ready_jobs(self) -> None:
        now: datetime = datetime.now(UTC)
        self._last_pass_at = now
        plan: CapacityPlan = CapacityPlan(
            self._board.resources, self._board.idle_worker_count, self._board.running.values()
        )
        task_names: set[str] = set(self._board.bindings)
        waiting_task_names: set[str] = set()
        waiting_job_ids: set[JobId] = set()
        while task_names and not plan.is_exhausted:
            job: Job | None = self._board.store.find_next(task_names, now, waiting_job_ids)
            if job is None:
                break
            required: Mapping[str, int] = self._board.bindings[job.task_name].resources
            # Later jobs of a task need the same resources, so none starts before an earlier one that waits.
            if job.task_name not in waiting_task_names and plan.is_startable(required):
                self._start(job, now)
                plan.record_start(required)
            elif plan.reserve(job.priority, required):
                # The next job of the task may make room for itself in the same pass.
                waiting_task_names.add(job.task_name)
                waiting_job_ids.add(job.job_id)
            else:
                task_names.remove(job.task_name)

    def _start(self, job: Job, now: datetime) -> None:
        binding: TaskBinding = self._board.submission_bindings.get(job.job_id) or self._board.bindings[job.task_name]
        started: Job = replace(job, state=JobState.RUNNING, started_at=now)
        self._board.store.update(started)
        running: RunningJob = RunningJob(
            started, binding, self._board.record_progress, self._board.replace_payload, self._board.deliver
        )
        self._board.resources.acquire(binding.resources)
        self._board.idle_worker_count -= 1
        self._board.running[job.job_id] = running
        self._board.publish(JobEventKind.STARTED, started)
        self._workers.assign(running)

    def _purge_expired_jobs(self) -> None:
        if self._retention_seconds is None or time.monotonic() < self._next_purge_at:
            return
        interval_seconds: float = min(
            max(self._retention_seconds, self.MIN_PURGE_INTERVAL_SECONDS), self.MAX_PURGE_INTERVAL_SECONDS
        )
        self._next_purge_at = time.monotonic() + interval_seconds
        try:
            _ = self._board.purge(datetime.now(UTC) - timedelta(seconds=self._retention_seconds))
        except Exception:
            LOGGER.exception("Deleting expired jobs failed; trying again in %s seconds.", interval_seconds)

    def _seconds_to_next_pass(self) -> float:
        now: datetime = datetime.now(UTC)
        waits: list[float] = [self.MAX_WAIT_SECONDS]
        next_available_at: datetime | None = self._board.store.next_available_at(
            list(self._board.bindings), self._last_pass_at
        )
        if next_available_at is not None:
            waits.append((next_available_at - now).total_seconds())
        monotonic_now: float = time.monotonic()
        waits.extend(
            running.deadline - monotonic_now
            for running in self._board.running.values()
            if running.deadline is not None and running.stop_reason is None
        )
        if self._retention_seconds is not None:
            waits.append(self._next_purge_at - monotonic_now)
        return max(min(waits), 0.0)
