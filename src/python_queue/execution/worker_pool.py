import logging
import time
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from queue import SimpleQueue
from threading import Thread
from typing import ClassVar

from ..jobs import Job, JobFailure, JobState
from ..tasks import RetryPolicy
from .job_board import JobBoard
from .lifecycle import QueueLifecycle
from .running_job import RunningJob
from .stop_reason import StopReason

LOGGER: logging.Logger = logging.getLogger(__name__)


class WorkerPool:
    """Threads that run the jobs the scheduler started, and decide how each run ends."""

    STORE_ATTEMPTS: ClassVar[int] = 5

    def __init__(self, board: JobBoard, worker_count: int, thread_name: str) -> None:
        """
        Prepare the threads; none runs before ``start``.

        Parameters
        ----------
        board : JobBoard
            State of the queue.
        worker_count : int
            Threads, each running one job at a time.
        thread_name : str
            Prefix of the names of the threads.
        """
        self._board: JobBoard = board
        self._work: SimpleQueue[RunningJob | None] = SimpleQueue()
        self.threads: tuple[Thread, ...] = tuple(
            Thread(target=self._run_worker, name=f"{thread_name}-worker-{number}", daemon=True)
            for number in range(1, worker_count + 1)
        )

    def start(self) -> None:
        """Start the threads."""
        for thread in self.threads:
            thread.start()

    def assign(self, running: RunningJob) -> None:
        """
        Let the next idle thread run a job.

        Parameters
        ----------
        running : RunningJob
            Job that holds a worker and its resources.
        """
        self._work.put(running)

    def request_end(self) -> None:
        """Let every thread end after the jobs assigned so far."""
        for _ in self.threads:
            self._work.put(None)

    def _run_worker(self) -> None:
        while (running := self._work.get()) is not None:
            self._execute(running)

    def _execute(self, running: RunningJob) -> None:
        try:
            result: str = running.binding.run(running.job.payload, running)
        except BaseException as error:
            # Even SystemExit ends only the job: a worker that died would never take another one.
            if running.observed_stop_reason is None:
                LOGGER.exception("Job %s of the task %r failed.", running.job_id, running.binding.name)
            else:
                LOGGER.warning(
                    "Job %s of the task %r raised after it was asked to stop.",
                    running.job_id,
                    running.binding.name,
                    exc_info=True,
                )
            self._conclude(running, partial(self._end_with_error, running, error))
        else:
            self._conclude(running, partial(self._end_with_result, running, result))
        self._board.outbox.flush()

    def _conclude(self, running: RunningJob, end: Callable[[], None]) -> None:
        for remaining_attempts in reversed(range(self.STORE_ATTEMPTS)):
            with self._board.condition:
                # Once stopped, the caller may have closed the store; the job stays running there, as an orphan.
                if self._board.lifecycle is QueueLifecycle.STOPPED:
                    self._board.release(running)
                    return
                try:
                    end()
                except Exception as error:
                    LOGGER.exception(
                        "Storing the end of job %s failed; %s attempts remain.", running.job_id, remaining_attempts
                    )
                    if remaining_attempts == 0:
                        self._board.release(running)
                        self._board.give_up(running.job_id, error)
                        return
                else:
                    self._board.release(running)
                    return
            time.sleep(self._board.STORE_ERROR_RETRY_SECONDS)

    def _end_with_result(self, running: RunningJob, result: str) -> None:
        job: Job = running.job
        now: datetime = datetime.now(UTC)
        match running.observed_stop_reason:
            case None:
                self._board.finish(replace(job, state=JobState.SUCCEEDED, finished_at=now, result=result, failure=None))
            case StopReason.CANCEL:
                self._board.finish(replace(job, state=JobState.CANCELLED, finished_at=now))
            case StopReason.INTERRUPT:
                self._board.requeue(job)
            case StopReason.TIMEOUT:
                self._fail(running, self._timeout_error(running))

    def _end_with_error(self, running: RunningJob, error: BaseException) -> None:
        job: Job = running.job
        match running.observed_stop_reason:
            case None:
                self._fail(running, error)
            case StopReason.CANCEL:
                failure: JobFailure = JobFailure.from_exception(error)
                self._board.finish(
                    replace(job, state=JobState.CANCELLED, finished_at=datetime.now(UTC), failure=failure)
                )
            case StopReason.INTERRUPT:
                self._board.requeue(replace(job, failure=JobFailure.from_exception(error)))
            case StopReason.TIMEOUT:
                timeout_error: TimeoutError = self._timeout_error(running)
                timeout_error.__cause__ = error
                self._fail(running, timeout_error)

    @staticmethod
    def _timeout_error(running: RunningJob) -> TimeoutError:
        return TimeoutError(f"The run exceeded its time limit of {running.binding.time_limit_seconds} seconds.")

    def _fail(self, running: RunningJob, error: BaseException) -> None:
        now: datetime = datetime.now(UTC)
        policy: RetryPolicy = running.binding.retry_policy
        job: Job = replace(
            running.job, failure_count=running.job.failure_count + 1, failure=JobFailure.from_exception(error)
        )
        if not policy.is_retrying(error, job.failure_count):
            self._board.finish(replace(job, state=JobState.FAILED, finished_at=now))
        elif running.stop_reason is StopReason.CANCEL:
            self._board.finish(replace(job, state=JobState.CANCELLED, finished_at=now))
        else:
            delay: timedelta = timedelta(seconds=policy.delay_seconds(job.failure_count))
            self._board.requeue(replace(job, available_at=now + delay))
