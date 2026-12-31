import logging
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from threading import TIMEOUT_MAX, Thread, current_thread
from types import MappingProxyType, TracebackType
from typing import ClassVar, Self

from ..dispatch import Dispatcher, InlineDispatcher
from ..events import JobEvent, JobEventKind, Subscription
from ..exceptions import InvalidPayloadError, JobStateError, QueueStoppedError, UnknownTaskError
from ..jobs import (
    MAX_DELAY_SECONDS,
    MAX_PRIORITY,
    MIN_PRIORITY,
    Job,
    JobDraft,
    JobFailure,
    JobId,
    JobProgress,
    JobQuery,
    JobState,
)
from ..storage import JobStore
from ..tasks import Task, TaskBinding
from .job_board import JobBoard
from .job_handle import JobHandle
from .lifecycle import QueueLifecycle
from .orphan_policy import OrphanPolicy
from .resource_pool import ResourcePool
from .result_promise import ResultPromise
from .running_job import RunningJob
from .scheduler import Scheduler
from .stop_reason import StopReason
from .worker_pool import WorkerPool

LOGGER: logging.Logger = logging.getLogger(__name__)


class JobQueue:
    """
    Runs jobs of registered tasks on worker threads, highest priority first, and keeps them in a store.

    Scheduling: a queued job starts when a worker is idle, the job is available (its delay or retry wait has passed)
    and the resources its task needs are free. Among startable jobs the highest priority wins, then the oldest. A job
    that cannot start may interrupt preemptible running jobs of lower priority when that frees what it needs; they are
    queued again at their place and resume from their last stored payload. Resources a waiting job needs are kept for
    it as they become free, so jobs after it cannot overtake it by taking them, even if units stay unused meanwhile.

    Stops are cooperative: cancelling or interrupting a running job asks its task to return at its next check of
    ``JobContext.is_stop_requested``. A task that never sees the request finishes normally. A task that sees it may
    return, or raise, to stop. A cancelled job is never retried, whether or not its task saw the request, not even by
    a later queue. A run over the time limit of its task is stopped the same way and counts as failed.

    A store belongs to one queue at a time: ``start`` treats every job the store shows as running as left behind, so
    two queues sharing a store would run each other's jobs twice.

    Listeners receive a ``JobEvent`` for every change, in order, through their dispatcher. Every method is
    thread-safe. Call ``start`` to run jobs and ``stop`` before the process exits, or use the queue as a context
    manager.
    """

    DEFAULT_STOP_TIMEOUT_SECONDS: ClassVar[float] = 30.0

    def __init__(
        self,
        store: JobStore,
        *,
        worker_count: int = 1,
        resources: Mapping[str, int] = MappingProxyType({}),
        dispatcher: Dispatcher | None = None,
        orphan_policy: OrphanPolicy = OrphanPolicy.REQUEUE,
        max_orphan_requeues: int = 5,
        progress_save_interval_seconds: float = 1.0,
        retention_seconds: float | None = None,
        thread_name: str = "job-queue",
    ) -> None:
        """
        Prepare a queue; no thread runs before ``start``.

        Parameters
        ----------
        store : JobStore
            Store of the jobs, used by no other queue; the caller keeps ownership and closes it after ``stop``.
        worker_count : int, optional
            Jobs that run at the same time at most.
        resources : Mapping[str, int], optional
            Units of each named resource tasks may hold, e.g. ``{"database": 4}``; none by default.
        dispatcher : Dispatcher | None, optional
            Where listeners run unless they name their own; an ``InlineDispatcher`` when ``None``.
        orphan_policy : OrphanPolicy, optional
            What ``start`` does with jobs the store shows as running.
        max_orphan_requeues : int, optional
            Times one job may be queued again by ``OrphanPolicy.REQUEUE``; after that it fails, so that a job that
            kills its process does not do so forever.
        progress_save_interval_seconds : float, optional
            Shortest time between two stores of the progress of one running job; every report is still published.
        retention_seconds : float | None, optional
            How long finished jobs are kept before they are deleted; until ``purge`` when ``None``.
        thread_name : str, optional
            Prefix of the names of the threads, for logs and debuggers.

        Raises
        ------
        ValueError
            If ``worker_count`` or a resource capacity is below 1, ``max_orphan_requeues`` or the save interval is
            negative, or ``retention_seconds`` is negative or exceeds ten years.
        """
        if worker_count < 1:
            raise ValueError(f"worker_count must be at least 1, got {worker_count}.")
        if max_orphan_requeues < 0:
            raise ValueError(f"max_orphan_requeues must not be negative, got {max_orphan_requeues}.")
        if not progress_save_interval_seconds >= 0:
            raise ValueError(
                f"progress_save_interval_seconds must not be negative, got {progress_save_interval_seconds}."
            )
        if retention_seconds is not None and not 0 <= retention_seconds <= MAX_DELAY_SECONDS:
            raise ValueError(f"retention_seconds must lie in [0, {MAX_DELAY_SECONDS}], got {retention_seconds}.")
        self._dispatcher: Dispatcher = dispatcher or InlineDispatcher()
        self._orphan_policy: OrphanPolicy = orphan_policy
        self._max_orphan_requeues: int = max_orphan_requeues
        self._board: JobBoard = JobBoard(store, ResourcePool(resources), worker_count, progress_save_interval_seconds)
        self._workers: WorkerPool = WorkerPool(self._board, worker_count, thread_name)
        self._scheduler: Scheduler = Scheduler(self._board, self._workers, retention_seconds, thread_name)
        # One entry per call of ``stop`` that waits.
        self._stop_deadlines: list[float] = []

    @property
    def lifecycle(self) -> QueueLifecycle:
        """
        Phase of the queue.

        Returns
        -------
        QueueLifecycle
            Current phase.
        """
        return self._board.lifecycle

    @property
    def task_names(self) -> frozenset[str]:
        """
        Names of the registered tasks.

        Returns
        -------
        frozenset[str]
            Task names.
        """
        with self._board.condition:
            return frozenset(self._board.bindings)

    @property
    def resource_capacities(self) -> Mapping[str, int]:
        """
        Units of each named resource.

        Returns
        -------
        Mapping[str, int]
            Capacity by resource name.
        """
        return self._board.resources.capacities

    def register[PayloadT, ResultT, PartialT](self, task: Task[PayloadT, ResultT, PartialT]) -> None:
        """
        Make a task runnable; its stored jobs start once the queue runs.

        Parameters
        ----------
        task : Task[PayloadT, ResultT, PartialT]
            Task to register.

        Raises
        ------
        ValueError
            If another task has the name, or the task needs resources the queue lacks.
        QueueStoppedError
            If the queue is stopping or stopped.
        """
        binding: TaskBinding = TaskBinding.from_task(task)
        with self._board.condition:
            self._board.require_accepting()
            if binding.name in self._board.bindings:
                raise ValueError(f"A task named {binding.name!r} is registered.")
            self._board.resources.validate(binding.resources)
            self._board.bindings[binding.name] = binding
            self._board.request_schedule()

    def start(self) -> None:
        """
        Deal with orphaned jobs and start running jobs.

        Raises
        ------
        QueueStoppedError
            If the queue was stopped.
        RuntimeError
            If the queue already runs, or the system cannot start a thread; the queue is stopped in the latter case.
        """
        thread_error: Exception | None = None
        with self._board.condition:
            if not self._board.lifecycle.is_accepting:
                raise QueueStoppedError("A stopped queue cannot start again.")
            if self._board.lifecycle is QueueLifecycle.RUNNING:
                raise RuntimeError("The queue already runs.")
            self._recover_orphans()
            self._board.lifecycle = QueueLifecycle.RUNNING
            try:
                self._scheduler.thread.start()
                self._workers.start()
            except Exception as error:
                # Ended before the lock is released, so that no job is given to a missing worker.
                self._begin_stop(is_cancelling_running=False)
                thread_error = error
            else:
                self._board.request_schedule()
        if thread_error is not None:
            _ = self.stop()
            raise thread_error
        self._board.flush()

    def stop(
        self, timeout_seconds: float = DEFAULT_STOP_TIMEOUT_SECONDS, *, is_cancelling_running: bool = False
    ) -> bool:
        """
        Stop running jobs and wait for the threads; queued jobs stay in the store for a later queue.

        Waiters on unfinished jobs get ``QueueStoppedError``. Calling ``stop`` again only waits again. While several
        calls wait, running jobs may finish until the latest of their timeouts; a call that ends earlier returns False
        and leaves the queue stopping. A listener or task may call it on a thread of the queue; that thread is not
        waited for, so the result is False.

        Parameters
        ----------
        timeout_seconds : float, optional
            Longest wait for running jobs to return. A job still running afterwards is left to its daemon thread and
            no longer stored; the store shows it as running, and the next queue deals with it by its orphan policy.
        is_cancelling_running : bool, optional
            Whether running jobs are cancelled instead of interrupted and queued again.

        Returns
        -------
        bool
            Whether every thread ended in time.

        Raises
        ------
        ValueError
            If ``timeout_seconds`` is negative.
        """
        self._require_timeout(timeout_seconds)
        with self._board.condition:
            match self._board.lifecycle:
                case QueueLifecycle.CREATED:
                    self._end()
                case QueueLifecycle.RUNNING:
                    self._begin_stop(is_cancelling_running)
                case QueueLifecycle.STOPPING | QueueLifecycle.STOPPED:
                    pass
            deadline: float = time.monotonic() + timeout_seconds
            self._stop_deadlines.append(deadline)
        threads: tuple[Thread, ...] = (self._scheduler.thread, *self._workers.threads)
        is_ended: bool = False
        is_waited: bool = False
        try:
            for thread in threads:
                if thread.is_alive() and thread is not current_thread():
                    thread.join(min(max(deadline - time.monotonic(), 0.0), TIMEOUT_MAX))
            is_ended = not any(thread.is_alive() for thread in threads)
            is_waited = True
        finally:
            with self._board.condition:
                self._stop_deadlines.remove(deadline)
                if is_waited and (is_ended or all(other <= deadline for other in self._stop_deadlines)):
                    # Jobs still running may no longer write to the store, which another queue may use by now.
                    self._board.running.clear()
                    self._end()
        self._board.flush()
        return is_ended

    def wait_until_idle(self, timeout_seconds: float | None = None) -> bool:
        """
        Wait until every job of the registered tasks finished, e.g. to let the work end before ``stop``.

        Delayed jobs and retries count as unfinished. Do not call it from a task or a listener, whose own job or
        thread it may wait for.

        Parameters
        ----------
        timeout_seconds : float | None, optional
            Longest wait; no limit when ``None``.

        Returns
        -------
        bool
            Whether the queue became idle in time.

        Raises
        ------
        ValueError
            If ``timeout_seconds`` is negative.
        QueueStoppedError
            If the queue is stopping or stopped, or stops during the wait.
        """
        if timeout_seconds is not None:
            self._require_timeout(timeout_seconds)
            timeout_seconds = min(timeout_seconds, TIMEOUT_MAX)
        with self._board.condition:
            is_settled: bool = self._board.condition.wait_for(
                lambda: not self._board.lifecycle.is_accepting or self._board.is_idle, timeout_seconds
            )
            self._board.require_accepting()
        # Whoever waits for the last job is settled before this returns.
        self._board.flush()
        return is_settled

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(
        self, error_type: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None
    ) -> None:
        _ = self.stop()

    def submit[PayloadT, ResultT, PartialT](
        self,
        task: Task[PayloadT, ResultT, PartialT],
        payload: PayloadT,
        *,
        priority: int = 0,
        label: str = "",
        is_preemptible: bool = False,
        delay_seconds: float = 0.0,
        partial_listener: Callable[[PartialT], None] | None = None,
        partial_dispatcher: Dispatcher | None = None,
    ) -> JobHandle[ResultT]:
        """
        Queue a job of a registered task.

        Parameters
        ----------
        task : Task[PayloadT, ResultT, PartialT]
            Registered task that runs the job.
        payload : PayloadT
            Input of the job.
        priority : int, optional
            Jobs with a higher priority run first.
        label : str, optional
            Short description for people watching the queue.
        is_preemptible : bool, optional
            Whether a job of higher priority may interrupt this one; its task should then check for stop requests and
            keep the work that remains with ``JobContext.replace_payload``.
        delay_seconds : float, optional
            Wait before the job may start.
        partial_listener : Callable[[PartialT], None] | None, optional
            Receiver of the partial results of this job while this queue runs it; they are not stored.
        partial_dispatcher : Dispatcher | None, optional
            Where ``partial_listener`` runs; the queue's dispatcher when ``None``.

        Returns
        -------
        JobHandle[ResultT]
            Handle to wait for the result.

        Raises
        ------
        UnknownTaskError
            If ``task`` is not the task registered under its name.
        ValueError
            If ``delay_seconds`` or ``priority`` is out of range or the payload cannot be encoded.
        QueueStoppedError
            If the queue is stopping or stopped.
        """
        payload_text: str = task.payload_serializer.encode(payload)
        binding: TaskBinding | None = (
            None
            if partial_listener is None
            else TaskBinding.from_task(task, partial_listener, partial_dispatcher or self._dispatcher)
        )
        promise: ResultPromise[ResultT] = ResultPromise(task.result_serializer)
        with self._board.condition:
            registered: TaskBinding | None = self._board.bindings.get(task.name)
            if registered is None or registered.task_identity != id(task):
                raise UnknownTaskError(task.name)
            job: Job = self._insert(task.name, payload_text, priority, label, is_preemptible, delay_seconds)
            self._board.settlers[job.job_id] = promise
            if binding is not None:
                self._board.submission_bindings[job.job_id] = replace(registered, run=binding.run)
        self._board.flush()
        return JobHandle(job.job_id, promise.future, self)

    def submit_encoded(
        self,
        task_name: str,
        payload: str,
        *,
        priority: int = 0,
        label: str = "",
        is_preemptible: bool = False,
        delay_seconds: float = 0.0,
    ) -> Job:
        """
        Queue a job from its payload as JSON text, e.g. received over the web; the task's serializer validates it.

        Parameters
        ----------
        task_name : str
            Name of a registered task.
        payload : str
            Input of the job as JSON text.
        priority : int, optional
            Jobs with a higher priority run first.
        label : str, optional
            Short description for people watching the queue.
        is_preemptible : bool, optional
            Whether a job of higher priority may interrupt this one.
        delay_seconds : float, optional
            Wait before the job may start.

        Returns
        -------
        Job
            Queued job.

        Raises
        ------
        UnknownTaskError
            If no task has the name.
        InvalidPayloadError
            If the task cannot read the payload.
        ValueError
            If ``delay_seconds`` or ``priority`` is out of range.
        QueueStoppedError
            If the queue is stopping or stopped.
        """
        with self._board.condition:
            binding: TaskBinding | None = self._board.bindings.get(task_name)
        if binding is None:
            raise UnknownTaskError(task_name)
        try:
            binding.validate_payload(payload)
        except ValueError as error:
            raise InvalidPayloadError(task_name, str(error)) from error
        with self._board.condition:
            job: Job = self._insert(task_name, payload, priority, label, is_preemptible, delay_seconds)
        self._board.flush()
        return job

    def get(self, job_id: JobId) -> Job:
        """
        Read one job, with live progress while it runs.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        Job
            Current snapshot.

        Raises
        ------
        JobNotFoundError
            If no job has the identifier.
        """
        with self._board.condition:
            return self._board.current(job_id)

    def list_jobs(self, query: JobQuery | None = None) -> list[Job]:
        """
        List jobs, with live progress for running ones.

        Parameters
        ----------
        query : JobQuery | None, optional
            Filter, order and paging; every job in submission order when ``None``.

        Returns
        -------
        list[Job]
            Matching jobs.
        """
        with self._board.condition:
            jobs: list[Job] = self._board.store.list_jobs(query or JobQuery())
            return [self._board.running[job.job_id].job if job.job_id in self._board.running else job for job in jobs]

    def cancel(self, job_id: JobId) -> Job:
        """
        Cancel a job: at once if queued, at its next stop check if running; a finished job stays as it is.

        A job the store shows as running but this queue does not run, e.g. one left by an ended process, is cancelled
        at once.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        Job
            Snapshot after the request; a running job shows ``is_cancel_requested`` until it returns.

        Raises
        ------
        JobNotFoundError
            If no job has the identifier.
        QueueStoppedError
            If the queue is stopped.
        """
        with self._board.condition:
            self._board.require_store()
            running: RunningJob | None = self._board.running.get(job_id)
            if running is not None:
                self._board.request_cancel(running)
                job: Job = running.job
            else:
                job = self._board.current(job_id)
                if not job.state.is_finished:
                    job = replace(job, state=JobState.CANCELLED, finished_at=datetime.now(UTC))
                    self._board.finish(job)
        self._board.flush()
        return job

    def retry(self, job_id: JobId) -> Job:
        """
        Queue a failed or cancelled job again, from its last stored payload and with every attempt of its task.

        Handles from before stay settled; follow the job by its identifier.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        Job
            Queued job.

        Raises
        ------
        JobNotFoundError
            If no job has the identifier.
        JobStateError
            If the job has neither failed nor been cancelled.
        QueueStoppedError
            If the queue is stopping or stopped.
        """
        with self._board.condition:
            self._board.require_accepting()
            job: Job = self._board.current(job_id)
            if job.state not in (JobState.FAILED, JobState.CANCELLED):
                raise JobStateError(job, "retry")
            self._board.requeue(
                replace(
                    job,
                    available_at=datetime.now(UTC),
                    finished_at=None,
                    failure_count=0,
                    orphan_count=0,
                    is_cancel_requested=False,
                    progress=JobProgress(),
                )
            )
            job = self._board.current(job_id)
        self._board.flush()
        return job

    def set_priority(self, job_id: JobId, priority: int) -> Job:
        """
        Change the priority of a queued or running job; for a running job it matters to preemption.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.
        priority : int
            New priority.

        Returns
        -------
        Job
            Changed job.

        Raises
        ------
        JobNotFoundError
            If no job has the identifier.
        JobStateError
            If the job has finished.
        ValueError
            If ``priority`` is out of range.
        QueueStoppedError
            If the queue is stopped.
        """
        self._require_priority(priority)
        with self._board.condition:
            self._board.require_store()
            job: Job = self._board.current(job_id)
            if job.state.is_finished:
                raise JobStateError(job, "change the priority of")
            job = replace(job, priority=priority)
            self._board.store.update(job)
            running: RunningJob | None = self._board.running.get(job_id)
            if running is not None:
                running.job = job
            self._board.publish(JobEventKind.UPDATED, job)
            self._board.request_schedule()
        self._board.flush()
        return job

    def read_result[PayloadT, ResultT, PartialT](
        self, task: Task[PayloadT, ResultT, PartialT], job_id: JobId
    ) -> ResultT:
        """
        Read the stored result of a succeeded job, e.g. one submitted before a restart or over the web.

        Parameters
        ----------
        task : Task[PayloadT, ResultT, PartialT]
            Task of the job, whose serializer reads the result; it need not be registered.
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        ResultT
            Result of the job.

        Raises
        ------
        JobNotFoundError
            If no job has the identifier.
        UnknownTaskError
            If the job belongs to another task.
        JobStateError
            If the job has not succeeded.
        """
        with self._board.condition:
            job: Job = self._board.current(job_id)
        if job.task_name != task.name:
            raise UnknownTaskError(task.name)
        if job.state is not JobState.SUCCEEDED or job.result is None:
            raise JobStateError(job, "read the result of")
        return task.result_serializer.decode(job.result)

    def purge(self, finished_before: datetime) -> int:
        """
        Delete finished jobs, e.g. to keep a persistent store small.

        Parameters
        ----------
        finished_before : datetime
            Jobs that finished before this time are deleted, timezone-aware.

        Returns
        -------
        int
            Deleted jobs.

        Raises
        ------
        ValueError
            If ``finished_before`` is naive.
        QueueStoppedError
            If the queue is stopped.
        """
        if finished_before.tzinfo is None:
            raise ValueError("finished_before must be timezone-aware.")
        with self._board.condition:
            self._board.require_store()
            count: int = self._board.purge(finished_before)
        self._board.flush()
        return count

    def subscribe(self, listener: Callable[[JobEvent], None], dispatcher: Dispatcher | None = None) -> Subscription:
        """
        Receive every later change of every job.

        Parameters
        ----------
        listener : Callable[[JobEvent], None]
            Receiver of the events; exceptions it raises are logged.
        dispatcher : Dispatcher | None, optional
            Where ``listener`` runs; the queue's dispatcher when ``None``.

        Returns
        -------
        Subscription
            Registration to close when the events are no longer needed.
        """
        with self._board.condition:
            key: int = self._board.subscribe(listener, dispatcher or self._dispatcher)
        return Subscription(partial(self._unsubscribe, key))

    def _unsubscribe(self, key: int) -> None:
        with self._board.condition:
            self._board.unsubscribe(key)

    @staticmethod
    def _require_timeout(timeout_seconds: float) -> None:
        if not timeout_seconds >= 0:
            raise ValueError(f"timeout_seconds must not be negative, got {timeout_seconds}.")

    @staticmethod
    def _require_priority(priority: int) -> None:
        if not MIN_PRIORITY <= priority <= MAX_PRIORITY:
            raise ValueError(f"priority must lie in [{MIN_PRIORITY}, {MAX_PRIORITY}], got {priority}.")

    def _insert(
        self, task_name: str, payload: str, priority: int, label: str, is_preemptible: bool, delay_seconds: float
    ) -> Job:
        if not 0 <= delay_seconds <= MAX_DELAY_SECONDS:
            raise ValueError(f"delay_seconds must lie in [0, {MAX_DELAY_SECONDS}], got {delay_seconds}.")
        self._require_priority(priority)
        self._board.require_accepting()
        now: datetime = datetime.now(UTC)
        job: Job = self._board.store.insert(
            JobDraft(
                job_id=JobId(uuid.uuid4().hex),
                task_name=task_name,
                payload=payload,
                label=label,
                priority=priority,
                is_preemptible=is_preemptible,
                created_at=now,
                available_at=now + timedelta(seconds=delay_seconds),
            )
        )
        self._board.publish(JobEventKind.SUBMITTED, job)
        self._board.request_schedule()
        return job

    def _begin_stop(self, is_cancelling_running: bool) -> None:
        self._board.lifecycle = QueueLifecycle.STOPPING
        for running in self._board.running.values():
            self._request_end(running, is_cancelling_running)
        self._workers.request_end()
        self._board.condition.notify_all()

    def _request_end(self, running: RunningJob, is_cancelling: bool) -> None:
        if not is_cancelling:
            running.request_stop(StopReason.INTERRUPT)
            return
        try:
            self._board.request_cancel(running)
        except Exception:
            # The task is asked to stop all the same, and the queue must go on stopping.
            LOGGER.exception("Storing the cancellation of job %s failed.", running.job_id)

    def _end(self) -> None:
        self._board.lifecycle = QueueLifecycle.STOPPED
        self._board.abandon_waiters()
        self._board.condition.notify_all()

    def _recover_orphans(self) -> None:
        now: datetime = datetime.now(UTC)
        for orphan in self._board.store.list_jobs(JobQuery(states=frozenset({JobState.RUNNING}))):
            job: Job = replace(orphan, orphan_count=orphan.orphan_count + 1)
            if job.is_cancel_requested:
                self._board.finish(replace(job, state=JobState.CANCELLED, finished_at=now))
            elif self._orphan_policy is OrphanPolicy.REQUEUE and job.orphan_count <= self._max_orphan_requeues:
                self._board.requeue(job)
            else:
                failure: JobFailure = JobFailure(
                    error_type="OrphanedJob",
                    message="The process running the job ended before the job finished.",
                    traceback="",
                )
                self._board.finish(replace(job, state=JobState.FAILED, finished_at=now, failure=failure))
