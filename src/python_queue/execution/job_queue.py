import logging
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from queue import SimpleQueue
from threading import Condition, Thread, current_thread
from types import MappingProxyType, TracebackType
from typing import ClassVar, Self

from ..dispatch import Dispatcher, InlineDispatcher
from ..events import JobEvent, JobEventKind, Subscription
from ..exceptions import InvalidPayloadError, JobNotFoundError, JobStateError, QueueStoppedError, UnknownTaskError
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
from .capacity_plan import CapacityPlan
from .job_handle import JobHandle
from .lifecycle import QueueLifecycle
from .orphan_policy import OrphanPolicy
from .outbox import Outbox
from .resource_pool import ResourcePool
from .result_promise import ResultPromise
from .running_job import RunningJob
from .settler import Settler
from .stop_reason import StopReason

LOGGER: logging.Logger = logging.getLogger(__name__)

type _Listener = Callable[[JobEvent], None]


class JobQueue:
    """
    Runs jobs of registered tasks on worker threads, highest priority first, and keeps them in a store.

    Scheduling: a queued job starts when a worker is idle, the job is available (its delay or retry wait has passed)
    and the resources its task needs are free. Among startable jobs the highest priority wins, then the oldest. A job
    that cannot start may interrupt preemptible running jobs of lower priority when that frees what it needs; they are
    queued again at their place and resume from their last stored payload. What they free is kept for that job.

    Stops are cooperative: cancelling or interrupting a running job asks its task to return at its next check of
    ``JobContext.is_stop_requested``. A task that never sees the request finishes normally. A task that sees it may
    return, or raise, to stop. A cancelled job is never retried, whether or not its task saw the request.

    A store belongs to one queue at a time: ``start`` treats every job the store shows as running as left behind, so
    two queues sharing a store would run each other's jobs twice.

    Listeners receive a ``JobEvent`` for every change, in order, through their dispatcher. Every method is
    thread-safe. Call ``start`` to run jobs and ``stop`` before the process exits, or use the queue as a context
    manager.
    """

    DEFAULT_STOP_TIMEOUT_SECONDS: ClassVar[float] = 30.0
    STORE_ERROR_RETRY_SECONDS: ClassVar[float] = 1.0
    STORE_ATTEMPTS: ClassVar[int] = 5
    MAX_WAIT_SECONDS: ClassVar[float] = 3600.0

    def __init__(
        self,
        store: JobStore,
        *,
        worker_count: int = 1,
        resources: Mapping[str, int] = MappingProxyType({}),
        dispatcher: Dispatcher | None = None,
        orphan_policy: OrphanPolicy = OrphanPolicy.REQUEUE,
        progress_save_interval_seconds: float = 1.0,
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
            Where listeners run unless they name their own; on the thread causing the event when ``None``.
        orphan_policy : OrphanPolicy, optional
            What ``start`` does with jobs the store shows as running.
        progress_save_interval_seconds : float, optional
            Shortest time between two stores of the progress of one running job; every report is still published.
        thread_name : str, optional
            Prefix of the names of the threads, for logs and debuggers.

        Raises
        ------
        ValueError
            If ``worker_count`` is below 1, a resource capacity below 1, or the save interval negative.
        """
        if worker_count < 1:
            raise ValueError(f"worker_count must be at least 1, got {worker_count}.")
        if progress_save_interval_seconds < 0:
            raise ValueError(
                f"progress_save_interval_seconds must not be negative, got {progress_save_interval_seconds}."
            )
        self._store: JobStore = store
        self._worker_count: int = worker_count
        self._resources: ResourcePool = ResourcePool(resources)
        self._dispatcher: Dispatcher = dispatcher or InlineDispatcher()
        self._orphan_policy: OrphanPolicy = orphan_policy
        self._progress_save_interval_seconds: float = progress_save_interval_seconds
        self._condition: Condition = Condition()
        self._lifecycle: QueueLifecycle = QueueLifecycle.CREATED
        self._is_schedule_requested: bool = False
        self._bindings: dict[str, TaskBinding] = {}
        self._submission_bindings: dict[JobId, TaskBinding] = {}
        self._settlers: dict[JobId, Settler] = {}
        self._running: dict[JobId, RunningJob] = {}
        self._idle_worker_count: int = worker_count
        self._listeners: dict[int, tuple[_Listener, Dispatcher]] = {}
        self._last_listener_key: int = 0
        self._outbox: Outbox = Outbox()
        self._work: SimpleQueue[RunningJob | None] = SimpleQueue()
        self._scheduler_thread: Thread = Thread(
            target=self._run_scheduler, name=f"{thread_name}-scheduler", daemon=True
        )
        self._worker_threads: tuple[Thread, ...] = tuple(
            Thread(target=self._run_worker, name=f"{thread_name}-worker-{number}", daemon=True)
            for number in range(1, worker_count + 1)
        )

    @property
    def lifecycle(self) -> QueueLifecycle:
        """
        Phase of the queue.

        Returns
        -------
        QueueLifecycle
            Current phase.
        """
        return self._lifecycle

    @property
    def task_names(self) -> frozenset[str]:
        """
        Names of the registered tasks.

        Returns
        -------
        frozenset[str]
            Task names.
        """
        with self._condition:
            return frozenset(self._bindings)

    @property
    def resource_capacities(self) -> Mapping[str, int]:
        """
        Units of each named resource.

        Returns
        -------
        Mapping[str, int]
            Capacity by resource name.
        """
        return self._resources.capacities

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
        binding: TaskBinding = TaskBinding.of(task)
        with self._condition:
            self._require_accepting()
            if binding.name in self._bindings:
                raise ValueError(f"A task named {binding.name!r} is registered.")
            self._resources.validate(binding.resources)
            self._bindings[binding.name] = binding
            self._request_schedule()

    def start(self) -> None:
        """
        Deal with orphaned jobs and start running jobs.

        Raises
        ------
        QueueStoppedError
            If the queue was stopped.
        RuntimeError
            If the queue already runs.
        """
        with self._condition:
            if self._lifecycle is not QueueLifecycle.CREATED:
                if not self._lifecycle.is_accepting:
                    raise QueueStoppedError("A stopped queue cannot start again.")
                raise RuntimeError("The queue already runs.")
            self._recover_orphans()
            self._lifecycle = QueueLifecycle.RUNNING
            self._scheduler_thread.start()
            for thread in self._worker_threads:
                thread.start()
            self._request_schedule()
        self._outbox.flush()

    def stop(
        self, timeout_seconds: float = DEFAULT_STOP_TIMEOUT_SECONDS, *, is_cancelling_running: bool = False
    ) -> bool:
        """
        Stop running jobs and wait for the threads; queued jobs stay in the store for a later queue.

        Waiters on unfinished jobs get ``QueueStoppedError``. Calling ``stop`` again only waits again. A
        listener or task may call it on a thread of the queue; that thread is not waited for, so the result is False.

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
        """
        with self._condition:
            if self._lifecycle is QueueLifecycle.CREATED:
                self._lifecycle = QueueLifecycle.STOPPED
                self._abandon_waiters()
                return True
            if self._lifecycle is QueueLifecycle.RUNNING:
                self._lifecycle = QueueLifecycle.STOPPING
                reason: StopReason = StopReason.CANCEL if is_cancelling_running else StopReason.INTERRUPT
                for running in self._running.values():
                    running.request_stop(reason)
                for _ in self._worker_threads:
                    self._work.put(None)
                self._condition.notify_all()
        deadline: float = time.monotonic() + timeout_seconds
        threads: tuple[Thread, ...] = (self._scheduler_thread, *self._worker_threads)
        for thread in threads:
            if thread.is_alive() and thread is not current_thread():
                thread.join(max(deadline - time.monotonic(), 0.0))
        is_ended: bool = not any(thread.is_alive() for thread in threads)
        with self._condition:
            self._lifecycle = QueueLifecycle.STOPPED
            # Jobs still running may no longer write to the store, which another queue may use by now.
            self._running.clear()
            self._abandon_waiters()
        self._outbox.flush()
        return is_ended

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
            else TaskBinding.of(task, partial_listener, partial_dispatcher or self._dispatcher)
        )
        promise: ResultPromise[ResultT] = ResultPromise(task.result_serializer)
        with self._condition:
            registered: TaskBinding | None = self._bindings.get(task.name)
            if registered is None or registered.task_identity != id(task):
                raise UnknownTaskError(task.name)
            job: Job = self._insert(task.name, payload_text, priority, label, is_preemptible, delay_seconds)
            self._settlers[job.job_id] = promise
            if binding is not None:
                self._submission_bindings[job.job_id] = replace(registered, run=binding.run)
        self._outbox.flush()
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
        with self._condition:
            binding: TaskBinding | None = self._bindings.get(task_name)
        if binding is None:
            raise UnknownTaskError(task_name)
        try:
            binding.validate_payload(payload)
        except ValueError as error:
            raise InvalidPayloadError(task_name, str(error)) from error
        with self._condition:
            job: Job = self._insert(task_name, payload, priority, label, is_preemptible, delay_seconds)
        self._outbox.flush()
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
        with self._condition:
            return self._current(job_id)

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
        with self._condition:
            jobs: list[Job] = self._store.list_jobs(query or JobQuery())
            return [self._running[job.job_id].job if job.job_id in self._running else job for job in jobs]

    def cancel(self, job_id: JobId) -> Job:
        """
        Cancel a job: at once if queued, at its next stop check if running; a finished job stays as it is.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        Job
            Snapshot after the request; a running job shows its cancellation only when it returns.

        Raises
        ------
        JobNotFoundError
            If no job has the identifier.
        """
        with self._condition:
            running: RunningJob | None = self._running.get(job_id)
            if running is not None:
                running.request_stop(StopReason.CANCEL)
                return running.job
            job: Job = self._current(job_id)
            if job.state is JobState.QUEUED:
                job = replace(job, state=JobState.CANCELLED, finished_at=self._now())
                self._finish(job)
        self._outbox.flush()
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
        """
        self._require_priority(priority)
        with self._condition:
            job: Job = self._current(job_id)
            if job.state.is_finished:
                raise JobStateError(job, "change the priority of")
            job = replace(job, priority=priority)
            self._store.update(job)
            running: RunningJob | None = self._running.get(job_id)
            if running is not None:
                running.job = job
            self._publish(JobEventKind.UPDATED, job)
            self._request_schedule()
        self._outbox.flush()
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
        with self._condition:
            job: Job = self._current(job_id)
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
        """
        if finished_before.tzinfo is None:
            raise ValueError("finished_before must be timezone-aware.")
        with self._condition:
            jobs: list[Job] = self._store.list_jobs(
                JobQuery(states=JobState.finished_states(), finished_before=finished_before)
            )
            self._store.delete([job.job_id for job in jobs])
            for job in jobs:
                self._publish(JobEventKind.DELETED, job)
        self._outbox.flush()
        return len(jobs)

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
        with self._condition:
            self._last_listener_key += 1
            key: int = self._last_listener_key
            self._listeners[key] = (listener, dispatcher or self._dispatcher)
        return Subscription(partial(self._unsubscribe, key))

    def _unsubscribe(self, key: int) -> None:
        with self._condition:
            _ = self._listeners.pop(key, None)

    @staticmethod
    def _now() -> datetime:
        return datetime.now(UTC)

    def _require_accepting(self) -> None:
        if not self._lifecycle.is_accepting:
            raise QueueStoppedError("The queue is stopping or stopped.")

    @staticmethod
    def _require_priority(priority: int) -> None:
        if not MIN_PRIORITY <= priority <= MAX_PRIORITY:
            raise ValueError(f"priority must lie in [{MIN_PRIORITY}, {MAX_PRIORITY}], got {priority}.")

    def _current(self, job_id: JobId) -> Job:
        running: RunningJob | None = self._running.get(job_id)
        if running is not None:
            return running.job
        job: Job | None = self._store.get(job_id)
        if job is None:
            raise JobNotFoundError(job_id)
        return job

    def _insert(
        self, task_name: str, payload: str, priority: int, label: str, is_preemptible: bool, delay_seconds: float
    ) -> Job:
        if not 0 <= delay_seconds <= MAX_DELAY_SECONDS:
            raise ValueError(f"delay_seconds must lie in [0, {MAX_DELAY_SECONDS}], got {delay_seconds}.")
        self._require_priority(priority)
        self._require_accepting()
        now: datetime = self._now()
        job: Job = self._store.insert(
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
        self._publish(JobEventKind.SUBMITTED, job)
        self._request_schedule()
        return job

    def _publish(self, kind: JobEventKind, job: Job) -> None:
        event: JobEvent = JobEvent(kind=kind, job=job)
        for listener, dispatcher in self._listeners.values():
            self._outbox.put(partial(listener, event), dispatcher)

    def _request_schedule(self) -> None:
        self._is_schedule_requested = True
        self._condition.notify_all()

    def _abandon_waiters(self) -> None:
        for settler in self._settlers.values():
            settler.abandon()
        self._settlers.clear()
        self._submission_bindings.clear()

    def _recover_orphans(self) -> None:
        now: datetime = self._now()
        for job in self._store.list_jobs(JobQuery(states=frozenset({JobState.RUNNING}))):
            match self._orphan_policy:
                case OrphanPolicy.REQUEUE:
                    self._requeue(replace(job, state=JobState.QUEUED, started_at=None))
                case OrphanPolicy.FAIL:
                    failure: JobFailure = JobFailure(
                        error_type="OrphanedJob",
                        message="The process running the job ended before the job finished.",
                        traceback="",
                    )
                    self._finish(replace(job, state=JobState.FAILED, finished_at=now, failure=failure))

    def _run_scheduler(self) -> None:
        timeout_seconds: float | None = None
        while True:
            with self._condition:
                while not self._is_schedule_requested and self._lifecycle is QueueLifecycle.RUNNING:
                    if not self._condition.wait(timeout_seconds):
                        break
                if self._lifecycle is not QueueLifecycle.RUNNING:
                    return
                self._is_schedule_requested = False
                try:
                    wait_seconds: float | None = self._start_ready_jobs()
                    timeout_seconds = None if wait_seconds is None else min(wait_seconds, self.MAX_WAIT_SECONDS)
                except Exception:
                    LOGGER.exception(
                        "Scheduling jobs failed; trying again in %s seconds.", self.STORE_ERROR_RETRY_SECONDS
                    )
                    timeout_seconds = self.STORE_ERROR_RETRY_SECONDS
            self._outbox.flush()

    def _start_ready_jobs(self) -> float | None:
        now: datetime = self._now()
        plan: CapacityPlan = CapacityPlan(self._resources, self._idle_worker_count, self._running.values())
        task_names: set[str] = set(self._bindings)
        while task_names and not plan.is_exhausted:
            job: Job | None = self._store.find_next(task_names, now)
            if job is None:
                break
            required: Mapping[str, int] = self._bindings[job.task_name].resources
            if plan.is_startable(required):
                self._start(job, now)
                plan.record_start(required)
            else:
                # Later jobs of the task need the same resources, so they cannot start before this one either.
                task_names.remove(job.task_name)
                plan.reserve(job.priority, required)
        next_available_at: datetime | None = self._store.next_available_at(list(self._bindings), now)
        return None if next_available_at is None else max((next_available_at - now).total_seconds(), 0.0)

    def _start(self, job: Job, now: datetime) -> None:
        binding: TaskBinding = self._submission_bindings.get(job.job_id) or self._bindings[job.task_name]
        started: Job = replace(job, state=JobState.RUNNING, started_at=now)
        self._store.update(started)
        running: RunningJob = RunningJob(
            started, binding, self._on_progress, self._on_payload_replaced, self._on_delivery
        )
        running.last_saved_at = time.monotonic()
        self._resources.acquire(binding.resources)
        self._idle_worker_count -= 1
        self._running[job.job_id] = running
        self._publish(JobEventKind.STARTED, started)
        self._work.put(running)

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
            self._conclude(running, partial(self._end_with_error, running, error))
        else:
            self._conclude(running, partial(self._end_with_result, running, result))
        self._outbox.flush()

    def _conclude(self, running: RunningJob, end: Callable[[], None]) -> None:
        for remaining_attempts in reversed(range(self.STORE_ATTEMPTS)):
            with self._condition:
                # Once stopped, the caller may have closed the store; the job stays running there, as an orphan.
                if self._lifecycle is QueueLifecycle.STOPPED:
                    self._release(running)
                    return
                try:
                    end()
                except Exception as error:
                    LOGGER.exception(
                        "Storing the end of job %s failed; %s attempts remain.", running.job_id, remaining_attempts
                    )
                    if remaining_attempts == 0:
                        self._release(running)
                        self._give_up(running.job_id, error)
                        return
                else:
                    self._release(running)
                    return
            time.sleep(self.STORE_ERROR_RETRY_SECONDS)

    def _give_up(self, job_id: JobId, error: Exception) -> None:
        settler: Settler | None = self._settlers.pop(job_id, None)
        if settler is not None:
            settler.fail(error)
        _ = self._submission_bindings.pop(job_id, None)
        self._request_schedule()

    def _release(self, running: RunningJob) -> None:
        _ = self._running.pop(running.job_id, None)
        self._resources.release(running.binding.resources)
        self._idle_worker_count += 1

    def _end_with_result(self, running: RunningJob, result: str) -> None:
        job: Job = running.job
        match running.observed_stop_reason:
            case None:
                self._finish(
                    replace(job, state=JobState.SUCCEEDED, finished_at=self._now(), result=result, failure=None)
                )
            case StopReason.CANCEL:
                self._finish(replace(job, state=JobState.CANCELLED, finished_at=self._now()))
            case StopReason.INTERRUPT:
                self._requeue(replace(job, state=JobState.QUEUED, started_at=None))

    def _end_with_error(self, running: RunningJob, error: BaseException) -> None:
        job: Job = running.job
        now: datetime = self._now()
        failure: JobFailure = JobFailure.from_exception(error)
        match running.observed_stop_reason:
            case StopReason.CANCEL:
                self._finish(replace(job, state=JobState.CANCELLED, finished_at=now, failure=failure))
                return
            case StopReason.INTERRUPT:
                self._requeue(replace(job, state=JobState.QUEUED, started_at=None))
                return
            case None:
                pass
        failure_count: int = job.failure_count + 1
        if running.binding.retry_policy.is_retrying(error, failure_count):
            if running.stop_reason is StopReason.CANCEL:
                self._finish(
                    replace(
                        job, state=JobState.CANCELLED, finished_at=now, failure_count=failure_count, failure=failure
                    )
                )
                return
            delay: timedelta = timedelta(seconds=running.binding.retry_policy.delay_seconds(failure_count))
            self._requeue(
                replace(
                    job,
                    state=JobState.QUEUED,
                    started_at=None,
                    available_at=now + delay,
                    failure_count=failure_count,
                    failure=failure,
                )
            )
        else:
            self._finish(
                replace(job, state=JobState.FAILED, finished_at=now, failure_count=failure_count, failure=failure)
            )

    def _finish(self, job: Job) -> None:
        self._store.update(job)
        self._publish(JobEventKind.FINISHED, job)
        settler: Settler | None = self._settlers.pop(job.job_id, None)
        if settler is not None:
            settler.settle(job)
        _ = self._submission_bindings.pop(job.job_id, None)
        self._request_schedule()

    def _requeue(self, job: Job) -> None:
        self._store.update(job)
        self._publish(JobEventKind.REQUEUED, job)
        self._request_schedule()

    def _on_progress(self, running: RunningJob, progress: JobProgress) -> None:
        with self._condition:
            if self._running.get(running.job_id) is not running:
                return
            job: Job = replace(running.job, progress=progress)
            now: float = time.monotonic()
            if now - running.last_saved_at >= self._progress_save_interval_seconds:
                self._store.update(job)
                running.last_saved_at = now
            running.job = job
            self._publish(JobEventKind.PROGRESSED, running.job)
        self._outbox.flush()

    def _on_payload_replaced(self, running: RunningJob, payload: str) -> None:
        with self._condition:
            if self._running.get(running.job_id) is not running:
                return
            job: Job = replace(running.job, payload=payload)
            self._store.update(job)
            running.job = job
            running.last_saved_at = time.monotonic()

    def _on_delivery(self, delivery: Callable[[], None], dispatcher: Dispatcher) -> None:
        self._outbox.put(delivery, dispatcher)
        self._outbox.flush()
