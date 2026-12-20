import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from threading import Condition
from typing import ClassVar

from ..dispatch import Dispatcher
from ..events import JobEvent, JobEventKind
from ..exceptions import JobNotFoundError, QueueStoppedError
from ..jobs import Job, JobId, JobProgress, JobQuery, JobState
from ..storage import JobStore
from ..tasks import TaskBinding
from .lifecycle import QueueLifecycle
from .outbox import Outbox
from .resource_pool import ResourcePool
from .running_job import RunningJob
from .settler import Settler
from .stop_reason import StopReason

LOGGER: logging.Logger = logging.getLogger(__name__)

type _Listener = Callable[[JobEvent], None]


class JobBoard:
    """
    State of a queue shared by its public interface, its scheduler and its workers, and the changes they make to jobs.

    Hold ``condition`` while reading or changing anything here, and call ``flush`` after releasing it. Only the calls
    of running tasks (``record_progress``, ``replace_payload`` and ``deliver``) do both themselves.
    """

    STORE_ERROR_RETRY_SECONDS: ClassVar[float] = 1.0

    def __init__(
        self,
        store: JobStore,
        resources: ResourcePool,
        worker_count: int,
        progress_save_interval_seconds: float,
    ) -> None:
        """
        Describe a queue without running jobs.

        Parameters
        ----------
        store : JobStore
            Store of the jobs.
        resources : ResourcePool
            Resources running jobs hold.
        worker_count : int
            Workers of the queue, all idle.
        progress_save_interval_seconds : float
            Shortest time between two stores of the progress of one running job.
        """
        self.store: JobStore = store
        self.resources: ResourcePool = resources
        self.idle_worker_count: int = worker_count
        self.condition: Condition = Condition()
        self.outbox: Outbox = Outbox()
        self.lifecycle: QueueLifecycle = QueueLifecycle.CREATED
        self.is_schedule_requested: bool = False
        self.bindings: dict[str, TaskBinding] = {}
        self.submission_bindings: dict[JobId, TaskBinding] = {}
        self.settlers: dict[JobId, Settler] = {}
        self.running: dict[JobId, RunningJob] = {}
        self._progress_save_interval_seconds: float = progress_save_interval_seconds
        self._listeners: dict[int, tuple[_Listener, Dispatcher]] = {}
        self._last_listener_key: int = 0
        self._settlements: deque[Callable[[], None]] = deque()

    @property
    def is_idle(self) -> bool:
        """
        Whether no job of a registered task is running or queued, not even a delayed one.

        Returns
        -------
        bool
            True if nothing is left to run.
        """
        if self.running:
            return False
        now: datetime = datetime.now(UTC)
        task_names: list[str] = list(self.bindings)
        return self.store.find_next(task_names, now) is None and self.store.next_available_at(task_names, now) is None

    def require_accepting(self) -> None:
        """
        Refuse work once the queue stops.

        Raises
        ------
        QueueStoppedError
            If the queue is stopping or stopped.
        """
        if not self.lifecycle.is_accepting:
            raise QueueStoppedError("The queue is stopping or stopped.")

    def require_store(self) -> None:
        """
        Refuse changes to stored jobs once the queue stopped, as another queue may use the store by then.

        Raises
        ------
        QueueStoppedError
            If the queue is stopped.
        """
        if self.lifecycle is QueueLifecycle.STOPPED:
            raise QueueStoppedError("The queue is stopped.")

    def flush(self) -> None:
        """
        Settle whoever waits for finished jobs, then deliver the events; call it without holding ``condition``.

        Futures run the callbacks of their users, which may wait for other threads that use the queue. A settlement
        stays listed until it is done, so whatever was finished before this call is settled when it returns, even if
        another thread flushes at the same time.
        """
        while True:
            with self.condition:
                if not self._settlements:
                    break
                settlement: Callable[[], None] = self._settlements[0]
            try:
                settlement()
            finally:
                with self.condition:
                    if self._settlements and self._settlements[0] is settlement:
                        _ = self._settlements.popleft()
        self.outbox.flush()

    def current(self, job_id: JobId) -> Job:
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
        running: RunningJob | None = self.running.get(job_id)
        if running is not None:
            return running.job
        job: Job | None = self.store.get(job_id)
        if job is None:
            raise JobNotFoundError(job_id)
        return job

    def subscribe(self, listener: _Listener, dispatcher: Dispatcher) -> int:
        """
        Add a listener of every later change.

        Parameters
        ----------
        listener : Callable[[JobEvent], None]
            Receiver of the events.
        dispatcher : Dispatcher
            Where ``listener`` runs.

        Returns
        -------
        int
            Key to unsubscribe with.
        """
        self._last_listener_key += 1
        self._listeners[self._last_listener_key] = (listener, dispatcher)
        return self._last_listener_key

    def unsubscribe(self, key: int) -> None:
        """
        Remove a listener; an unknown key is ignored.

        Parameters
        ----------
        key : int
            Key from ``subscribe``.
        """
        _ = self._listeners.pop(key, None)

    def publish(self, kind: JobEventKind, job: Job) -> None:
        """
        Put an event in the outbox for every listener.

        Parameters
        ----------
        kind : JobEventKind
            What happened.
        job : Job
            The job after the change.
        """
        event: JobEvent = JobEvent(kind=kind, job=job)
        for listener, dispatcher in self._listeners.values():
            self.outbox.put(partial(listener, event), dispatcher)

    def request_schedule(self) -> None:
        """Wake the scheduler, and whoever waits for the queue to become idle."""
        self.is_schedule_requested = True
        self.condition.notify_all()

    def finish(self, job: Job) -> None:
        """
        Store a finished job; ``flush`` tells whoever waits for it.

        Parameters
        ----------
        job : Job
            Job in a finished state.
        """
        self.store.update(job)
        self.publish(JobEventKind.FINISHED, job)
        settler: Settler | None = self.settlers.pop(job.job_id, None)
        if settler is not None:
            self._settlements.append(partial(settler.settle, job))
        _ = self.submission_bindings.pop(job.job_id, None)
        self.request_schedule()

    def requeue(self, job: Job) -> None:
        """
        Store a job that waits again.

        Parameters
        ----------
        job : Job
            Job to queue; its state and the start of its last run are reset.
        """
        queued: Job = replace(job, state=JobState.QUEUED, started_at=None)
        self.store.update(queued)
        self.publish(JobEventKind.REQUEUED, queued)
        self.request_schedule()

    def give_up(self, job_id: JobId, error: Exception) -> None:
        """
        Let ``flush`` tell whoever waits for a job that its outcome could not be stored.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.
        error : Exception
            Error of the store.
        """
        settler: Settler | None = self.settlers.pop(job_id, None)
        if settler is not None:
            self._settlements.append(partial(settler.fail, error))
        _ = self.submission_bindings.pop(job_id, None)
        self.request_schedule()

    def release(self, running: RunningJob) -> None:
        """
        Take back the worker and the resources of a job that no longer runs.

        Parameters
        ----------
        running : RunningJob
            Job that ended.
        """
        _ = self.running.pop(running.job_id, None)
        self.resources.release(running.binding.resources)
        self.idle_worker_count += 1

    def request_cancel(self, running: RunningJob) -> None:
        """
        Ask a running job to stop and store the request, so that it outlives this process.

        Parameters
        ----------
        running : RunningJob
            Job to cancel.
        """
        running.request_stop(StopReason.CANCEL)
        if running.job.is_cancel_requested:
            return
        job: Job = replace(running.job, is_cancel_requested=True)
        self.store.update(job)
        running.job = job
        self.publish(JobEventKind.UPDATED, job)

    def purge(self, finished_before: datetime) -> int:
        """
        Delete finished jobs.

        Parameters
        ----------
        finished_before : datetime
            Jobs that finished before this time are deleted, timezone-aware.

        Returns
        -------
        int
            Deleted jobs.
        """
        jobs: list[Job] = self.store.list_jobs(
            JobQuery(states=JobState.finished_states(), finished_before=finished_before)
        )
        if jobs:
            self.store.delete([job.job_id for job in jobs])
        for job in jobs:
            self.publish(JobEventKind.DELETED, job)
        return len(jobs)

    def abandon_waiters(self) -> None:
        """Let ``flush`` tell whoever waits for a job that the queue stopped."""
        self._settlements.extend(settler.abandon for settler in self.settlers.values())
        self.settlers.clear()
        self.submission_bindings.clear()

    def record_progress(self, running: RunningJob, progress: JobProgress) -> None:
        """
        Publish progress of a running job, and store it unless that was done a moment ago.

        An error of the store is logged only: the next report is stored again, and the job need not fail for it.

        Parameters
        ----------
        running : RunningJob
            Job that reports; ignored once the queue stopped without it.
        progress : JobProgress
            Progress.
        """
        with self.condition:
            if self.running.get(running.job_id) is not running:
                return
            running.job = replace(running.job, progress=progress)
            now: float = time.monotonic()
            if now - running.last_saved_at >= self._progress_save_interval_seconds:
                running.last_saved_at = now
                try:
                    self.store.update(running.job)
                except Exception:
                    LOGGER.warning("Storing the progress of job %s failed.", running.job_id, exc_info=True)
            self.publish(JobEventKind.PROGRESSED, running.job)
        self.outbox.flush()

    def replace_payload(self, running: RunningJob, payload: str) -> None:
        """
        Store the payload a later run of a running job starts from.

        Parameters
        ----------
        running : RunningJob
            Job whose payload changes; ignored once the queue stopped without it.
        payload : str
            Payload as JSON text.
        """
        with self.condition:
            if self.running.get(running.job_id) is not running:
                return
            job: Job = replace(running.job, payload=payload)
            self.store.update(job)
            running.job = job
            running.last_saved_at = time.monotonic()

    def deliver(self, delivery: Callable[[], None], dispatcher: Dispatcher) -> None:
        """
        Deliver a partial result in order with the events.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of the listener of partial results.
        dispatcher : Dispatcher
            Where the listener runs.
        """
        self.outbox.put(delivery, dispatcher)
        self.outbox.flush()
