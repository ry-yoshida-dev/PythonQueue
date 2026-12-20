import time
from collections.abc import Callable

from ..dispatch import Dispatcher
from ..jobs import Job, JobId, JobProgress
from ..tasks import JobRuntime, TaskBinding
from .stop_reason import StopReason


class RunningJob(JobRuntime):
    """
    A job while a worker runs it: its live snapshot, the stop requested and whether the task saw it.

    The queue changes ``job`` and requests stops under its lock; the task reads through the ``JobRuntime`` members
    from the worker thread.
    """

    def __init__(
        self,
        job: Job,
        binding: TaskBinding,
        on_progress: Callable[["RunningJob", JobProgress], None],
        on_payload_replaced: Callable[["RunningJob", str], None],
        on_delivery: Callable[[Callable[[], None], Dispatcher], None],
    ) -> None:
        """
        Describe a job that starts running.

        Parameters
        ----------
        job : Job
            Job in its running state.
        binding : TaskBinding
            Task that runs it.
        on_progress : Callable[[RunningJob, JobProgress], None]
            Publishes progress reported by the task.
        on_payload_replaced : Callable[[RunningJob, str], None]
            Stores a payload replaced by the task.
        on_delivery : Callable[[Callable[[], None], Dispatcher], None]
            Delivers a partial result in order with the events.
        """
        self.job: Job = job
        self.binding: TaskBinding = binding
        started_at: float = time.monotonic()
        self.last_saved_at: float = started_at
        self.deadline: float | None = (
            None if binding.time_limit_seconds is None else started_at + binding.time_limit_seconds
        )
        self._on_progress: Callable[[RunningJob, JobProgress], None] = on_progress
        self._on_payload_replaced: Callable[[RunningJob, str], None] = on_payload_replaced
        self._on_delivery: Callable[[Callable[[], None], Dispatcher], None] = on_delivery
        self._stop_reason: StopReason | None = None
        self._is_stop_observed: bool = False

    @property
    def job_id(self) -> JobId:
        """
        Identifier of the job.

        Returns
        -------
        JobId
            Identifier.
        """
        return self.job.job_id

    @property
    def attempt_number(self) -> int:
        """
        Number of this run among the runs that may fail, from 1.

        Returns
        -------
        int
            1 plus the failed runs so far.
        """
        return self.job.failure_count + 1

    @property
    def stop_reason(self) -> StopReason | None:
        """
        Why the job is asked to stop.

        Returns
        -------
        StopReason | None
            ``None`` while no stop is requested.
        """
        return self._stop_reason

    @property
    def observed_stop_reason(self) -> StopReason | None:
        """
        Why the job is asked to stop, if the task saw the request; a stop it never saw cannot have shortened its work.

        Returns
        -------
        StopReason | None
            ``None`` while no stop is requested or the task has not checked since.
        """
        return self._stop_reason if self._is_stop_observed else None

    @property
    def is_stop_requested(self) -> bool:
        """
        Whether the task should return now; the answer True is remembered as seen.

        Returns
        -------
        bool
            True once a stop is requested.
        """
        if self._stop_reason is None:
            return False
        self._is_stop_observed = True
        return True

    def request_stop(self, reason: StopReason) -> None:
        """
        Ask the task to return early; a cancel replaces any other reason, else the first one stays.

        Parameters
        ----------
        reason : StopReason
            Why the job should stop.
        """
        if self._stop_reason is None or reason is StopReason.CANCEL:
            self._stop_reason = reason

    def report_progress(self, progress: JobProgress) -> None:
        """
        Publish how far the job has come.

        Parameters
        ----------
        progress : JobProgress
            Progress.
        """
        self._on_progress(self, progress)

    def replace_payload(self, payload: str) -> None:
        """
        Store the payload a later run starts from.

        Parameters
        ----------
        payload : str
            Payload as JSON text.
        """
        self._on_payload_replaced(self, payload)

    def deliver(self, delivery: Callable[[], None], dispatcher: Dispatcher) -> None:
        """
        Deliver a partial result, in order with the events of the job.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of the listener of partial results.
        dispatcher : Dispatcher
            Where the listener runs.
        """
        self._on_delivery(delivery, dispatcher)
