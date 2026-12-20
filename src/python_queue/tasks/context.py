from collections.abc import Callable
from functools import partial

from ..dispatch import Dispatcher
from ..jobs import JobId, JobProgress
from ..serialization import Serializer
from .runtime import JobRuntime


class JobContext[PayloadT, PartialT]:
    """
    What a task gets while it runs a job: stop requests, progress, the work that remains and partial results.

    A task checks ``is_stop_requested`` between units of work and returns once it is True. A stop requested but never
    seen by the task does not count: the job then ends as if no stop had been requested, except that a cancelled job
    is not retried.
    """

    def __init__(
        self,
        runtime: JobRuntime,
        payload_serializer: Serializer[PayloadT],
        partial_listener: Callable[[PartialT], None] | None,
        partial_dispatcher: Dispatcher,
    ) -> None:
        """
        Wrap the runtime of a job.

        Parameters
        ----------
        runtime : JobRuntime
            Runtime of the job, from the queue.
        payload_serializer : Serializer[PayloadT]
            Serializer of the payload of the task.
        partial_listener : Callable[[PartialT], None] | None
            Receiver of partial results given at submission; ``None`` drops them.
        partial_dispatcher : Dispatcher
            Where ``partial_listener`` runs.
        """
        self._runtime: JobRuntime = runtime
        self._payload_serializer: Serializer[PayloadT] = payload_serializer
        self._partial_listener: Callable[[PartialT], None] | None = partial_listener
        self._partial_dispatcher: Dispatcher = partial_dispatcher

    @property
    def job_id(self) -> JobId:
        """
        Identifier of the running job.

        Returns
        -------
        JobId
            Identifier.
        """
        return self._runtime.job_id

    @property
    def attempt_number(self) -> int:
        """
        Number of this run among the runs that may fail, from 1; interrupted runs do not count.

        Returns
        -------
        int
            1 plus the failed runs so far.
        """
        return self._runtime.attempt_number

    @property
    def is_stop_requested(self) -> bool:
        """
        Whether the task should return now, because the job is cancelled, interrupted or the queue stops.

        Returns
        -------
        bool
            True once a stop is requested.
        """
        return self._runtime.is_stop_requested

    def report_progress(self, completed: int, total: int | None = None, message: str = "") -> None:
        """
        Publish how far the job has come.

        Parameters
        ----------
        completed : int
            Units of work done.
        total : int | None, optional
            Units of work in all, if known.
        message : str, optional
            What the task is doing.

        Raises
        ------
        ValueError
            If the counts are inconsistent.
        """
        self._runtime.report_progress(JobProgress(completed=completed, total=total, message=message))

    def replace_payload(self, payload: PayloadT) -> None:
        """
        Store the payload a later run starts from, typically the work that remains.

        An interrupted or failed job then does not start over.

        Parameters
        ----------
        payload : PayloadT
            Payload of the next run.
        """
        self._runtime.replace_payload(self._payload_serializer.encode(payload))

    def emit(self, partial_result: PartialT) -> None:
        """
        Send a partial result to the listener given at submission, if any; partial results are not stored.

        Parameters
        ----------
        partial_result : PartialT
            Partial result.
        """
        if self._partial_listener is not None:
            self._runtime.deliver(partial(self._partial_listener, partial_result), self._partial_dispatcher)
