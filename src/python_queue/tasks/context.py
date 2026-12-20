from collections.abc import Callable
from dataclasses import dataclass
from functools import partial

from ..dispatch import Dispatcher
from ..jobs import JobId, JobProgress, to_storable
from ..serialization import Serializer
from .runtime import JobRuntime


@dataclass(frozen=True)
class JobContext[PayloadT, PartialT]:
    """
    What a task gets while it runs a job: stop requests, progress, the work that remains and partial results.

    A task checks ``is_stop_requested`` between units of work and returns once it is True. A stop requested but never
    seen by the task does not count: the job then ends as if no stop had been requested, except that a cancelled job
    is not retried.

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

    runtime: JobRuntime
    payload_serializer: Serializer[PayloadT]
    partial_listener: Callable[[PartialT], None] | None
    partial_dispatcher: Dispatcher

    @property
    def job_id(self) -> JobId:
        """
        Identifier of the running job.

        Returns
        -------
        JobId
            Identifier.
        """
        return self.runtime.job_id

    @property
    def attempt_number(self) -> int:
        """
        Number of this run among the runs that may fail, from 1; interrupted runs do not count.

        Returns
        -------
        int
            1 plus the failed runs so far.
        """
        return self.runtime.attempt_number

    @property
    def is_stop_requested(self) -> bool:
        """
        Whether to return now: the job is cancelled, interrupted or over its time limit, or the queue stops.

        Returns
        -------
        bool
            True once a stop is requested.
        """
        return self.runtime.is_stop_requested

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
        self.runtime.report_progress(JobProgress(completed=completed, total=total, message=to_storable(message)))

    def replace_payload(self, payload: PayloadT) -> None:
        """
        Store the payload a later run starts from, typically the work that remains.

        An interrupted or failed job then does not start over.

        Parameters
        ----------
        payload : PayloadT
            Payload of the next run.

        Raises
        ------
        ValueError
            If the payload cannot be encoded.
        """
        payload_text: str = self.payload_serializer.encode(payload)
        # Refuse lone surrogates in every store alike, not only where the text is written as UTF-8.
        _ = payload_text.encode()
        self.runtime.replace_payload(payload_text)

    def emit(self, partial_result: PartialT) -> None:
        """
        Send a partial result to the listener given at submission, if any; partial results are not stored.

        Parameters
        ----------
        partial_result : PartialT
            Partial result.
        """
        if self.partial_listener is not None:
            self.runtime.deliver(partial(self.partial_listener, partial_result), self.partial_dispatcher)
