from collections.abc import Callable
from typing import Protocol

from ..dispatch import Dispatcher
from ..jobs import JobId, JobProgress


class JobRuntime(Protocol):
    """What the queue offers a running job, before ``JobContext`` adds the types of its task."""

    @property
    def job_id(self) -> JobId:
        """
        Identifier of the running job.

        Returns
        -------
        JobId
            Identifier.
        """
        ...

    @property
    def attempt_number(self) -> int:
        """
        Number of this run among the runs that may fail, from 1.

        Returns
        -------
        int
            1 plus the failed runs so far.
        """
        ...

    @property
    def is_stop_requested(self) -> bool:
        """
        Whether the job is asked to return early, because it is cancelled, interrupted or over its time limit.

        Returns
        -------
        bool
            True once a stop is requested.
        """
        ...

    def report_progress(self, progress: JobProgress) -> None:
        """
        Publish how far the job has come.

        Parameters
        ----------
        progress : JobProgress
            Progress.
        """
        ...

    def replace_payload(self, payload: str) -> None:
        """
        Store the payload a later run starts from.

        Parameters
        ----------
        payload : str
            Payload as JSON text.
        """
        ...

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
        ...
