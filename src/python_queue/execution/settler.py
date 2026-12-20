from typing import Protocol

from ..jobs import Job


class Settler(Protocol):
    """
    Whatever waits for a job to finish, whatever the type of its result.

    The queue calls it without holding its lock, possibly from several threads at once; only the first call counts.
    """

    def settle(self, job: Job) -> None:
        """
        Report that the job finished.

        Parameters
        ----------
        job : Job
            Finished job.
        """
        ...

    def fail(self, error: Exception) -> None:
        """
        Report that the job ended but its outcome could not be stored.

        Parameters
        ----------
        error : Exception
            Error of the store.
        """
        ...

    def abandon(self) -> None:
        """Report that the queue stopped before the job finished."""
        ...
