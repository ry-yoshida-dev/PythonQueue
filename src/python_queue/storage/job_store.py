from abc import ABC, abstractmethod
from collections.abc import Collection
from datetime import datetime
from types import TracebackType
from typing import Self

from ..jobs import Job, JobDraft, JobId, JobQuery


class JobStore(ABC):
    """
    Keeps jobs: what is queued, running and finished, with payloads and results.

    The queue calls a store from one thread at a time, so implementations need no locking of their own, but they may
    be called from different threads. Times are timezone-aware.
    """

    @abstractmethod
    def insert(self, draft: JobDraft) -> Job:
        """
        Add a queued job, numbered after every job added before.

        Parameters
        ----------
        draft : JobDraft
            Job to add.

        Returns
        -------
        Job
            Stored job, with its sequence.

        Raises
        ------
        ValueError
            If a job with the same identifier exists.
        """

    @abstractmethod
    def get(self, job_id: JobId) -> Job | None:
        """
        Read one job.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        Job | None
            The job, or ``None`` if no job has the identifier.
        """

    @abstractmethod
    def list_jobs(self, query: JobQuery) -> list[Job]:
        """
        List the jobs that match a query.

        Parameters
        ----------
        query : JobQuery
            Filter, order and paging.

        Returns
        -------
        list[Job]
            Matching jobs in the order of the query.
        """

    @abstractmethod
    def find_next(
        self, task_names: Collection[str], now: datetime, skipped_job_ids: Collection[JobId] = ()
    ) -> Job | None:
        """
        Find the queued job to start next among some tasks: highest priority, then lowest sequence.

        Parameters
        ----------
        task_names : Collection[str]
            Tasks whose jobs may start.
        now : datetime
            Current time; jobs available later are skipped.
        skipped_job_ids : Collection[JobId], optional
            Jobs to pass over.

        Returns
        -------
        Job | None
            The job, or ``None`` if none is ready.
        """

    @abstractmethod
    def next_available_at(self, task_names: Collection[str], now: datetime) -> datetime | None:
        """
        Earliest time a queued job of some tasks that is not ready yet becomes available.

        Parameters
        ----------
        task_names : Collection[str]
            Tasks to consider.
        now : datetime
            Current time.

        Returns
        -------
        datetime | None
            Earliest ``available_at`` after ``now``, or ``None`` if no such job is queued.
        """

    @abstractmethod
    def update(self, job: Job) -> None:
        """
        Replace a stored job with a changed snapshot of it.

        Parameters
        ----------
        job : Job
            Changed job; its identifier selects the stored one, whose sequence is kept.

        Raises
        ------
        JobNotFoundError
            If no job has its identifier.
        """

    @abstractmethod
    def delete(self, job_ids: Collection[JobId]) -> None:
        """
        Remove jobs, all or none of them; unknown identifiers are ignored.

        Parameters
        ----------
        job_ids : Collection[JobId]
            Jobs to remove.
        """

    def close(self) -> None:
        """Release what the store holds, such as a database connection; nothing by default."""

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, error_type: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()
