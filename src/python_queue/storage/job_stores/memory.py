import bisect
from collections.abc import Collection
from dataclasses import replace
from datetime import datetime

from ...exceptions import JobNotFoundError
from ...jobs import Job, JobDraft, JobId, JobOrder, JobQuery, JobState
from ..job_store import JobStore

type _RunKey = tuple[int, int, JobId]
type _AvailabilityKey = tuple[datetime, JobId]


class MemoryJobStore(JobStore):
    """
    Keeps jobs in memory; they are lost when the process ends.

    Queued jobs are indexed by availability, and per task in run order once ``find_next`` saw them available, so
    scheduling scans neither every job nor the delayed ones.
    """

    def __init__(self) -> None:
        """Start empty."""
        self._jobs: dict[JobId, Job] = {}
        self._ready_by_task: dict[str, list[_RunKey]] = {}
        # Queued jobs of every task that are not in ``_ready_by_task`` yet.
        self._waiting: list[_AvailabilityKey] = []
        self._availability_by_task: dict[str, list[_AvailabilityKey]] = {}
        self._last_sequence: int = 0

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
        if draft.job_id in self._jobs:
            raise ValueError(f"A job with the identifier {draft.job_id!r} exists.")
        self._last_sequence += 1
        job: Job = draft.to_job(self._last_sequence)
        self._jobs[job.job_id] = job
        self._index(job)
        return job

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
        return self._jobs.get(job_id)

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
        finished_before: datetime | None = query.finished_before
        matching: list[Job] = [
            job
            for job in self._jobs.values()
            if (query.states is None or job.state in query.states)
            and (query.task_names is None or job.task_name in query.task_names)
            and (finished_before is None or (job.finished_at is not None and job.finished_at < finished_before))
        ]
        match query.order:
            case JobOrder.RUN_ORDER:
                matching.sort(key=lambda job: (-job.priority, job.sequence))
            case JobOrder.OLDEST_FIRST:
                matching.sort(key=lambda job: job.sequence)
            case JobOrder.NEWEST_FIRST:
                matching.sort(key=lambda job: job.sequence, reverse=True)
        end: int | None = None if query.limit is None else query.offset + query.limit
        return matching[query.offset : end]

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
        self._index_ready_jobs(now)
        best_key: _RunKey | None = None
        for task_name in task_names:
            for key in self._ready_by_task.get(task_name, ()):
                if best_key is not None and key >= best_key:
                    break
                # A job stays indexed as ready when the clock is set back, so its time is checked again.
                if key[2] not in skipped_job_ids and self._jobs[key[2]].available_at <= now:
                    best_key = key
                    break
        return None if best_key is None else self._jobs[best_key[2]]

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
        times: list[datetime] = []
        for task_name in task_names:
            keys: list[_AvailabilityKey] = self._availability_by_task.get(task_name, [])
            position: int = bisect.bisect_right(keys, now, key=lambda key: key[0])
            if position < len(keys):
                times.append(keys[position][0])
        return min(times, default=None)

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
        stored: Job | None = self._jobs.get(job.job_id)
        if stored is None:
            raise JobNotFoundError(job.job_id)
        self._unindex(stored)
        updated: Job = replace(job, sequence=stored.sequence)
        self._jobs[job.job_id] = updated
        self._index(updated)

    def delete(self, job_ids: Collection[JobId]) -> None:
        """
        Remove jobs; unknown identifiers are ignored.

        Parameters
        ----------
        job_ids : Collection[JobId]
            Jobs to remove.
        """
        for job_id in job_ids:
            job: Job | None = self._jobs.pop(job_id, None)
            if job is not None:
                self._unindex(job)

    def _index(self, job: Job) -> None:
        if job.state is JobState.QUEUED:
            key: _AvailabilityKey = (job.available_at, job.job_id)
            bisect.insort(self._waiting, key)
            bisect.insort(self._availability_by_task.setdefault(job.task_name, []), key)

    def _unindex(self, job: Job) -> None:
        if job.state is not JobState.QUEUED:
            return
        key: _AvailabilityKey = (job.available_at, job.job_id)
        times: list[_AvailabilityKey] = self._availability_by_task[job.task_name]
        del times[bisect.bisect_left(times, key)]
        if not times:
            del self._availability_by_task[job.task_name]
        position: int = bisect.bisect_left(self._waiting, key)
        if position < len(self._waiting) and self._waiting[position] == key:
            del self._waiting[position]
            return
        ready: list[_RunKey] = self._ready_by_task[job.task_name]
        del ready[bisect.bisect_left(ready, self._run_key(job))]
        if not ready:
            del self._ready_by_task[job.task_name]

    def _index_ready_jobs(self, now: datetime) -> None:
        count: int = bisect.bisect_right(self._waiting, now, key=lambda key: key[0])
        for _, job_id in self._waiting[:count]:
            job: Job = self._jobs[job_id]
            bisect.insort(self._ready_by_task.setdefault(job.task_name, []), self._run_key(job))
        del self._waiting[:count]

    @staticmethod
    def _run_key(job: Job) -> _RunKey:
        return (-job.priority, job.sequence, job.job_id)
