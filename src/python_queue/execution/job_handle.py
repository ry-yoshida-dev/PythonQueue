import asyncio
from concurrent.futures import Future
from typing import TYPE_CHECKING

from ..jobs import Job, JobId

if TYPE_CHECKING:
    from .job_queue import JobQueue


class JobHandle[ResultT]:
    """
    Submitted job as its submitter sees it: wait for its typed result, follow it or cancel it.

    A handle lives as long as the queue that returned it; after a restart, use ``JobQueue.get`` and
    ``JobQueue.read_result`` with the job identifier instead.
    """

    def __init__(self, job_id: JobId, future: "Future[ResultT]", queue: "JobQueue") -> None:
        """
        Wrap the future of a submitted job.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.
        future : Future[ResultT]
            Future settled when the job finishes.
        queue : JobQueue
            Queue running the job.
        """
        self._job_id: JobId = job_id
        self._future: Future[ResultT] = future
        self._queue: JobQueue = queue

    @property
    def job_id(self) -> JobId:
        """
        Identifier of the job.

        Returns
        -------
        JobId
            Identifier.
        """
        return self._job_id

    @property
    def job(self) -> Job:
        """
        Current snapshot of the job.

        Returns
        -------
        Job
            Snapshot, with live progress while it runs.
        """
        return self._queue.get(self._job_id)

    @property
    def is_done(self) -> bool:
        """
        Whether waiting for the result returns at once.

        Returns
        -------
        bool
            True once the job finished or the queue stopped.
        """
        return self._future.done()

    def result(self, timeout_seconds: float | None = None) -> ResultT:
        """
        Wait for the result.

        Parameters
        ----------
        timeout_seconds : float | None, optional
            Longest wait; no limit when ``None``.

        Returns
        -------
        ResultT
            Result of the job.

        Raises
        ------
        TimeoutError
            If the job has not finished in time.
        JobFailedError
            If the job failed.
        JobCancelledError
            If the job was cancelled.
        QueueStoppedError
            If the queue stopped before the job finished.
        Exception
            Error of the store if it could not keep the outcome, or of the serializer if it could not read the result.
        """
        return self._future.result(timeout_seconds)

    async def result_async(self) -> ResultT:
        """
        Wait for the result on an asyncio event loop; cancelling the wait does not cancel the job.

        Returns
        -------
        ResultT
            Result of the job.

        Raises
        ------
        JobFailedError
            If the job failed.
        JobCancelledError
            If the job was cancelled.
        QueueStoppedError
            If the queue stopped before the job finished.
        Exception
            Error of the store if it could not keep the outcome, or of the serializer if it could not read the result.
        """
        return await asyncio.shield(asyncio.wrap_future(self._future))

    def cancel(self) -> Job:
        """
        Cancel the job: at once if queued, at its next stop check if running.

        Returns
        -------
        Job
            Snapshot of the job after the request.
        """
        return self._queue.cancel(self._job_id)
