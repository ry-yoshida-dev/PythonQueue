from concurrent.futures import Future, InvalidStateError
from contextlib import suppress

from ..exceptions import JobCancelledError, JobFailedError, JobStateError, QueueStoppedError
from ..jobs import Job, JobState
from ..serialization import Serializer
from .settler import Settler


class ResultPromise[ResultT](Settler):
    """
    Future of the result of one submitted job, settled by the queue when the job finishes.

    Several threads may settle it at once; the first one decides the outcome and the others change nothing.
    """

    def __init__(self, serializer: Serializer[ResultT]) -> None:
        """
        Make a pending future.

        Parameters
        ----------
        serializer : Serializer[ResultT]
            Reads the stored result.
        """
        self._serializer: Serializer[ResultT] = serializer
        self.future: Future[ResultT] = Future()

    def settle(self, job: Job) -> None:
        """
        Resolve the future from the finished job: its result, or the error that explains why there is none.

        Parameters
        ----------
        job : Job
            Finished job.

        Raises
        ------
        JobStateError
            If the job has not finished.
        """
        if self.future.done():
            return
        match job.state:
            case JobState.SUCCEEDED if job.result is not None:
                self._resolve(job.result)
            case JobState.FAILED:
                self._reject(JobFailedError(job))
            case JobState.CANCELLED:
                self._reject(JobCancelledError(job))
            case JobState.SUCCEEDED | JobState.QUEUED | JobState.RUNNING:
                raise JobStateError(job, "settle the result of")

    def fail(self, error: Exception) -> None:
        """
        Fail the future because the outcome of the job could not be stored.

        Parameters
        ----------
        error : Exception
            Error of the store.
        """
        self._reject(error)

    def abandon(self) -> None:
        """Fail the future because the queue stopped first; the job stays in the store."""
        self._reject(QueueStoppedError("The queue stopped before the job finished."))

    def _resolve(self, result_text: str) -> None:
        try:
            result: ResultT = self._serializer.decode(result_text)
        except Exception as error:  # A serializer may be faulty; its error belongs to whoever waits.
            self._reject(error)
        else:
            with suppress(InvalidStateError):
                self.future.set_result(result)

    def _reject(self, error: Exception) -> None:
        with suppress(InvalidStateError):
            self.future.set_exception(error)
