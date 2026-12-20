from abc import ABC, abstractmethod
from collections.abc import Mapping

from ..serialization import Serializer
from .context import JobContext
from .retry_policy import RetryPolicy


class Task[PayloadT, ResultT, PartialT](ABC):
    """
    Kind of work the queue runs: each job of the task is one call of ``run`` with the payload of the job.

    ``PayloadT`` is the input, ``ResultT`` the stored output, and ``PartialT`` the type of partial results sent while
    running (``None`` if the task sends none). Payloads and results are stored as JSON text through the serializers.
    A task instance is shared by all its jobs and may keep state between them, such as an open connection; with more
    than one worker, ``run`` may be called from several threads at once unless a resource limits it to one.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """
        Name that identifies the task in stored jobs; keep it stable across releases.

        Returns
        -------
        str
            Non-empty name, unique within a queue.
        """

    @property
    @abstractmethod
    def payload_serializer(self) -> Serializer[PayloadT]:
        """
        Serializer of payloads.

        Returns
        -------
        Serializer[PayloadT]
            Serializer.
        """

    @property
    @abstractmethod
    def result_serializer(self) -> Serializer[ResultT]:
        """
        Serializer of results.

        Returns
        -------
        Serializer[ResultT]
            Serializer.
        """

    @property
    def resources(self) -> Mapping[str, int]:
        """
        Units of the queue's named resources a job holds while it runs; none by default.

        Returns
        -------
        Mapping[str, int]
            Positive units by resource name.
        """
        return {}

    @property
    def retry_policy(self) -> RetryPolicy:
        """
        When a failed job runs again; never by default.

        Returns
        -------
        RetryPolicy
            Policy.
        """
        return RetryPolicy()

    @abstractmethod
    def run(self, payload: PayloadT, context: JobContext[PayloadT, PartialT]) -> ResultT:
        """
        Do the work of one job.

        Parameters
        ----------
        payload : PayloadT
            Input of the job.
        context : JobContext[PayloadT, PartialT]
            Stop requests, progress, payload replacement and partial results.

        Returns
        -------
        ResultT
            Output of the job; discarded when the task returns early on a stop request.
        """
