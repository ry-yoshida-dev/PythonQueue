from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from ..dispatch import Dispatcher, InlineDispatcher
from .context import JobContext
from .retry_policy import RetryPolicy
from .runtime import JobRuntime
from .task import Task


@dataclass(frozen=True)
class TaskBinding:
    """
    Task with its types erased, as the queue runs it: payload and result as JSON text.

    Parameters
    ----------
    name : str
        Name of the task.
    resources : Mapping[str, int]
        Units of each resource a job holds while running.
    retry_policy : RetryPolicy
        When a failed job runs again.
    time_limit_seconds : float | None
        Longest run before the job is asked to stop; no limit when ``None``.
    task_identity : int
        ``id`` of the task instance, to tell apart tasks of the same name.
    run : Callable[[str, JobRuntime], str]
        Runs one job from its payload text and returns its result text.
    validate_payload : Callable[[str], None]
        Raises ``ValueError`` for payload text the task cannot read.
    """

    name: str
    resources: Mapping[str, int]
    retry_policy: RetryPolicy
    time_limit_seconds: float | None
    task_identity: int
    run: Callable[[str, JobRuntime], str]
    validate_payload: Callable[[str], None]

    @classmethod
    def from_task[PayloadT, ResultT, PartialT](
        cls,
        task: Task[PayloadT, ResultT, PartialT],
        partial_listener: Callable[[PartialT], None] | None = None,
        partial_dispatcher: Dispatcher | None = None,
    ) -> "TaskBinding":
        """
        Bind a task and, for one submission, the receiver of its partial results.

        Parameters
        ----------
        task : Task[PayloadT, ResultT, PartialT]
            Task to bind.
        partial_listener : Callable[[PartialT], None] | None, optional
            Receiver of partial results; dropped when ``None``.
        partial_dispatcher : Dispatcher | None, optional
            Where ``partial_listener`` runs; on the worker thread when ``None``.

        Returns
        -------
        TaskBinding
            Binding of ``task``.

        Raises
        ------
        ValueError
            If the name is empty, or a resource unit count or the time limit is not positive.
        """
        name: str = task.name
        if not name:
            raise ValueError("A task name must not be empty.")
        resources: dict[str, int] = dict(task.resources)
        for resource, units in resources.items():
            if units < 1:
                raise ValueError(f"Task {name!r} must hold at least 1 unit of {resource!r}, got {units}.")
        time_limit_seconds: float | None = task.time_limit_seconds
        if time_limit_seconds is not None and not time_limit_seconds > 0:
            raise ValueError(f"Task {name!r} must have a positive time limit, got {time_limit_seconds}.")
        dispatcher: Dispatcher = partial_dispatcher or InlineDispatcher()

        def run(payload_text: str, runtime: JobRuntime) -> str:
            context: JobContext[PayloadT, PartialT] = JobContext(
                runtime, task.payload_serializer, partial_listener, dispatcher
            )
            result: ResultT = task.run(task.payload_serializer.decode(payload_text), context)
            result_text: str = task.result_serializer.encode(result)
            # Fail the job here, with a clear error, rather than when a store writes the text as UTF-8.
            _ = result_text.encode()
            return result_text

        def validate_payload(payload_text: str) -> None:
            _ = task.payload_serializer.decode(payload_text)

        return cls(
            name=name,
            resources=MappingProxyType(resources),
            retry_policy=task.retry_policy,
            time_limit_seconds=time_limit_seconds,
            task_identity=id(task),
            run=run,
            validate_payload=validate_payload,
        )
