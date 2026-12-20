from typing import TYPE_CHECKING

from .dispatch import AsyncioLoopDispatcher, Dispatcher, InlineDispatcher
from .events import JobEvent, JobEventKind, Subscription
from .exceptions import (
    InvalidPayloadError,
    JobCancelledError,
    JobFailedError,
    JobNotFoundError,
    JobStateError,
    QueueStoppedError,
    UnknownTaskError,
)
from .execution import JobHandle, JobQueue, OrphanPolicy, QueueLifecycle
from .jobs import Job, JobDraft, JobFailure, JobId, JobOrder, JobProgress, JobQuery, JobState
from .serialization import JsonValue, NoneSerializer, Serializer, StandardJsonSerializer
from .storage import JobStore, MemoryJobStore, SqliteJobStore
from .tasks import JobContext, RetryPolicy, Task

if TYPE_CHECKING:
    from .serialization.serializers.pydantic import PydanticSerializer as PydanticSerializer
else:

    def __getattr__(name: str) -> object:
        # Imported on first use, as it needs the pydantic extra; left out of __all__ for the same reason.
        if name == "PydanticSerializer":
            from .serialization.serializers.pydantic import PydanticSerializer

            return PydanticSerializer
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "AsyncioLoopDispatcher",
    "Dispatcher",
    "InlineDispatcher",
    "InvalidPayloadError",
    "Job",
    "JobCancelledError",
    "JobContext",
    "JobDraft",
    "JobEvent",
    "JobEventKind",
    "JobFailedError",
    "JobFailure",
    "JobHandle",
    "JobId",
    "JobNotFoundError",
    "JobOrder",
    "JobProgress",
    "JobQuery",
    "JobQueue",
    "JobState",
    "JobStateError",
    "JobStore",
    "JsonValue",
    "MemoryJobStore",
    "NoneSerializer",
    "OrphanPolicy",
    "QueueLifecycle",
    "QueueStoppedError",
    "RetryPolicy",
    "Serializer",
    "SqliteJobStore",
    "StandardJsonSerializer",
    "Subscription",
    "Task",
    "UnknownTaskError",
]
