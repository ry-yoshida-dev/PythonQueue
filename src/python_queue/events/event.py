from dataclasses import dataclass

from ..jobs import Job
from .kind import JobEventKind


@dataclass(frozen=True)
class JobEvent:
    """
    Change of a job, sent to the listeners of the queue.

    Parameters
    ----------
    kind : JobEventKind
        What happened.
    job : Job
        The job right after the change; for ``DELETED``, right before its removal.
    """

    kind: JobEventKind
    job: Job
