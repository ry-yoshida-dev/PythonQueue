from enum import Enum


class JobEventKind(Enum):
    """What happened to a job."""

    SUBMITTED = "submitted"
    """The job was added to the queue."""
    STARTED = "started"
    """A run of the job started."""
    PROGRESSED = "progressed"
    """The running job reported progress."""
    REQUEUED = "requeued"
    """The job waits again: it was interrupted, will be retried, or was left running by an earlier process."""
    FINISHED = "finished"
    """The job succeeded, failed or was cancelled; its state tells which."""
    UPDATED = "updated"
    """A setting of the job, such as its priority, changed."""
    DELETED = "deleted"
    """The job was removed from the store."""
