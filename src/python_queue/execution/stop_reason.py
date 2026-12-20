from enum import Enum


class StopReason(Enum):
    """Why a running job is asked to stop."""

    CANCEL = "cancel"
    """The job is cancelled and ends as cancelled."""
    INTERRUPT = "interrupt"
    """A job of higher priority needs its place, or the queue stops: the job is queued again."""
    TIMEOUT = "timeout"
    """The run exceeded the time limit of its task and counts as failed."""
