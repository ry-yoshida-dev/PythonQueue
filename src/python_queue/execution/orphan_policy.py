from enum import Enum


class OrphanPolicy(Enum):
    """What a starting queue does with jobs its store shows as running: left behind by a process that ended."""

    REQUEUE = "requeue"
    """Queue them again, to run from their last stored payload."""
    FAIL = "fail"
    """Mark them failed, for work that must not run twice."""
