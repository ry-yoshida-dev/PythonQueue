from enum import Enum


class JobOrder(Enum):
    """Order in which a store lists jobs."""

    RUN_ORDER = "run_order"
    """Highest priority first, then oldest first: the order queued jobs start in."""
    OLDEST_FIRST = "oldest_first"
    """Submission order."""
    NEWEST_FIRST = "newest_first"
    """Reverse submission order."""
