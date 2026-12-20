from dataclasses import dataclass
from datetime import datetime

from .order import JobOrder
from .state import JobState


@dataclass(frozen=True)
class JobQuery:
    """
    Which jobs to list, and in which order.

    Parameters
    ----------
    states : frozenset[JobState] | None, optional
        Only jobs in one of these states; every state when ``None``.
    task_names : frozenset[str] | None, optional
        Only jobs of one of these tasks; every task when ``None``.
    finished_before : datetime | None, optional
        Only jobs that finished before this time; no limit when ``None``.
    order : JobOrder, optional
        Order of the listed jobs.
    limit : int | None, optional
        Most jobs to list; no limit when ``None``.
    offset : int, optional
        Jobs to skip before listing.

    Raises
    ------
    ValueError
        If ``limit`` or ``offset`` is negative.
    """

    states: frozenset[JobState] | None = None
    task_names: frozenset[str] | None = None
    finished_before: datetime | None = None
    order: JobOrder = JobOrder.OLDEST_FIRST
    limit: int | None = None
    offset: int = 0

    def __post_init__(self) -> None:
        """Validate the paging."""
        if self.limit is not None and self.limit < 0:
            raise ValueError(f"limit must not be negative, got {self.limit}.")
        if self.offset < 0:
            raise ValueError(f"offset must not be negative, got {self.offset}.")
