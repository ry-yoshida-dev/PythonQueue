from dataclasses import dataclass
from datetime import datetime

from .job_id import JobId


@dataclass(frozen=True)
class JobDraft:
    """
    Job about to be added to a store, before the store numbers it.

    Parameters
    ----------
    job_id : JobId
        Identifier chosen by the queue.
    task_name : str
        Name of the task that runs the job.
    payload : str
        Input of the task, as JSON text.
    label : str
        Short description for people watching the queue.
    priority : int
        Jobs with a higher priority run first.
    is_preemptible : bool
        Whether a job of higher priority may interrupt this one and run in its place.
    created_at : datetime
        When the job was submitted, timezone-aware.
    available_at : datetime
        Earliest time the job may start, timezone-aware.

    Raises
    ------
    ValueError
        If a time is naive or ``task_name`` is empty.
    """

    job_id: JobId
    task_name: str
    payload: str
    label: str
    priority: int
    is_preemptible: bool
    created_at: datetime
    available_at: datetime

    def __post_init__(self) -> None:
        """Validate the task name and the times."""
        if not self.task_name:
            raise ValueError("task_name must not be empty.")
        if self.created_at.tzinfo is None or self.available_at.tzinfo is None:
            raise ValueError("created_at and available_at must be timezone-aware.")
