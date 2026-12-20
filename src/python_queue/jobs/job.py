from dataclasses import dataclass, field
from datetime import datetime

from .failure import JobFailure
from .job_id import JobId
from .progress import JobProgress
from .state import JobState


@dataclass(frozen=True)
class Job:
    """
    Snapshot of a job as the store keeps it; change it with ``dataclasses.replace``.

    Parameters
    ----------
    job_id : JobId
        Identifier, unique within the store.
    task_name : str
        Name of the task that runs the job.
    payload : str
        Input of the task, as JSON text; a task may replace it while running, e.g. with the work that remains.
    label : str
        Short description for people watching the queue.
    state : JobState
        Where the job is in its life.
    priority : int
        Jobs with a higher priority run first; jobs of equal priority run in the order they were submitted.
    is_preemptible : bool
        Whether a job of higher priority may interrupt this one and run in its place.
    sequence : int
        Submission order assigned by the store, increasing.
    failure_count : int
        Runs that ended with an error.
    created_at : datetime
        When the job was submitted.
    available_at : datetime
        Earliest time the job may start; later than ``created_at`` for delayed jobs and retries.
    started_at : datetime | None, optional
        When the current or last run started; ``None`` before the first run and while queued again.
    finished_at : datetime | None, optional
        When the job finished; ``None`` while it is not finished.
    progress : JobProgress, optional
        Progress last reported by the task.
    result : str | None, optional
        Output of the task as JSON text; set only once the job succeeded.
    failure : JobFailure | None, optional
        Error of the last run that raised; kept while the job waits again.
    is_cancel_requested : bool, optional
        Whether the job was cancelled while running; its state changes only once its task returns.
    orphan_count : int, optional
        Runs left behind by a process or queue that ended first.
    """

    job_id: JobId
    task_name: str
    payload: str
    label: str
    state: JobState
    priority: int
    is_preemptible: bool
    sequence: int
    failure_count: int
    created_at: datetime
    available_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    progress: JobProgress = field(default_factory=JobProgress)
    result: str | None = None
    failure: JobFailure | None = None
    is_cancel_requested: bool = False
    orphan_count: int = 0
