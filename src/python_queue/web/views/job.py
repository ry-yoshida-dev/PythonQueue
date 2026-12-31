from datetime import datetime

from pydantic import BaseModel

from ...jobs import Job, JobState
from .failure import FailureView
from .progress import ProgressView


class JobView(BaseModel):
    """Job as sent to clients, without its payload and result, which may be large or private."""

    job_id: str
    task_name: str
    label: str
    state: JobState
    priority: int
    is_preemptible: bool
    is_cancel_requested: bool
    sequence: int
    failure_count: int
    created_at: datetime
    available_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    progress: ProgressView
    failure: FailureView | None

    @classmethod
    def from_job(cls, job: Job) -> "JobView":
        """
        Describe a job.

        Parameters
        ----------
        job : Job
            Job to describe.

        Returns
        -------
        JobView
            View of ``job``.
        """
        return cls(
            job_id=job.job_id,
            task_name=job.task_name,
            label=job.label,
            state=job.state,
            priority=job.priority,
            is_preemptible=job.is_preemptible,
            is_cancel_requested=job.is_cancel_requested,
            sequence=job.sequence,
            failure_count=job.failure_count,
            created_at=job.created_at,
            available_at=job.available_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            progress=ProgressView.from_progress(job.progress),
            failure=None if job.failure is None else FailureView.from_failure(job.failure),
        )
