from ..jobs import Job


class JobCancelledError(Exception):
    """Raised when waiting for the result of a job that was cancelled."""

    def __init__(self, job: Job) -> None:
        """
        Describe the cancelled job.

        Parameters
        ----------
        job : Job
            Cancelled job.
        """
        super().__init__(f"Job {job.job_id!r} was cancelled.")
        self.job: Job = job
