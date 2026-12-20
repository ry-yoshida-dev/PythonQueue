from ..jobs import Job


class JobFailedError(Exception):
    """Raised when waiting for the result of a job that failed."""

    def __init__(self, job: Job) -> None:
        """
        Describe the failed job.

        Parameters
        ----------
        job : Job
            Failed job, with its failure.
        """
        reason: str = "" if job.failure is None else f": {job.failure.error_type}: {job.failure.message}"
        super().__init__(f"Job {job.job_id!r} failed{reason}")
        self.job: Job = job
