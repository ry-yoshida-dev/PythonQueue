from ..jobs import JobId


class JobNotFoundError(LookupError):
    """Raised when no job has the given identifier."""

    def __init__(self, job_id: JobId) -> None:
        """
        Describe the missing job.

        Parameters
        ----------
        job_id : JobId
            Identifier that matched no job.
        """
        super().__init__(f"No job has the identifier {job_id!r}.")
        self.job_id: JobId = job_id
