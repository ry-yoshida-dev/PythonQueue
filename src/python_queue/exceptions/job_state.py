from ..jobs import Job


class JobStateError(ValueError):
    """Raised when a job is not in a state that allows the operation, e.g. reading the result of a running job."""

    def __init__(self, job: Job, operation: str) -> None:
        """
        Describe the refused operation.

        Parameters
        ----------
        job : Job
            Job in its current state.
        operation : str
            What was refused, e.g. "read the result of".
        """
        super().__init__(f"Cannot {operation} job {job.job_id!r}, which is {job.state.value}.")
        self.job: Job = job
