from pydantic import BaseModel

from ...jobs import JobFailure


class FailureView(BaseModel):
    """Error of a job as sent to clients; the traceback stays on the server, in the store and the log."""

    error_type: str
    message: str

    @classmethod
    def from_failure(cls, failure: JobFailure) -> "FailureView":
        """
        Describe an error.

        Parameters
        ----------
        failure : JobFailure
            Error to describe.

        Returns
        -------
        FailureView
            View of ``failure``.
        """
        return cls(error_type=failure.error_type, message=failure.message)
