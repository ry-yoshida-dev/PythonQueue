import traceback
from dataclasses import dataclass

from .text import to_storable


@dataclass(frozen=True)
class JobFailure:
    """
    Error that ended a run of a job.

    Parameters
    ----------
    error_type : str
        Qualified name of the exception class.
    message : str
        Message of the exception.
    traceback : str
        Formatted traceback, for logs and debugging.
    """

    error_type: str
    message: str
    traceback: str

    @classmethod
    def from_exception(cls, error: BaseException) -> "JobFailure":
        """
        Describe an exception raised by a task.

        Parameters
        ----------
        error : BaseException
            Exception to describe.

        Returns
        -------
        JobFailure
            Description of ``error`` with its traceback.
        """
        error_class: type[BaseException] = type(error)
        try:
            message: str = str(error)
        except Exception:  # The class may be faulty; its error must not hide the one to describe.
            message = "<the message could not be read>"
        return cls(
            error_type=f"{error_class.__module__}.{error_class.__qualname__}",
            message=to_storable(message),
            traceback=to_storable("".join(traceback.format_exception(error))),
        )
