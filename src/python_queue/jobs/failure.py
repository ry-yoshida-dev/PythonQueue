import traceback
from dataclasses import dataclass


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
        # Messages may hold lone surrogates, e.g. from undecodable file names, which stores cannot write as UTF-8.
        error_class: type[BaseException] = type(error)
        return cls(
            error_type=f"{error_class.__module__}.{error_class.__qualname__}",
            message=cls._to_storable(str(error)),
            traceback=cls._to_storable("".join(traceback.format_exception(error))),
        )

    @staticmethod
    def _to_storable(text: str) -> str:
        return text.encode(errors="backslashreplace").decode()
