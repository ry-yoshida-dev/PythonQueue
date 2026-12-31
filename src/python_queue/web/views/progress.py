from pydantic import BaseModel

from ...jobs import JobProgress


class ProgressView(BaseModel):
    """Progress of a job as sent to clients."""

    completed: int
    total: int | None
    message: str

    @classmethod
    def from_progress(cls, progress: JobProgress) -> "ProgressView":
        """
        Describe progress.

        Parameters
        ----------
        progress : JobProgress
            Progress to describe.

        Returns
        -------
        ProgressView
            View of ``progress``.
        """
        return cls(completed=progress.completed, total=progress.total, message=progress.message)
