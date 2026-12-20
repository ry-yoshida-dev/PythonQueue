from dataclasses import dataclass

from .limits import MAX_STORED_INTEGER


@dataclass(frozen=True)
class JobProgress:
    """
    How far a running job has come, as reported by its task.

    Parameters
    ----------
    completed : int, optional
        Units of work done.
    total : int | None, optional
        Units of work in all; ``None`` while the task does not know.
    message : str, optional
        What the task is doing, for people watching the queue.

    Raises
    ------
    ValueError
        If ``completed`` or ``total`` is negative or too large to store, ``completed`` exceeds ``total``, or
        ``message`` cannot be written as UTF-8.
    """

    completed: int = 0
    total: int | None = None
    message: str = ""

    def __post_init__(self) -> None:
        """Validate the counts and the message."""
        if self.completed < 0:
            raise ValueError(f"completed must not be negative, got {self.completed}.")
        if self.total is not None and not 0 <= self.completed <= self.total:
            raise ValueError(f"completed must lie in [0, total], got {self.completed} of {self.total}.")
        if max(self.completed, self.total or 0) > MAX_STORED_INTEGER:
            raise ValueError(f"completed and total must not exceed {MAX_STORED_INTEGER}.")
        _ = self.message.encode()

    @property
    def fraction(self) -> float | None:
        """
        Share of the work done.

        Returns
        -------
        float | None
            Value in [0, 1], 1 for an empty total, or ``None`` while the total is unknown.
        """
        if self.total is None:
            return None
        if self.total == 0:
            return 1.0
        return self.completed / self.total
