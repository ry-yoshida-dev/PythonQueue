import math
from dataclasses import dataclass

from ..jobs import MAX_DELAY_SECONDS


@dataclass(frozen=True)
class RetryPolicy:
    """
    When a failed job runs again, and how long it waits first.

    The n-th retry waits ``initial_delay_seconds * backoff_factor ** (n - 1)`` seconds, at most ``max_delay_seconds``.

    Parameters
    ----------
    max_attempts : int, optional
        Runs allowed in all, counting the first; 1 never retries.
    initial_delay_seconds : float, optional
        Wait before the first retry.
    backoff_factor : float, optional
        Factor by which each further wait grows.
    max_delay_seconds : float, optional
        Longest wait.
    retryable_errors : tuple[type[Exception], ...], optional
        Errors worth a retry; any other error fails the job at once.

    Raises
    ------
    ValueError
        If ``max_attempts`` is below 1, a delay is negative, ``max_delay_seconds`` exceeds ten years, or
        ``backoff_factor`` is below 1.
    """

    max_attempts: int = 1
    initial_delay_seconds: float = 1.0
    backoff_factor: float = 2.0
    max_delay_seconds: float = 300.0
    retryable_errors: tuple[type[Exception], ...] = (Exception,)

    def __post_init__(self) -> None:
        """Validate the limits."""
        if self.max_attempts < 1:
            raise ValueError(f"max_attempts must be at least 1, got {self.max_attempts}.")
        if not self.initial_delay_seconds >= 0:
            raise ValueError(f"initial_delay_seconds must not be negative, got {self.initial_delay_seconds}.")
        if not 0 <= self.max_delay_seconds <= MAX_DELAY_SECONDS:
            raise ValueError(f"max_delay_seconds must lie in [0, {MAX_DELAY_SECONDS}], got {self.max_delay_seconds}.")
        if not self.backoff_factor >= 1:
            raise ValueError(f"backoff_factor must be at least 1, got {self.backoff_factor}.")

    def is_retrying(self, error: BaseException, failure_count: int) -> bool:
        """
        Whether a job that just failed runs again.

        Parameters
        ----------
        error : BaseException
            Error of the failed run.
        failure_count : int
            Failed runs so far, counting this one.

        Returns
        -------
        bool
            True if attempts remain and ``error`` is retryable.
        """
        return failure_count < self.max_attempts and isinstance(error, self.retryable_errors)

    def delay_seconds(self, failure_count: int) -> float:
        """
        Wait before the next run.

        Parameters
        ----------
        failure_count : int
            Failed runs so far, at least 1.

        Returns
        -------
        float
            Seconds to wait.

        Raises
        ------
        ValueError
            If ``failure_count`` is below 1.
        """
        if failure_count < 1:
            raise ValueError(f"failure_count must be at least 1, got {failure_count}.")
        if self.initial_delay_seconds == 0:
            return 0.0
        if self.initial_delay_seconds >= self.max_delay_seconds:
            return self.max_delay_seconds
        # Compare logarithms first: the power itself overflows after many failures.
        growth_limit: float = math.log(self.max_delay_seconds / self.initial_delay_seconds)
        if (failure_count - 1) * math.log(self.backoff_factor) >= growth_limit:
            return self.max_delay_seconds
        return min(self.initial_delay_seconds * self.backoff_factor ** (failure_count - 1), self.max_delay_seconds)
