from collections.abc import Callable
from types import TracebackType
from typing import Self


class Subscription:
    """Registration of a listener with a queue; closing it stops the deliveries."""

    def __init__(self, unsubscribe: Callable[[], None]) -> None:
        """
        Remember how to unsubscribe.

        Parameters
        ----------
        unsubscribe : Callable[[], None]
            Removes the listener from the queue.
        """
        self._unsubscribe: Callable[[], None] = unsubscribe
        self._is_closed: bool = False

    @property
    def is_closed(self) -> bool:
        """
        Whether the listener was removed.

        Returns
        -------
        bool
            True after ``close``.
        """
        return self._is_closed

    def close(self) -> None:
        """Remove the listener; events already dispatched may still arrive. Closing twice does nothing."""
        if not self._is_closed:
            self._is_closed = True
            self._unsubscribe()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, error_type: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()
