from collections.abc import Callable
from typing import Protocol


class Dispatcher(Protocol):
    """
    Decides on which thread or event loop a listener of the queue is called.

    Deliveries must run in the order they were dispatched.
    """

    def dispatch(self, delivery: Callable[[], None], /) -> None:
        """
        Run a delivery now or schedule it.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of a listener.
        """
        ...
