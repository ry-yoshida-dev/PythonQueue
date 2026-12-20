from collections.abc import Callable

from ..dispatcher import Dispatcher


class InlineDispatcher(Dispatcher):
    """
    Calls listeners right away on the thread that caused the event: a worker thread, or the caller of a queue method.

    Listeners must then be thread-safe and quick, as a worker waits for them.
    """

    def dispatch(self, delivery: Callable[[], None], /) -> None:
        """
        Run a delivery now.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of a listener.
        """
        delivery()
