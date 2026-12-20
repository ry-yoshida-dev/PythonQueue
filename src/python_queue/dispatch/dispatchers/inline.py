from collections.abc import Callable

from ..dispatcher import Dispatcher


class InlineDispatcher(Dispatcher):
    """
    Calls listeners right away on the thread that delivers the event: a thread of the queue, or a caller of its methods.

    That is usually the thread that caused the event, but a thread already delivering events also takes those of others.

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
