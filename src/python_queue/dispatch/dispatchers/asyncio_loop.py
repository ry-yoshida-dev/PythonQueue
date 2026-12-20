import asyncio
from collections.abc import Callable

from ..dispatcher import Dispatcher


class AsyncioLoopDispatcher(Dispatcher):
    """Calls listeners on an asyncio event loop, e.g. the one of a web server, from any thread."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        """
        Remember the loop.

        Parameters
        ----------
        loop : asyncio.AbstractEventLoop
            Loop running the listeners.
        """
        self._loop: asyncio.AbstractEventLoop = loop

    def dispatch(self, delivery: Callable[[], None], /) -> None:
        """
        Schedule a delivery on the loop; dropped once the loop is closed.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of a listener.
        """
        if not self._loop.is_closed():
            self._loop.call_soon_threadsafe(delivery)
