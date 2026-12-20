import asyncio
from collections.abc import Callable
from dataclasses import dataclass

from ..dispatcher import Dispatcher


@dataclass(frozen=True)
class AsyncioLoopDispatcher(Dispatcher):
    """
    Calls listeners on an asyncio event loop, e.g. the one of a web server, from any thread.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        Loop running the listeners.
    """

    loop: asyncio.AbstractEventLoop

    def dispatch(self, delivery: Callable[[], None], /) -> None:
        """
        Schedule a delivery on the loop; dropped once the loop is closed.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of a listener.
        """
        if not self.loop.is_closed():
            self.loop.call_soon_threadsafe(delivery)
