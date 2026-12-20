import logging
from collections import deque
from collections.abc import Callable
from threading import Lock, RLock, current_thread, main_thread

from ..dispatch import Dispatcher

LOGGER: logging.Logger = logging.getLogger(__name__)


class Outbox:
    """
    Delivers events to listeners in the order they happened, outside the lock of the queue.

    Deliveries are put in order while the queue holds its lock and handed to their dispatchers by ``flush`` once it is
    released, so listeners may call the queue. One thread flushes at a time; a thread that finds another flushing
    leaves its deliveries to it. A listener that raises is logged and does not stop the others, nor the thread.
    """

    def __init__(self) -> None:
        """Start empty."""
        self._deliveries: deque[tuple[Callable[[], None], Dispatcher]] = deque()
        self._lock: Lock = Lock()
        self._flush_lock: RLock = RLock()

    def put(self, delivery: Callable[[], None], dispatcher: Dispatcher) -> None:
        """
        Add a delivery after every one put before.

        Parameters
        ----------
        delivery : Callable[[], None]
            Call of a listener.
        dispatcher : Dispatcher
            Where the listener runs.
        """
        with self._lock:
            self._deliveries.append((delivery, dispatcher))

    def flush(self) -> None:
        """Dispatch every delivery put so far, unless another thread is dispatching them."""
        while self._has_deliveries():
            if not self._flush_lock.acquire(blocking=False):
                # The flushing thread checks again after it lets go, so it sees what was put before this attempt.
                return
            try:
                while (entry := self._pop()) is not None:
                    self._dispatch(*entry)
            finally:
                self._flush_lock.release()

    def _has_deliveries(self) -> bool:
        with self._lock:
            return bool(self._deliveries)

    def _pop(self) -> tuple[Callable[[], None], Dispatcher] | None:
        with self._lock:
            return self._deliveries.popleft() if self._deliveries else None

    @staticmethod
    def _dispatch(delivery: Callable[[], None], dispatcher: Dispatcher) -> None:
        try:
            dispatcher.dispatch(delivery)
        except BaseException as error:
            # Ctrl+C during a listener belongs to the main thread; anything else, even SystemExit, to the listener.
            if isinstance(error, KeyboardInterrupt) and current_thread() is main_thread():
                raise
            LOGGER.exception("A listener of the job queue failed.")
