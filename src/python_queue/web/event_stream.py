import asyncio

from ..events import JobEvent
from ..jobs import JobId


class JobEventStream:
    """
    Events waiting to be sent to one client, keeping only the latest per job so a slow client never falls behind.

    Used on one event loop: ``push`` must run there, e.g. through an ``AsyncioLoopDispatcher``.
    """

    def __init__(self) -> None:
        """Start empty."""
        self._latest: dict[JobId, JobEvent] = {}
        self._signal: asyncio.Event = asyncio.Event()

    def push(self, event: JobEvent) -> None:
        """
        Add an event, replacing an unsent one of the same job and moving the job to the end.

        Parameters
        ----------
        event : JobEvent
            Event to send.
        """
        _ = self._latest.pop(event.job.job_id, None)
        self._latest[event.job.job_id] = event
        self._signal.set()

    async def next_batch(self) -> list[JobEvent]:
        """
        Wait for events and take all of them.

        Returns
        -------
        list[JobEvent]
            Latest event of each changed job, in the order of their last change.
        """
        await self._signal.wait()
        self._signal.clear()
        batch: list[JobEvent] = list(self._latest.values())
        self._latest.clear()
        return batch
