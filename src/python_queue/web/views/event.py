from pydantic import BaseModel

from ...events import JobEvent, JobEventKind
from .job import JobView


class JobEventView(BaseModel):
    """Change of a job as sent to clients over the event WebSocket."""

    kind: JobEventKind
    job: JobView

    @classmethod
    def from_event(cls, event: JobEvent) -> "JobEventView":
        """
        Describe an event.

        Parameters
        ----------
        event : JobEvent
            Event to describe.

        Returns
        -------
        JobEventView
            View of ``event``.
        """
        return cls(kind=event.kind, job=JobView.from_job(event.job))
