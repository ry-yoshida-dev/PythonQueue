from enum import Enum


class QueueLifecycle(Enum):
    """Phase of a queue: jobs may be submitted while it is created or running, and run only while running."""

    CREATED = "created"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"

    @property
    def is_accepting(self) -> bool:
        """
        Whether tasks may be registered and jobs submitted.

        Returns
        -------
        bool
            True before the queue starts stopping.
        """
        match self:
            case QueueLifecycle.CREATED | QueueLifecycle.RUNNING:
                return True
            case QueueLifecycle.STOPPING | QueueLifecycle.STOPPED:
                return False
