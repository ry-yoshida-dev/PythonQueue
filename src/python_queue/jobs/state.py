from enum import Enum


class JobState(Enum):
    """Where a job is in its life: waiting, running, or finished in one of three ways."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_finished(self) -> bool:
        """
        Whether the job has ended and will never run again.

        Returns
        -------
        bool
            True for ``SUCCEEDED``, ``FAILED`` and ``CANCELLED``.
        """
        match self:
            case JobState.QUEUED | JobState.RUNNING:
                return False
            case JobState.SUCCEEDED | JobState.FAILED | JobState.CANCELLED:
                return True

    @classmethod
    def finished_states(cls) -> frozenset["JobState"]:
        """
        States of jobs that have ended.

        Returns
        -------
        frozenset[JobState]
            Every state whose ``is_finished`` is True.
        """
        return frozenset(state for state in cls if state.is_finished)
