class QueueStoppedError(RuntimeError):
    """Raised when submitting to a stopped queue, or waiting for a job the queue stopped before it finished."""
