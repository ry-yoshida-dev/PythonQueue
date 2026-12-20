class InvalidPayloadError(ValueError):
    """Raised when an encoded payload cannot be read by the serializer of its task."""

    def __init__(self, task_name: str, reason: str) -> None:
        """
        Describe the rejected payload.

        Parameters
        ----------
        task_name : str
            Name of the task.
        reason : str
            Why the serializer rejected it.
        """
        super().__init__(f"Invalid payload for the task {task_name!r}: {reason}")
        self.task_name: str = task_name
        self.reason: str = reason
