class UnknownTaskError(LookupError):
    """Raised when a task is not registered with the queue, or another task is registered under its name."""

    def __init__(self, task_name: str) -> None:
        """
        Describe the unknown task.

        Parameters
        ----------
        task_name : str
            Name of the task.
        """
        super().__init__(f"The task {task_name!r} is not registered with this queue.")
        self.task_name: str = task_name
