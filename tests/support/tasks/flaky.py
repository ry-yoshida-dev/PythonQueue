from python_queue import JobContext, PydanticSerializer, RetryPolicy, Serializer, Task


class FlakyTask(Task[int, str, None]):
    """Fails until it has run ``payload`` times."""

    def __init__(self, retry_policy: RetryPolicy, error_type: type[Exception] = ConnectionError) -> None:
        self._retry_policy: RetryPolicy = retry_policy
        self._error_type: type[Exception] = error_type
        self.attempts: list[int] = []

    @property
    def name(self) -> str:
        return "flaky"

    @property
    def payload_serializer(self) -> Serializer[int]:
        return PydanticSerializer(int)

    @property
    def result_serializer(self) -> Serializer[str]:
        return PydanticSerializer(str)

    @property
    def retry_policy(self) -> RetryPolicy:
        return self._retry_policy

    def run(self, payload: int, context: JobContext[int, None]) -> str:
        self.attempts.append(context.attempt_number)
        if context.attempt_number < payload:
            raise self._error_type(f"attempt {context.attempt_number}")
        return f"done after {context.attempt_number}"
