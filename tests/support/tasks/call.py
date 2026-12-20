from collections.abc import Callable, Mapping
from types import MappingProxyType

from python_queue import JobContext, PydanticSerializer, RetryPolicy, Serializer, Task


class CallTask(Task[int, int, None]):
    """Runs a function given by the test."""

    def __init__(
        self,
        name: str,
        function: Callable[[int, JobContext[int, None]], int],
        *,
        resources: Mapping[str, int] = MappingProxyType({}),
        retry_policy: RetryPolicy | None = None,
        time_limit_seconds: float | None = None,
    ) -> None:
        self._name: str = name
        self._function: Callable[[int, JobContext[int, None]], int] = function
        self._resources: Mapping[str, int] = resources
        self._retry_policy: RetryPolicy = retry_policy or RetryPolicy()
        self._time_limit_seconds: float | None = time_limit_seconds

    @property
    def name(self) -> str:
        return self._name

    @property
    def payload_serializer(self) -> Serializer[int]:
        return PydanticSerializer(int)

    @property
    def result_serializer(self) -> Serializer[int]:
        return PydanticSerializer(int)

    @property
    def resources(self) -> Mapping[str, int]:
        return self._resources

    @property
    def retry_policy(self) -> RetryPolicy:
        return self._retry_policy

    @property
    def time_limit_seconds(self) -> float | None:
        return self._time_limit_seconds

    def run(self, payload: int, context: JobContext[int, None]) -> int:
        return self._function(payload, context)
