import threading
import time
from collections.abc import Callable, Mapping
from types import MappingProxyType

from python_queue import JobContext, RetryPolicy, Serializer, Task
from python_queue.serialization.serializers.pydantic import PydanticSerializer


def wait_until(condition: Callable[[], bool], timeout_seconds: float = 5.0) -> None:
    deadline: float = time.monotonic() + timeout_seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("The condition did not hold in time.")
        time.sleep(0.005)


class StepTask(Task[int, int, int]):
    """Runs ``payload`` steps as they are allowed, emitting the remaining count and keeping it as payload."""

    def __init__(
        self,
        name: str = "steps",
        *,
        resources: Mapping[str, int] = MappingProxyType({}),
        is_cooperative: bool = True,
        is_proceeding: bool = True,
    ) -> None:
        self._name: str = name
        self._resources: Mapping[str, int] = resources
        self._is_cooperative: bool = is_cooperative
        self._permits: threading.Condition = threading.Condition()
        self._allowed_steps: int | None = None if is_proceeding else 0
        self.starts: list[int] = []
        self.active_count: int = 0
        self.max_active_count: int = 0
        self._lock: threading.Lock = threading.Lock()

    @property
    def name(self) -> str:
        return self._name

    def allow(self, steps: int | None) -> None:
        """Let ``steps`` more steps run, or every step when ``None``."""
        with self._permits:
            if steps is None or self._allowed_steps is None:
                self._allowed_steps = None if steps is None else steps
            else:
                self._allowed_steps += steps
            self._permits.notify_all()

    def _take_step(self) -> bool:
        with self._permits:
            if self._allowed_steps is None:
                return True
            if self._allowed_steps == 0:
                _ = self._permits.wait(0.005)
                return False
            self._allowed_steps -= 1
            return True

    @property
    def payload_serializer(self) -> Serializer[int]:
        return PydanticSerializer(int)

    @property
    def result_serializer(self) -> Serializer[int]:
        return PydanticSerializer(int)

    @property
    def resources(self) -> Mapping[str, int]:
        return self._resources

    def run(self, payload: int, context: JobContext[int, int]) -> int:
        with self._lock:
            self.starts.append(payload)
            self.active_count += 1
            self.max_active_count = max(self.max_active_count, self.active_count)
        try:
            return self._steps(payload, context)
        finally:
            with self._lock:
                self.active_count -= 1

    def _steps(self, payload: int, context: JobContext[int, int]) -> int:
        done: int = 0
        for remaining in range(payload, 0, -1):
            while not self._take_step():
                if self._is_cooperative and context.is_stop_requested:
                    return done
            if self._is_cooperative and context.is_stop_requested:
                return done
            context.emit(remaining)
            context.report_progress(done + 1, payload)
            context.replace_payload(remaining - 1)
            done += 1
        return done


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


class CallTask(Task[int, int, None]):
    """Runs a function given by the test."""

    def __init__(
        self,
        name: str,
        function: Callable[[int, JobContext[int, None]], int],
        *,
        resources: Mapping[str, int] = MappingProxyType({}),
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self._name: str = name
        self._function: Callable[[int, JobContext[int, None]], int] = function
        self._resources: Mapping[str, int] = resources
        self._retry_policy: RetryPolicy = retry_policy or RetryPolicy()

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

    def run(self, payload: int, context: JobContext[int, None]) -> int:
        return self._function(payload, context)
