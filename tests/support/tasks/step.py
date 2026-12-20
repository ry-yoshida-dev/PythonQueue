import threading
from collections.abc import Mapping
from types import MappingProxyType

from python_queue import JobContext, PydanticSerializer, Serializer, Task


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
