import time
from collections.abc import Callable


def wait_until(condition: Callable[[], bool], timeout_seconds: float = 5.0) -> None:
    deadline: float = time.monotonic() + timeout_seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("The condition did not hold in time.")
        time.sleep(0.005)
