import pytest

from python_queue import JobProgress, JsonValue, NoneSerializer, RetryPolicy, StandardJsonSerializer
from python_queue.serialization.serializers.pydantic import PydanticSerializer


def test_standard_json_round_trips_and_rejects_nan() -> None:
    serializer: StandardJsonSerializer = StandardJsonSerializer()
    value: JsonValue = {"name": "日本", "items": [1, 2.5, None, True]}
    assert serializer.decode(serializer.encode(value)) == value
    with pytest.raises(ValueError):
        _ = serializer.encode(float("nan"))
    with pytest.raises(ValueError):
        _ = serializer.decode("{")


def test_none_serializer_accepts_only_null() -> None:
    serializer: NoneSerializer = NoneSerializer()
    assert serializer.encode(None) == "null"
    serializer.decode(" null ")
    with pytest.raises(ValueError):
        serializer.decode("1")


def test_pydantic_serializer_validates() -> None:
    serializer: PydanticSerializer[list[int]] = PydanticSerializer(list[int])
    assert serializer.decode(serializer.encode([1, 2])) == [1, 2]
    with pytest.raises(ValueError):
        _ = serializer.decode('["a"]')


def test_retry_policy_backs_off_up_to_a_limit() -> None:
    policy: RetryPolicy = RetryPolicy(max_attempts=4, initial_delay_seconds=1, backoff_factor=3, max_delay_seconds=5)
    assert [policy.delay_seconds(count) for count in (1, 2, 3)] == [1, 3, 5]
    assert RetryPolicy(max_attempts=5_000).delay_seconds(4_000) == 300
    assert RetryPolicy(initial_delay_seconds=0).delay_seconds(4_000) == 0
    assert RetryPolicy(initial_delay_seconds=2, backoff_factor=1).delay_seconds(4_000) == 2
    assert policy.is_retrying(ValueError(), 3)
    assert not policy.is_retrying(ValueError(), 4)
    with pytest.raises(ValueError):
        _ = RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError):
        _ = RetryPolicy(max_delay_seconds=float("inf"))


def test_progress_validates_and_gives_a_fraction() -> None:
    assert JobProgress(completed=1, total=4).fraction == 0.25
    assert JobProgress(completed=0, total=0).fraction == 1.0
    assert JobProgress(completed=3).fraction is None
    with pytest.raises(ValueError):
        _ = JobProgress(completed=5, total=4)
