import pytest
from pydantic import BaseModel, ConfigDict, Field

from python_queue import (
    JobProgress,
    JsonValue,
    NoneSerializer,
    PydanticSerializer,
    RetryPolicy,
    StandardJsonSerializer,
    Subscription,
)


class Aliased(BaseModel):
    user_id: int = Field(alias="userId")


class Measurement(BaseModel):
    values: dict[str, list[float | None]]


class NamedInfinity(BaseModel):
    model_config = ConfigDict(ser_json_inf_nan="strings")

    value: float
    note: str | None = None


def test_standard_json_round_trips_and_rejects_nan() -> None:
    serializer: StandardJsonSerializer = StandardJsonSerializer()
    value: JsonValue = {"name": "日本", "items": [1, 2.5, None, True]}
    assert serializer.decode(serializer.encode(value)) == value
    with pytest.raises(ValueError):
        _ = serializer.encode(float("nan"))
    with pytest.raises(ValueError):
        _ = serializer.decode("{")
    with pytest.raises(ValueError, match="NaN"):
        _ = serializer.decode("[NaN]")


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


def test_pydantic_serializer_round_trips_aliases() -> None:
    serializer: PydanticSerializer[Aliased] = PydanticSerializer(Aliased)
    value: Aliased = Aliased(userId=1)
    assert serializer.encode(value) == '{"userId":1}'
    assert serializer.decode(serializer.encode(value)) == value


@pytest.mark.parametrize("number", [float("nan"), float("inf"), float("-inf")])
def test_pydantic_serializer_refuses_numbers_json_cannot_express(number: float) -> None:
    with pytest.raises(ValueError, match="NaN"):
        _ = PydanticSerializer(float).encode(number)
    serializer: PydanticSerializer[Measurement] = PydanticSerializer(Measurement)
    with pytest.raises(ValueError, match="NaN"):
        _ = serializer.encode(Measurement(values={"a": [1.0, None], "b": [None, number]}))
    finite: Measurement = Measurement(values={"null": [1.0, None]})
    assert serializer.decode(serializer.encode(finite)) == finite


def test_pydantic_serializer_keeps_infinities_a_model_writes_as_text() -> None:
    serializer: PydanticSerializer[NamedInfinity] = PydanticSerializer(NamedInfinity)
    value: NamedInfinity = NamedInfinity(value=float("inf"))
    assert serializer.decode(serializer.encode(value)) == value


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


def test_retry_policy_reaches_but_never_exceeds_the_limit() -> None:
    policy: RetryPolicy = RetryPolicy(initial_delay_seconds=2, backoff_factor=2, max_delay_seconds=8)
    assert [policy.delay_seconds(count) for count in (1, 2, 3, 4)] == [2, 4, 8, 8]
    assert RetryPolicy(initial_delay_seconds=9, max_delay_seconds=8).delay_seconds(1) == 8
    assert RetryPolicy(max_delay_seconds=0).delay_seconds(1) == 0


def test_subscription_ends_once() -> None:
    ends: list[None] = []
    with Subscription(lambda: ends.append(None)) as subscription:
        assert not subscription.is_closed
    assert subscription.is_closed
    subscription.close()
    assert len(ends) == 1
