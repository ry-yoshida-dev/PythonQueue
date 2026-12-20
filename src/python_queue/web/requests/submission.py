from pydantic import BaseModel, Field, JsonValue, field_validator

from ...jobs import MAX_DELAY_SECONDS, MAX_PRIORITY, MIN_PRIORITY, to_storable


class SubmissionRequest(BaseModel):
    """Job a client asks to queue."""

    task_name: str
    payload: JsonValue
    priority: int = Field(default=0, ge=MIN_PRIORITY, le=MAX_PRIORITY)
    label: str = Field(default="", max_length=1000)
    is_preemptible: bool = False
    delay_seconds: float = Field(default=0.0, ge=0.0, le=MAX_DELAY_SECONDS)

    @field_validator("task_name", "label", mode="before")
    @classmethod
    def _escape(cls, value: object) -> object:
        # Pydantic would refuse lone surrogates, but FastAPI then fails to write them into its own error response.
        return to_storable(value) if isinstance(value, str) else value
