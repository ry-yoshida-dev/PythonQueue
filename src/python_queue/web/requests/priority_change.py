from pydantic import BaseModel, Field

from ...jobs import MAX_PRIORITY, MIN_PRIORITY


class PriorityChange(BaseModel):
    """New priority a client gives a job."""

    priority: int = Field(ge=MIN_PRIORITY, le=MAX_PRIORITY)
