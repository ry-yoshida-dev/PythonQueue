from pydantic import BaseModel


class TaskView(BaseModel):
    """Registered task as sent to clients."""

    name: str
    is_submittable: bool
