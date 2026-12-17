from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import uuid4


@dataclass(slots=True)
class Task:
    name: str
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    priority: int = 5
    max_retries: int = 0
    id: str = field(default_factory=lambda: str(uuid4()), init=False)
    status: Literal[
        "SKIPPED", "PENDING", "PUBLISHED", "RUNNING", "SUCCESS", "FAILED", "CANCELLED"
    ] = field(default="PENDING", init=False)
    result: Any = field(default=None, init=False)
    error: str | None = field(default=None, init=False)
