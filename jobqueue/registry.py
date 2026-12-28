"""How applications declare the code that runs their jobs."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


class PermanentError(Exception):
    """Raise from a handler when retrying cannot help: straight to the DLQ."""


@dataclass(frozen=True)
class Job:
    id: int
    type: str
    payload: Any
    attempt: int  # 1 on the first try.
    max_attempts: int
    timeout_s: float


class Registry:
    def __init__(self) -> None:
        self.handlers: dict[str, Callable[[Job], Any]] = {}

    def job(self, name: str):
        """Register a handler, sync or async. Jobs can run more than once, so
        handlers must be idempotent; `job.id` is a stable key for that."""

        def register(fn):
            if name in self.handlers:
                raise ValueError(f"duplicate handler for {name!r}")
            self.handlers[name] = fn
            return fn

        return register
