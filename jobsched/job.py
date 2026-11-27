"""Data types shared by the scheduler, the workers and the status view."""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Callable


class Status(str, enum.Enum):
    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    RETRY_WAIT = "retry_wait"
    SUCCESS = "success"
    FAILED = "failed"
    UPSTREAM_FAILED = "upstream_failed"


TERMINAL = frozenset({Status.SUCCESS, Status.FAILED, Status.UPSTREAM_FAILED})


@dataclass
class Job:
    """One unit of work in the DAG.

    retries is the number of extra attempts after the first one, so a job
    runs at most retries + 1 times. timeout is in seconds per attempt.
    When pass_upstream is True the function receives a keyword argument
    named upstream that maps each dependency id to its return value.
    """

    id: str
    fn: Callable[..., Any]
    args: tuple = ()
    kwargs: dict = field(default_factory=dict)
    deps: tuple[str, ...] = ()
    priority: int = 0
    retries: int = 0
    timeout: float | None = None
    pass_upstream: bool = False

    def __post_init__(self) -> None:
        self.deps = tuple(self.deps)
        self.args = tuple(self.args)
        if self.retries < 0:
            raise ValueError(f"job {self.id!r}: retries must be >= 0")
        if self.timeout is not None and self.timeout <= 0:
            raise ValueError(f"job {self.id!r}: timeout must be > 0")


@dataclass
class Attempt:
    number: int
    worker_pid: int
    started: float
    ended: float | None = None
    outcome: str = "running"
    error: str | None = None
    wall_s: float | None = None
    cpu_s: float | None = None
    peak_mem_bytes: int | None = None


@dataclass
class JobRecord:
    job_id: str
    priority: int
    deps: tuple[str, ...]
    status: Status = Status.PENDING
    attempts: list[Attempt] = field(default_factory=list)
    result: Any = None
    error: str | None = None
    next_retry_at: float | None = None

    @property
    def last(self) -> Attempt | None:
        return self.attempts[-1] if self.attempts else None

    @property
    def wall_s(self) -> float | None:
        a = self.last
        return a.wall_s if a else None

    @property
    def cpu_s(self) -> float | None:
        a = self.last
        return a.cpu_s if a else None

    @property
    def peak_mem_bytes(self) -> int | None:
        a = self.last
        return a.peak_mem_bytes if a else None
