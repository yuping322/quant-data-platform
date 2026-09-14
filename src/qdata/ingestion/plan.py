from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class IngestionStatus(str, Enum):
    PLANNED = "PLANNED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


@dataclass(frozen=True)
class IngestionTask:
    task_id: str
    dataset: str
    partition_value: str | None = None
    source_ids: tuple[str, ...] = ()
    checkpoint: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IngestionPlan:
    run_id: str
    tasks: tuple[IngestionTask, ...]
    metadata: dict[str, Any] = field(default_factory=dict)


__all__ = ["IngestionPlan", "IngestionStatus", "IngestionTask"]
