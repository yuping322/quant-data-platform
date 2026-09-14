from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class PartitionVersion:
    version_id: str
    dataset: str
    partition_value: str
    path: str
    checksum: str
    materialization_id: str
    contract_version: str


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: str
    created_at: datetime | None = None
    status: str = "COMMITTED"
    metadata: dict[str, Any] = field(default_factory=dict)


__all__ = ["PartitionVersion", "Snapshot"]
