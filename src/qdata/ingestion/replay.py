"""Replay complete verified partitions from an immutable local qdata snapshot."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from qdata.catalog import Catalog
from qdata.providers import ProviderBinding, ProviderRequest, ProviderResponse
from qdata.storage import CanonicalStore

from .plan import IngestionPlan, IngestionTask
from .service import IngestionService


class SnapshotProvider:
    def __init__(self, root: Path, datasets: list[str]):
        catalog = Catalog(root, read_only=True)
        self.store = CanonicalStore(root, read_only=True)
        self.snapshot = catalog.current_snapshot()
        if not self.snapshot:
            raise ValueError("Source has no committed snapshot")
        self.parts: dict[tuple[str, str], dict[str, Any]] = {}
        for item in catalog.snapshot_partitions(self.snapshot):
            name = item["dataset"]
            if name not in datasets:
                continue
            key = (name, str(item["partition_value"]))
            if key in self.parts or not Path(item["path"]).resolve().is_relative_to(root.resolve()):
                raise ValueError(f"Invalid source partition {key}")
            self.parts[key] = item
        missing = set(datasets) - {name for name, _ in self.parts}
        if missing:
            raise ValueError(f"Source snapshot lacks {sorted(missing)}")

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return tuple(
            ProviderBinding(f"snapshot.{name}", "snapshot", self.snapshot, name, name)
            for name in sorted({name for name, _ in self.parts})
        )

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        item = self.parts[request.dataset, request.parameters["partition_value"]]
        path = Path(item["path"])
        self.store.verify(path)
        digest = (path / "_COMMITTED").read_text().strip()
        if item["version_id"] != "v_" + digest[:24]:
            raise ValueError("Snapshot version does not match partition checksum")
        result = self.store.read_paths([str(path)])
        if result.missing:
            raise ValueError("Unreadable source partition")
        return ProviderResponse(data=result.frame)

    def plan(self, service: IngestionService) -> IngestionPlan:
        bindings = self.capabilities()
        for binding in bindings:
            service.contracts.get(binding.dataset)
            service.providers.register(binding.source_id, self)
        service.register_bindings(bindings)
        run = f"replay_{uuid.uuid4().hex}"
        tasks = tuple(
            IngestionTask(
                f"{run}:{name}:{key}", name, key, (f"snapshot.{name}",), {"source_snapshot": self.snapshot}
            )
            for name, key in self.parts
        )
        return IngestionPlan(run, tasks, {"source_snapshot": self.snapshot})
