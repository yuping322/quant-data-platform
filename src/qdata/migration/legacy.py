"""One-shot legacy Parquet migration into an immutable qdata v1 root."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from qdata.catalog import Catalog
from qdata.contracts import ContractRegistry, DEFAULT_CONTRACTS
from qdata.ingestion import Materializer


@dataclass
class MigrationReport:
    source_root: str
    destination_root: str
    datasets: dict[str, dict[str, Any]] = field(default_factory=dict)
    quarantine: list[str] = field(default_factory=list)


def migrate_legacy(source_root: str | Path, destination_root: str | Path, *, contracts: ContractRegistry | None = None) -> MigrationReport:
    source, destination = Path(source_root), Path(destination_root)
    registry = contracts or DEFAULT_CONTRACTS
    catalog = Catalog(destination)
    materializer = Materializer(destination, catalog)
    for contract in registry.list():
        catalog.register_contract(contract)
    from qdata.providers import legacy_bindings
    for binding in legacy_bindings():
        catalog.register_source(binding)
    report = MigrationReport(str(source), str(destination))
    snapshot_parts: list[dict[str, str]] = []
    for path in source.rglob("*.parquet"):
        dataset = next((part.split("=", 1)[1] for part in path.parts if part.startswith("table=") or part.startswith("dataset=")), path.stem)
        if registry.get_or_none(dataset) is None:
            report.quarantine.append(str(path)); continue
        try:
            frame = pd.read_parquet(path)
            contract = registry.get(dataset)
            part_col = contract.partition_spec
            groups = frame.groupby(part_col, dropna=False) if part_col and part_col in frame.columns else [("all", frame)]
            count = 0; partition_count = 0
            for value, group in groups:
                if pd.isna(value):
                    report.quarantine.append(f"{path}:null partition"); continue
                value = pd.Timestamp(value).strftime("%Y-%m-%d") if hasattr(value, "to_pydatetime") else str(value)
                field_state = pd.DataFrame({"field": list(group.columns), "state": ["UNKNOWN_LEGACY"] * len(group.columns)})
                result = materializer.materialize(dataset, value, group, contract_version=contract.version, raw_hashes=(), provenance={"source": "legacy", "source_path": str(path), "provenance_state": "UNKNOWN_LEGACY"})
                snapshot_parts.append({"dataset": dataset, "partition_value": value, "version_id": result["version_id"], "path": result["path"]})
                count += len(group); partition_count += 1
            report.datasets.setdefault(dataset, {"files": 0, "rows": 0, "partitions": 0})
            report.datasets[dataset]["files"] += 1; report.datasets[dataset]["rows"] += count; report.datasets[dataset]["partitions"] += partition_count
        except Exception as exc:
            report.quarantine.append(f"{path}: {exc}")
    if snapshot_parts:
        sid = catalog.create_snapshot(snapshot_parts, metadata={"migration": "legacy", "source_root": str(source)})
        report.datasets["_snapshot"] = {"snapshot_id": sid}
    return report


__all__ = ["MigrationReport", "migrate_legacy"]
