"""One-shot legacy Parquet migration into an immutable qdata v1 root.

Legacy partitions carry no provenance: nobody recorded which source supplied
which cell.  Rather than guess, every migrated field is stamped
``UNKNOWN_LEGACY`` so a later run can tell "we know this came from Tushare" apart
from "this predates provenance".
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS, ContractRegistry
from qdata.core.store.parquet import is_valid_parquet_file
from qdata.ingestion import Materializer
from qdata.providers import FieldState, legacy_bindings
from qdata.quality import QualityLedger, contract_gate, dataset_gate

LEGACY_SOURCE_ID = "legacy.parquet.import"


@dataclass
class MigrationReport:
    source_root: str
    destination_root: str
    datasets: dict[str, dict[str, Any]] = field(default_factory=dict)
    quarantine: list[str] = field(default_factory=list)
    snapshot_id: str | None = None
    dry_run: bool = False

    def summary(self) -> dict[str, Any]:
        return {
            "source_root": self.source_root,
            "destination_root": self.destination_root,
            "snapshot_id": self.snapshot_id,
            "dry_run": self.dry_run,
            "datasets": self.datasets,
            "quarantined": len(self.quarantine),
            "quarantine_sample": self.quarantine[:20],
        }


def _dataset_of(path: Path, registry: ContractRegistry) -> str | None:
    """Infer the dataset from a legacy path, preferring explicit markers."""
    for part in path.parts:
        for prefix in ("table=", "dataset="):
            if part.startswith(prefix):
                return part[len(prefix):]
    if registry.get_or_none(path.stem) is not None:
        return path.stem
    # analysis_v2 laid tables out as <root>/<layer>/<table>/<partition>/file.parquet
    for part in reversed(path.parts[:-1]):
        if registry.get_or_none(part) is not None:
            return part
    return None


def _partition_from_path(path: Path, partition_field: str | None) -> str | None:
    """Read a Hive-style partition value when legacy files omit the column.

    The original cache wrote the partition into the directory name for some
    tables (for example ``stock_valuation/date=2026-08-13``), while newer
    exports also include it in the parquet rows.  The directory is the only
    reliable value for the former shape, so use it to restore the canonical
    partition column before contract validation.
    """
    if not partition_field:
        return None
    marker = f"{partition_field}="
    for part in reversed(path.parts[:-1]):
        if part.startswith(marker):
            return part[len(marker):]
    return None


def migrate_legacy(
    source_root: str | Path,
    destination_root: str | Path,
    *,
    contracts: ContractRegistry | None = None,
    publish: bool = True,
    dry_run: bool = False,
    run_id: str = "legacy-import",
) -> MigrationReport:
    source, destination = Path(source_root), Path(destination_root)
    registry = contracts or DEFAULT_CONTRACTS
    report = MigrationReport(str(source), str(destination), dry_run=dry_run)
    if not source.exists():
        raise FileNotFoundError(str(source))

    if dry_run:
        for path in sorted(p for p in source.rglob("*.parquet") if is_valid_parquet_file(p)):
            dataset = _dataset_of(path, registry)
            if dataset is None:
                report.quarantine.append(f"{path}: no matching contract")
                continue
            entry = report.datasets.setdefault(dataset, {"files": 0, "rows": 0, "partitions": 0})
            entry["files"] += 1
        return report

    catalog = Catalog(destination)
    materializer = Materializer(destination, catalog)
    ledger = QualityLedger(catalog)
    with catalog.batch():
        for contract in registry.list():
            catalog.register_contract(contract)
        for binding in legacy_bindings():
            catalog.register_source(binding)

    snapshot_parts: list[dict[str, str]] = []
    for path in sorted(p for p in source.rglob("*.parquet") if is_valid_parquet_file(p)):
        dataset = _dataset_of(path, registry)
        if dataset is None:
            report.quarantine.append(f"{path}: no matching contract")
            continue
        contract = registry.get(dataset)
        try:
            frame = pd.read_parquet(path)
        except (OSError, ValueError) as exc:
            report.quarantine.append(f"{path}: unreadable ({exc})")
            continue

        part_col = contract.partition_spec
        path_partition = _partition_from_path(path, part_col)
        if dataset == "stock_daily" and "adjust" in frame.columns:
            # qdata stores canonical (unadjusted) prices and applies qfq/hfq
            # at read time from adj_factor.  Legacy caches may contain all
            # three physical variants in one partition; retain the canonical
            # none-adjusted rows so they do not become duplicate observations.
            adjust = frame["adjust"].astype("string").str.lower()
            if (adjust == "none").any():
                frame = frame.loc[adjust == "none"].copy()
        if "pub_date" in {f.name for f in contract.fields} and (
            "pub_date" not in frame.columns or frame["pub_date"].isna().all()
        ):
            # Some legacy daily valuation exports have no publication column.
            # Their partition is the observation/fetch date, which is the
            # conservative publication boundary available during migration.
            if "announce_date" in frame.columns and frame["announce_date"].notna().any():
                frame["pub_date"] = frame["announce_date"]
            elif dataset == "stock_valuation" and path_partition:
                frame["pub_date"] = path_partition

        known = [c for c in frame.columns if c in set(contract.field_names)]
        if not known:
            report.quarantine.append(f"{path}: no column matches contract {dataset}")
            continue
        frame = frame[known]
        if path_partition and (
            part_col not in frame.columns or frame[part_col].isna().all()
        ):
            frame[part_col] = path_partition

        if part_col and part_col in frame.columns:
            groups = list(frame.groupby(part_col, dropna=False))
        else:
            groups = [("all", frame)]

        entry = report.datasets.setdefault(dataset, {"files": 0, "rows": 0, "partitions": 0, "rejected": 0})
        entry["files"] += 1
        for value, group in groups:
            if pd.isna(value):
                report.quarantine.append(f"{path}: null partition value")
                continue
            partition = (
                pd.Timestamp(value).strftime("%Y-%m-%d") if hasattr(value, "to_pydatetime") else str(value)
            )
            key = [k for k in contract.storage_key if k in group.columns]
            collapsed: dict[str, int] = {}
            if key:
                extra = int(group.duplicated(key).sum())
                if extra:
                    # Counted before collapsing: a legacy file whose own key is
                    # not unique cannot be silently repaired into a clean one.
                    collapsed[LEGACY_SOURCE_ID] = extra
                group = group.drop_duplicates(key, keep="last")
            required = tuple(f.name for f in contract.fields if f.required)
            gate = contract_gate(
                group,
                required=required,
                primary_key=tuple(key),
                source_duplicates=collapsed,
                table=dataset,
            )
            ledger.record(
                run_id=run_id, dataset=dataset, partition_value=partition, layer="contract",
                status="PASSED" if gate.passed else "FAILED", metrics=dict(gate.metrics),
            )
            shape = dataset_gate(group, partition_field=part_col)
            ledger.record(
                run_id=run_id, dataset=dataset, partition_value=partition, layer="dataset",
                status="PASSED" if shape.passed else "FAILED", metrics=dict(shape.metrics),
            )
            if not gate.passed or not shape.passed:
                # A legacy file that cannot satisfy its own contract is quarantined,
                # not quietly published with the bad rows still in it.
                entry["rejected"] = entry.get("rejected", 0) + 1
                report.quarantine.append(
                    f"{path}:{partition}: {'; '.join(gate.reasons + shape.reasons)}"
                )
                continue

            state = pd.DataFrame(
                {
                    "field": [c for c in group.columns if c not in contract.storage_key],
                    "state": FieldState.UNKNOWN_LEGACY.value,
                    "source_id": LEGACY_SOURCE_ID,
                }
            )
            result = materializer.materialize(
                dataset, partition, group,
                contract_version=contract.version,
                provenance={
                    "source": "legacy",
                    "source_path": str(path),
                    "source_ids": [LEGACY_SOURCE_ID],
                    "provenance_state": FieldState.UNKNOWN_LEGACY.value,
                    "run_id": run_id,
                },
                field_state=state,
            )
            snapshot_parts.append(
                {
                    "dataset": dataset, "partition_value": partition,
                    "version_id": result["version_id"], "path": result["path"],
                }
            )
            entry["rows"] += len(group)
            entry["partitions"] += 1

    catalog.record_run(run_id, "SUCCEEDED" if not report.quarantine else "PARTIAL", {"source": str(source)})
    if snapshot_parts:
        report.snapshot_id = catalog.create_snapshot(
            snapshot_parts,
            metadata={"migration": "legacy", "source_root": str(source), "run_id": run_id},
            publish=publish,
            inherit_from=catalog.current_snapshot(),
        )
    return report


__all__ = ["LEGACY_SOURCE_ID", "MigrationReport", "migrate_legacy"]
