"""Legacy Parquet migration into an immutable, portable qdata canonical root.

Legacy partitions carry no provenance: nobody recorded which source supplied
which cell.  Rather than guess, every migrated field is stamped
``UNKNOWN_LEGACY`` so a later run can tell "we know this came from Tushare" apart
from "this predates provenance".
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import pandas as pd

from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS, ContractRegistry
from qdata.ingestion import Materializer
from qdata.providers import FieldState, default_bindings
from qdata.quality import QualityLedger, contract_gate, dataset_gate
from qdata.storage._io import write_text_atomic
from qdata.storage._parquet import is_valid_parquet_file
from qdata.time_utils import parse_iso_date_series

logger = logging.getLogger(__name__)

LEGACY_SOURCE_ID = "legacy.parquet.import"
MIGRATION_STATE_FILENAME = ".migration_state.json"


@dataclass
class MigrationReport:
    source_root: str
    destination_root: str
    datasets: dict[str, dict[str, Any]] = field(default_factory=dict)
    quarantine: list[str] = field(default_factory=list)
    snapshot_id: str | None = None
    dry_run: bool = False
    skipped_files: int = 0

    def summary(self) -> dict[str, Any]:
        return {
            "source_root": self.source_root,
            "destination_root": self.destination_root,
            "snapshot_id": self.snapshot_id,
            "dry_run": self.dry_run,
            "datasets": self.datasets,
            "skipped_files": self.skipped_files,
            "quarantined": len(self.quarantine),
            "quarantine_sample": self.quarantine[:20],
        }


def _dataset_of(path: Path, registry: ContractRegistry) -> str | None:
    """Infer the dataset from a legacy path, preferring explicit markers."""
    for part in path.parts:
        for prefix in ("table=", "dataset="):
            if part.startswith(prefix):
                return part[len(prefix) :]
    if registry.get_or_none(path.stem) is not None:
        return path.stem
    # Legacy layout: <root>/<layer>/<table>/<partition>/file.parquet
    for part in reversed(path.parts[:-1]):
        if registry.get_or_none(part) is not None:
            return part
    return None


def _partition_from_path(path: Path, partition_field: str | None) -> str | None:
    """Read a Hive-style partition value when legacy files omit the column."""
    if not partition_field:
        return None
    marker = f"{partition_field}="
    for part in reversed(path.parts[:-1]):
        if part.startswith(marker):
            return part[len(marker) :]
    return None


def _bucket_partition(value: str, granularity: str) -> str:
    if granularity == "year" and len(value) >= 4 and value[:4].isdigit():
        return value[:4]
    if granularity == "month" and len(value) >= 7 and value[:4].isdigit():
        return value[:7]
    return value


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _save_state_atomic(path: Path, state: dict[str, str]) -> None:
    write_text_atomic(path, json.dumps(state, sort_keys=True, indent=2, allow_nan=False) + "\n")


def migrate_legacy(
    source_root: str | Path,
    destination_root: str | Path,
    *,
    contracts: ContractRegistry | None = None,
    publish: bool = True,
    dry_run: bool = False,
    run_id: str = "legacy-import",
    granularity: Literal["day", "month", "year"] = "day",
    incremental: bool = False,
) -> MigrationReport:
    source, destination = Path(source_root), Path(destination_root)
    registry = contracts or DEFAULT_CONTRACTS
    report = MigrationReport(str(source), str(destination), dry_run=dry_run)
    if not source.exists():
        raise FileNotFoundError(str(source))

    files = sorted(
        p
        for p in source.rglob("*.parquet")
        if not any(part.startswith(".") or part.startswith("_") for part in p.relative_to(source).parts)
        and is_valid_parquet_file(p)
    )

    if dry_run:
        for path in files:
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
        for binding in default_bindings():
            catalog.register_source(binding)

    state_path = destination / "catalog" / MIGRATION_STATE_FILENAME
    prev_state: dict[str, str] = {}
    baseline = catalog.current_snapshot()
    previous = {
        (part["dataset"], part["partition_value"]): part["path"]
        for part in (catalog.snapshot_partitions(baseline) if incremental and baseline else [])
    }
    if previous and state_path.is_file():
        try:
            loaded = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                prev_state = {str(k): str(v) for k, v in loaded.items()}
        except (OSError, ValueError) as exc:
            logger.warning("Failed to load migration state %s; resetting state: %s", state_path, exc)
            prev_state = {}
    new_state = dict(prev_state)

    # For coarse granularity, accumulate frames per (dataset, bucket) so multiple
    # files belonging to the same year/month coalesce into one immutable version.
    bucket_frames: dict[tuple[str, str], list[tuple[Path, pd.DataFrame]]] = {}
    candidate_hashes: dict[Path, tuple[str, str]] = {}
    rejected_paths: set[Path] = set()
    snapshot_parts: list[dict[str, str]] = []

    for path in files:
        dataset = _dataset_of(path, registry)
        if dataset is None:
            report.quarantine.append(f"{path}: no matching contract")
            continue
        rel_key = path.relative_to(source).as_posix()
        file_hash = _file_sha256(path) if incremental else ""
        if incremental and prev_state.get(rel_key) == file_hash:
            report.skipped_files += 1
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
            adjust = frame["adjust"].astype("string").str.lower()
            if (adjust == "none").any():
                frame = frame.loc[adjust == "none"].copy()
        if "pub_date" in {f.name for f in contract.fields} and (
            "pub_date" not in frame.columns or frame["pub_date"].isna().all()
        ):
            if "announce_date" in frame.columns and frame["announce_date"].notna().any():
                frame["pub_date"] = frame["announce_date"]
            elif dataset == "stock_valuation" and path_partition:
                frame["pub_date"] = path_partition

        for field_spec in contract.fields:
            for alias in field_spec.aliases:
                if alias in frame and field_spec.name not in frame:
                    frame = frame.rename(columns={alias: field_spec.name})
        known = [c for c in frame.columns if c in set(contract.field_names)]
        if not known:
            report.quarantine.append(f"{path}: no column matches contract {dataset}")
            continue
        frame = frame[known].copy()
        if path_partition and (
            part_col not in frame.columns or frame[part_col].isna().all()
        ):
            frame[part_col] = path_partition

        for name in contract.storage_key:
            spec = contract.field(name)
            if spec and spec.dtype == "date" and name in frame:
                frame[name] = parse_iso_date_series(frame[name], errors="raise")
        nullable = contract.metadata.get("nullable_pk_cols", ())
        if part_col and part_col in frame.columns and part_col not in nullable:
            groups = list(frame.groupby(part_col, dropna=False))
        else:
            groups = [("all", frame)]

        entry = report.datasets.setdefault(dataset, {"files": 0, "rows": 0, "partitions": 0, "rejected": 0})
        entry["files"] += 1
        for value, group in groups:
            if pd.isna(value):
                report.quarantine.append(f"{path}: null partition value")
                rejected_paths.add(path)
                continue
            day_str = (
                pd.Timestamp(value).strftime("%Y-%m-%d") if hasattr(value, "to_pydatetime") else str(value)
            )
            partition = (
                _bucket_partition(day_str, granularity)
                if part_col and day_str != "all"
                else day_str
            )
            bucket_frames.setdefault((dataset, partition), []).append((path, group))
        if incremental:
            candidate_hashes[path] = (rel_key, file_hash)

    for (dataset, partition), pieces in sorted(bucket_frames.items()):
        contract = registry.get(dataset)
        part_col = contract.partition_spec
        entry = report.datasets.setdefault(dataset, {"files": 0, "rows": 0, "partitions": 0, "rejected": 0})
        first_path = pieces[0][0]
        group = pd.concat([g for _, g in pieces], ignore_index=True)

        key = list(contract.storage_key)
        nullable = contract.metadata.get("nullable_pk_cols", ())
        collapsed: dict[str, int] = {}
        if key and set(key) <= set(group):
            extra = int(group.duplicated(key).sum())
            if extra:
                collapsed[LEGACY_SOURCE_ID] = extra
            group = group.drop_duplicates(key, keep="last")
        required = tuple(f.name for f in contract.fields if f.required)
        gate = contract_gate(
            group,
            required=required,
            primary_key=tuple(key),
            nullable_pk_cols=nullable,
            source_duplicates=collapsed,
            table=dataset,
        )
        ledger.record(
            run_id=run_id,
            dataset=dataset,
            partition_value=partition,
            layer="contract",
            status="PASSED" if gate.passed else "FAILED",
            metrics=dict(gate.metrics),
        )
        shape = dataset_gate(group, partition_field=part_col, allow_null_partition=part_col in nullable)
        ledger.record(
            run_id=run_id,
            dataset=dataset,
            partition_value=partition,
            layer="dataset",
            status="PASSED" if shape.passed else "FAILED",
            metrics=dict(shape.metrics),
        )
        if not gate.passed or not shape.passed:
            entry["rejected"] = entry.get("rejected", 0) + 1
            for src_path, _ in pieces:
                rejected_paths.add(src_path)
            report.quarantine.append(
                f"{first_path}:{partition}: {'; '.join(gate.reasons + shape.reasons)}"
            )
            continue

        prior = previous.get((dataset, partition))
        if prior:
            # Validate incoming rows before upsert. Only matching storage keys
            # may supersede old observations. Keep separate disclosure dates.
            materializer.store.verify(prior)
            read = materializer.store.read_paths([prior])
            if read.missing or not set(key) <= set(read.frame):
                raise ValueError(f"Cannot merge incomplete baseline {dataset}/{partition}")
            old = read.frame
            for name in key:
                spec = contract.field(name)
                if spec and spec.dtype == "date":
                    old[name] = parse_iso_date_series(old[name], errors="raise")
            if old.duplicated(key).any():
                raise ValueError(f"Ambiguous baseline keys in {dataset}/{partition}")
            index = pd.MultiIndex.from_frame(old[key])
            delta = pd.MultiIndex.from_frame(group[key])
            # A partial-column correction must not erase unrelated fields.
            for col in old.columns.difference(group.columns):
                group[col] = pd.Series(old[col].array, index=index).reindex(delta).array
            group = pd.concat([old.loc[~index.isin(delta)], group], ignore_index=True)

        state = pd.DataFrame(
            {
                "field": [c for c in group.columns if c not in contract.storage_key],
                "state": FieldState.UNKNOWN_LEGACY.value,
                "source_id": LEGACY_SOURCE_ID,
            }
        )
        result = materializer.materialize(
            dataset,
            partition,
            group,
            contract_version=contract.version,
            provenance={
                "source": "legacy",
                "source_path": str(first_path),
                "source_ids": [LEGACY_SOURCE_ID],
                "provenance_state": FieldState.UNKNOWN_LEGACY.value,
                "run_id": run_id,
            },
            field_state=state,
        )
        snapshot_parts.append(
            {
                "dataset": dataset,
                "partition_value": partition,
                "version_id": result["version_id"],
                "path": result["path"],
            }
        )
        entry["rows"] += len(group)
        entry["partitions"] += 1

    catalog.record_run(run_id, "SUCCEEDED" if not report.quarantine else "PARTIAL", {"source": str(source)})
    if snapshot_parts:
        report.snapshot_id = catalog.create_snapshot(
            snapshot_parts,
            metadata={
                "migration": "legacy",
                "source_root": str(source),
                "run_id": run_id,
                "granularity": granularity,
            },
            publish=publish,
            inherit_from=baseline,
            expected_current=baseline,
        )
    if incremental and publish:
        for src_path, (rel_key, file_hash) in candidate_hashes.items():
            if src_path not in rejected_paths:
                new_state[rel_key] = file_hash
        _save_state_atomic(state_path, new_state)
    return report


__all__ = ["LEGACY_SOURCE_ID", "MIGRATION_STATE_FILENAME", "MigrationReport", "migrate_legacy"]
