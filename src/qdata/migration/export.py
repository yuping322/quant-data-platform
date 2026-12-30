"""Backward-compatible coarse Parquet lake exporter (``market_data/`` projection).

Exports committed v1/v2 ``CanonicalStore`` snapshots into the coarse yearly
``<dest>/<storage_layer>/<dataset>/<YYYY>.parquet`` (or ``<dest>/meta/<dataset>.parquet``)
layout consumed by downstream read-only lake bridges during migration.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS, ContractRegistry
from qdata.storage import CanonicalStore
from qdata.storage._io import write_text_atomic
from qdata.storage._parquet import write_atomic_parquet

logger = logging.getLogger(__name__)

STATE_FILENAME = ".export_state.json"


@dataclass
class ExportReport:
    qdata_root: str
    destination: str
    snapshot_id: str | None
    exported_shards: int = 0
    skipped_shards: int = 0
    total_rows: int = 0
    datasets: dict[str, dict[str, int]] = field(default_factory=dict)

    def summary(self) -> dict[str, Any]:
        return {
            "qdata_root": self.qdata_root,
            "destination": self.destination,
            "snapshot_id": self.snapshot_id,
            "exported_shards": self.exported_shards,
            "skipped_shards": self.skipped_shards,
            "total_rows": self.total_rows,
            "datasets": self.datasets,
        }


def _shard_bucket(partition_value: str) -> str:
    s = str(partition_value)
    if len(s) >= 4 and s[:4].isdigit():
        return s[:4]
    return "all"


def _version_fingerprint(parts: list[dict[str, Any]]) -> str:
    joined = "v2|" + "|".join(sorted(f"{p['partition_value']}:{p['version_id']}" for p in parts))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def _save_state_atomic(path: Path, state: dict[str, str]) -> None:
    write_text_atomic(path, json.dumps(state, sort_keys=True, indent=2, allow_nan=False) + "\n")


def export_legacy_view(
    qdata_root: str | Path,
    destination: str | Path,
    *,
    datasets: Sequence[str] | None = None,
    snapshot_id: str = "latest",
    incremental: bool = True,
    contracts: ContractRegistry | None = None,
) -> ExportReport:
    """Project a committed v1/v2 snapshot into ``market_data/{layer}/{dataset}/{YYYY}.parquet``."""
    root = Path(qdata_root)
    dest = Path(destination)
    registry = contracts or DEFAULT_CONTRACTS
    catalog = Catalog(root, read_only=True)
    store = CanonicalStore(root, read_only=True)

    sid = catalog.resolve_snapshot(snapshot_id)
    report = ExportReport(str(root), str(dest), sid)
    if not sid:
        return report

    state_path = dest / STATE_FILENAME
    state: dict[str, str] = {}
    if incremental and state_path.is_file():
        try:
            loaded = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                state = {str(k): str(v) for k, v in loaded.items()}
        except (OSError, ValueError) as exc:
            logger.warning("Failed to load export state %s; resetting state: %s", state_path, exc)
            state = {}

    target_datasets = list(datasets) if datasets else catalog.snapshot_datasets(sid)
    new_state = dict(state)

    dest.mkdir(parents=True, exist_ok=True)
    outputs: list[tuple[Path, Path]] = []
    # Complete every source read before installing any replacement.
    with TemporaryDirectory(dir=dest, prefix=".export-") as temp:
        for ds in target_datasets:
            contract = registry.get_or_none(ds)
            if contract is None:
                continue
            parts = catalog.snapshot_partitions(sid, ds)
            if not parts:
                continue
            layer = str(contract.metadata.get("storage_layer") or "daily")
            schema_map = {f.name: f.dtype for f in contract.fields}

            buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
            if not contract.partition_spec or layer == "meta":
                buckets["all"] = parts
            else:
                for p in parts:
                    buckets[_shard_bucket(str(p["partition_value"]))].append(p)

            ds_stats = report.datasets.setdefault(ds, {"exported": 0, "skipped": 0, "rows": 0})
            for shard, shard_parts in sorted(buckets.items()):
                state_key = f"{ds}/{shard}"
                fingerprint = _version_fingerprint(shard_parts)
                if shard == "all" and (layer == "meta" or not contract.partition_spec):
                    target = dest / layer / f"{ds}.parquet"
                elif shard == "all":
                    target = dest / layer / ds / "all.parquet"
                else:
                    target = dest / layer / ds / f"{shard}.parquet"

                for part in shard_parts:
                    store.verify(part["path"])
                if incremental and state.get(state_key) == fingerprint and target.is_file():
                    report.skipped_shards += 1
                    ds_stats["skipped"] += 1
                    continue

                read = store.read_paths([p["path"] for p in shard_parts])
                if read.missing:
                    raise ValueError(
                        f"Incomplete export for {ds}/{shard}: {len(read.missing)} unreadable parts"
                    )
                frame = read.frame
                if frame.empty:
                    raise ValueError(f"Empty export for {ds}/{shard}")
                key = [k for k in contract.storage_key if k in frame.columns]
                if key:
                    frame = frame.drop_duplicates(subset=key, keep="last").reset_index(drop=True)
                if contract.partition_spec and contract.partition_spec in frame.columns:
                    sort_cols = [
                        c for c in (contract.partition_spec, *contract.primary_key) if c in frame.columns
                    ]
                    sort_cols = list(dict.fromkeys(sort_cols))
                    if sort_cols:
                        frame = frame.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)
                # Strip empty-only columns normalization issues safely via write_atomic_parquet
                staged = Path(temp) / target.relative_to(dest)
                staged.parent.mkdir(parents=True, exist_ok=True)
                write_atomic_parquet(frame, staged, schema=schema_map, compression="zstd")
                outputs.append((staged, target))
                new_state[state_key] = fingerprint
                report.exported_shards += 1
                report.total_rows += len(frame)
                ds_stats["exported"] += 1
                ds_stats["rows"] += len(frame)

        for staged, target in outputs:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(staged, target)

    if report.exported_shards > 0 or not state_path.exists():
        dest.mkdir(parents=True, exist_ok=True)
        _save_state_atomic(state_path, new_state)
    return report


__all__ = ["STATE_FILENAME", "ExportReport", "export_legacy_view"]
