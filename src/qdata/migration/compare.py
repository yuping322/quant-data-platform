"""Double-run comparison between the legacy store and a qdata snapshot.

Switching readers over is only defensible with a per-field diff in hand.  This
produces one: same primary keys, same dtypes, same values within tolerance, and
an explicit list of rows that exist on one side only.
"""
from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from qdata.api import DataQuery, open_client
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_iso_date_series

logger = logging.getLogger(__name__)

# Columns that describe how a row was produced rather than what it says.
_NON_COMPARABLE = {"_source"}


@dataclass
class DatasetDiff:
    dataset: str
    legacy_rows: int = 0
    qdata_rows: int = 0
    common_rows: int = 0
    only_in_legacy: int = 0
    only_in_qdata: int = 0
    field_mismatches: dict[str, int] = field(default_factory=dict)
    dtype_mismatches: dict[str, str] = field(default_factory=dict)
    missing_columns: list[str] = field(default_factory=list)
    sample: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None

    @property
    def matched(self) -> bool:
        return (
            self.error is None
            and not self.only_in_legacy
            and not self.only_in_qdata
            and not self.field_mismatches
            and not self.missing_columns
        )


@dataclass
class CompareReport:
    legacy_root: str
    qdata_root: str
    snapshot_id: str | None
    tolerance: float
    diffs: list[DatasetDiff] = field(default_factory=list)

    @property
    def matched(self) -> bool:
        return all(d.matched for d in self.diffs) and bool(self.diffs)

    def summary(self) -> dict[str, Any]:
        return {
            "legacy_root": self.legacy_root,
            "qdata_root": self.qdata_root,
            "snapshot_id": self.snapshot_id,
            "tolerance": self.tolerance,
            "matched": self.matched,
            "datasets": [
                {
                    "dataset": d.dataset,
                    "matched": d.matched,
                    "legacy_rows": d.legacy_rows,
                    "qdata_rows": d.qdata_rows,
                    "common_rows": d.common_rows,
                    "only_in_legacy": d.only_in_legacy,
                    "only_in_qdata": d.only_in_qdata,
                    "field_mismatches": d.field_mismatches,
                    "dtype_mismatches": d.dtype_mismatches,
                    "missing_columns": d.missing_columns,
                    "sample": d.sample[:5],
                    "error": d.error,
                }
                for d in self.diffs
            ],
        }


def read_legacy(legacy_root: str | Path, dataset: str) -> pd.DataFrame:
    """Read a dataset out of the legacy parquet tree without the legacy code."""
    root = Path(legacy_root)
    candidates = sorted(
        p for p in root.rglob("*.parquet")
        if (p.stem == dataset or dataset in p.relative_to(root).parts[:-1])
        and not any(x.startswith((".", "_")) for x in p.relative_to(root).parts)
    )
    frames = []
    for path in candidates:
        try:
            frames.append(pd.read_parquet(path))
        except (OSError, ValueError) as exc:
            logger.warning("Skipping unreadable legacy parquet %s: %s", path, exc)
            continue
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def compare_frames(
    legacy: pd.DataFrame, current: pd.DataFrame, primary_key: Sequence[str], *, tolerance: float
) -> DatasetDiff:
    diff = DatasetDiff(dataset="", legacy_rows=len(legacy), qdata_rows=len(current))
    keys = [k for k in primary_key if k in legacy.columns and k in current.columns]
    if not keys or len(keys) != len(primary_key):
        diff.error = f"primary key {list(primary_key)} not present on both sides"
        return diff

    left = _normalize(legacy, keys)
    right = _normalize(current, keys)
    diff.missing_columns = sorted(
        set(left.columns) - set(right.columns) - _NON_COMPARABLE - set(keys)
    )

    merged = left.merge(right, on=keys, how="outer", suffixes=("__legacy", "__qdata"), indicator=True)
    diff.only_in_legacy = int((merged["_merge"] == "left_only").sum())
    diff.only_in_qdata = int((merged["_merge"] == "right_only").sum())
    both = merged.loc[merged["_merge"] == "both"]
    diff.common_rows = len(both)

    shared = [
        c for c in left.columns
        if c not in keys and c not in _NON_COMPARABLE and c in right.columns
    ]
    samples: list[dict[str, Any]] = []
    for col in shared:
        lhs, rhs = both[f"{col}__legacy"], both[f"{col}__qdata"]
        if str(lhs.dtype) != str(rhs.dtype):
            diff.dtype_mismatches[col] = f"legacy={lhs.dtype} qdata={rhs.dtype}"
        bad = _mismatch(lhs, rhs, tolerance)
        count = int(bad.sum())
        if count:
            diff.field_mismatches[col] = count
            worst = both.loc[bad, [*keys, f"{col}__legacy", f"{col}__qdata"]].head(3)
            for record in worst.to_dict("records"):
                samples.append({"field": col, **record})
    diff.sample = samples
    return diff


def _normalize(frame: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    out = frame.copy()
    for key in keys:
        if "date" in key:
            out[key] = parse_iso_date_series(out[key])
        else:
            out[key] = out[key].map(lambda v: None if pd.isna(v) else str(v))
    return out.drop_duplicates(keys, keep="last")


def _mismatch(lhs: pd.Series, rhs: pd.Series, tolerance: float) -> pd.Series:
    both_null = lhs.isna() & rhs.isna()
    one_null = lhs.isna() ^ rhs.isna()
    if pd.api.types.is_numeric_dtype(lhs) and pd.api.types.is_numeric_dtype(rhs):
        a = pd.to_numeric(lhs, errors="coerce").to_numpy(dtype=float)
        b = pd.to_numeric(rhs, errors="coerce").to_numpy(dtype=float)
        both_finite = np.isfinite(a) & np.isfinite(b)
        diff_arr = np.zeros(len(a), dtype=bool)
        if both_finite.any():
            af = a[both_finite]
            bf = b[both_finite]
            scale = np.maximum(np.abs(af), np.abs(bf))
            scale = np.where(scale == 0.0, 1.0, scale)
            diff_arr[both_finite] = (np.abs(af - bf) / scale) > tolerance
        non_finite = ~both_finite
        if non_finite.any():
            diff_arr[non_finite] = a[non_finite] != b[non_finite]
        differs = pd.Series(diff_arr, index=lhs.index)
    else:
        differs = lhs.astype(str) != rhs.astype(str)
    return (differs & ~both_null & ~one_null) | one_null


def compare_legacy(
    *,
    legacy_root: str | Path,
    qdata_root: str | Path,
    datasets: Sequence[str] | None = None,
    snapshot_id: str = "latest",
    tolerance: float = 1e-9,
) -> CompareReport:
    catalog = Catalog(qdata_root, read_only=True)
    resolved = catalog.resolve_snapshot(snapshot_id)
    client = open_client(qdata_root, snapshot=resolved or snapshot_id)
    names = list(datasets) if datasets else (catalog.snapshot_datasets(resolved) if resolved else [])
    report = CompareReport(str(legacy_root), str(qdata_root), resolved, tolerance)
    for name in names:
        contract = DEFAULT_CONTRACTS.get_or_none(name)
        if contract is None:
            diff = DatasetDiff(dataset=name, error="no contract")
            report.diffs.append(diff)
            continue
        legacy = read_legacy(legacy_root, name)
        if legacy.empty:
            report.diffs.append(DatasetDiff(dataset=name, error="legacy side is empty"))
            continue
        result = client.query(
            DataQuery(dataset=name, all_revisions=True)
        )
        diff = compare_frames(legacy, result.data, contract.storage_key, tolerance=tolerance)
        diff.dataset = name
        report.diffs.append(diff)
    return report


__all__ = ["CompareReport", "DatasetDiff", "compare_frames", "compare_legacy", "read_legacy"]
