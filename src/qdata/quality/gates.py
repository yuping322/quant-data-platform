from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd

from .rules import check_frame_value_sanity


@dataclass(frozen=True)
class GateResult:
    layer: str
    passed: bool
    metrics: dict[str, Any]
    reasons: tuple[str, ...] = ()


def raw_gate(
    *,
    row_count: int | None,
    sha256: str | None,
    schema_fingerprint: str | None,
    error: str | None = None,
) -> GateResult:
    reasons = tuple(
        reason
        for reason, bad in (
            ("missing checksum", not sha256),
            ("missing schema fingerprint", not schema_fingerprint),
            ("provider error", bool(error)),
        )
        if bad
    )
    return GateResult("raw", not reasons, {"row_count": row_count, "sha256": sha256}, reasons)


def contract_gate(
    frame: pd.DataFrame,
    *,
    required: tuple[str, ...],
    primary_key: tuple[str, ...] | None,
    source_duplicates: dict[str, int] | None = None,
    nullable_pk_cols: tuple[str, ...] = (),
    allow_empty: bool = False,
    table: str | None = None,
) -> GateResult:
    """Field presence, non-empty guard, key uniqueness, and optional value-sanity SSoT."""
    empty_reason = ["empty frame (0 rows)"] if (frame.empty and not allow_empty) else []
    nullable = set(nullable_pk_cols).intersection(primary_key or ())
    missing = [c for c in required if c not in frame.columns or (c not in nullable and frame[c].isna().any())]
    missing_pk = [c for c in (primary_key or ()) if c not in frame.columns]
    null_pk = (
        [c for c in (primary_key or ()) if c not in nullable and c in frame.columns and frame[c].isna().any()]
        if primary_key
        else []
    )
    duplicate = int(frame.duplicated(list(primary_key)).sum()) if primary_key and not missing_pk else 0
    value_reasons: list[str] = []
    if table and not frame.empty:
        for vi in check_frame_value_sanity(table, frame, allow_empty=allow_empty):
            if vi.severity == "critical":
                value_reasons.append(f"{vi.code}: {vi.detail}")
    collapsed = dict(source_duplicates or {})
    reasons = tuple(
        empty_reason
        + [f"required field invalid: {c}" for c in missing]
        + [f"missing primary key column: {c}" for c in missing_pk]
        + [f"null primary key values in column: {c}" for c in null_pk]
        + (["duplicate primary keys"] if duplicate else [])
        + value_reasons
        + [f"source {sid} returned {n} duplicate primary keys" for sid, n in sorted(collapsed.items())]
    )
    return GateResult(
        "contract",
        not reasons,
        {
            "rows": len(frame),
            "duplicate_keys": duplicate,
            "missing_pk_columns": missing_pk,
            "null_pk_columns": null_pk,
            "source_duplicates": collapsed,
        },
        reasons,
    )


def dataset_gate(
    frame: pd.DataFrame, *, partition_field: str | None = None, allow_null_partition: bool = False
) -> GateResult:
    reasons = []
    if partition_field:
        if partition_field not in frame.columns:
            reasons.append(f"missing partition column: {partition_field}")
        elif not allow_null_partition and frame[partition_field].isna().any():
            reasons.append("null partition values")
    return GateResult("dataset", not reasons, {"rows": len(frame)}, tuple(reasons))


def publish_gate(
    current: pd.DataFrame,
    previous: pd.DataFrame | None = None,
    *,
    max_row_change: float = 1.0,
    allow_growth: bool = False,
) -> GateResult:
    old = len(previous) if previous is not None else 0
    change = abs(len(current) - old) / old if old else 0.0
    reasons_list: list[str] = []
    if previous is not None and old > 0 and len(current) == 0:
        reasons_list.append("complete row wipeout (previous had rows, current is empty)")
    elif allow_growth:
        if previous is not None and old > 0 and len(current) < old:
            shrink = (old - len(current)) / old
            if shrink > max_row_change:
                reasons_list.append("row count shrinkage exceeds threshold")
    elif previous is not None and change > max_row_change:
        reasons_list.append("row count change exceeds threshold")
    reasons = tuple(reasons_list)
    return GateResult(
        "publish",
        not reasons,
        {"rows": len(current), "previous_rows": old, "row_change_ratio": change},
        reasons,
    )


__all__ = ["GateResult", "contract_gate", "dataset_gate", "publish_gate", "raw_gate"]
