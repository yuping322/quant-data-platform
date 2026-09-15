from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd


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
    primary_key: tuple[str, ...],
    source_duplicates: dict[str, int] | None = None,
) -> GateResult:
    """Field presence and key uniqueness.

    ``source_duplicates`` carries duplicates a merge already had to collapse to
    align rows.  They are counted here because by the time the frame reaches this
    gate they are gone from it, and a key collision that repairs itself silently
    is the most expensive kind.
    """
    missing = [c for c in required if c not in frame.columns or frame[c].isna().any()]
    duplicate = (
        int(frame.duplicated(list(primary_key)).sum())
        if primary_key and all(c in frame.columns for c in primary_key)
        else 0
    )
    collapsed = dict(source_duplicates or {})
    reasons = tuple(
        [f"required field invalid: {c}" for c in missing]
        + (["duplicate primary keys"] if duplicate else [])
        + [f"source {sid} returned {n} duplicate primary keys" for sid, n in sorted(collapsed.items())]
    )
    return GateResult(
        "contract",
        not reasons,
        {"rows": len(frame), "duplicate_keys": duplicate, "source_duplicates": collapsed},
        reasons,
    )


def dataset_gate(frame: pd.DataFrame, *, partition_field: str | None = None) -> GateResult:
    reasons = []
    if (
        partition_field
        and partition_field in frame.columns
        and frame[partition_field].isna().any()
    ):
        reasons.append("null partition values")
    return GateResult("dataset", not reasons, {"rows": len(frame)}, tuple(reasons))


def publish_gate(
    current: pd.DataFrame,
    previous: pd.DataFrame | None = None,
    *,
    max_row_change: float = 1.0,
) -> GateResult:
    old = len(previous) if previous is not None else 0
    change = abs(len(current) - old) / old if old else 0.0
    reasons = (
        ("row count change exceeds threshold",)
        if previous is not None and change > max_row_change
        else ()
    )
    return GateResult(
        "publish",
        not reasons,
        {"rows": len(current), "previous_rows": old, "row_change_ratio": change},
        reasons,
    )


__all__ = ["GateResult", "contract_gate", "dataset_gate", "publish_gate", "raw_gate"]
