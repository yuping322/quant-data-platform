"""Deterministic multi-source field merge with explicit provenance states.

"Whichever source answered first" is a scheduling decision, not a definition of
truth.  Sources are ordered by role then priority then id, and a lower-ranked
source may only *fill* a value that the higher-ranked one does not have.  It can
never overwrite one: a disagreement is recorded as a conflict and the run is
marked partial.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum
from typing import Any

import numpy as np
import pandas as pd

from .spi import ProviderBinding

ROLE_ORDER = {"authoritative": 0, "supplement": 1, "verification": 2, "emergency": 3}

# Relative tolerance below which two float readings count as the same value.
DEFAULT_TOLERANCE = 1e-9

# A single partition should never emit an unbounded conflict list into the ledger.
MAX_RECORDED_CONFLICTS = 500


class FieldState(str, Enum):
    VALUE = "VALUE"
    VALID_NULL = "VALID_NULL"
    ABSENT = "ABSENT"
    INVALID = "INVALID"
    UNKNOWN_LEGACY = "UNKNOWN_LEGACY"


@dataclass(frozen=True)
class SourcePolicy:
    bindings: tuple[ProviderBinding, ...]

    def ordered(self) -> tuple[ProviderBinding, ...]:
        return tuple(sorted(self.bindings, key=_rank))

    def authoritative(self) -> ProviderBinding | None:
        return next((b for b in self.ordered() if b.role == "authoritative"), None)


@dataclass
class MergeResult:
    data: pd.DataFrame
    field_state: pd.DataFrame
    conflicts: list[dict[str, Any]]
    partial: bool = False
    # Duplicate primary keys the merge had to collapse in order to align rows.
    # Collapsing is necessary to merge at all, but it is never silent: the
    # caller fails the contract gate on this rather than publishing the guess.
    duplicates: dict[str, int] = field(default_factory=dict)


def _rank(binding: ProviderBinding) -> tuple[int, int, str]:
    return (ROLE_ORDER.get(binding.role, 99), binding.priority, binding.source_id)


def _is_date_like_series(series: pd.Series, col_name: str) -> bool:
    if pd.api.types.is_datetime64_any_dtype(series):
        return True
    non_null = series.dropna()
    if non_null.empty:
        return col_name == "date" or col_name.endswith("_date")
    sample = non_null.iloc[0]
    return isinstance(sample, (date, datetime, pd.Timestamp))


def _normalize_pk_column(series: pd.Series) -> pd.Series:
    if pd.api.types.is_datetime64_any_dtype(series):
        return series.dt.strftime("%Y-%m-%d")
    raw = series
    if pd.api.types.is_integer_dtype(raw) or pd.api.types.is_float_dtype(raw):
        non_na = raw.dropna()
        if (
            not non_na.empty
            and (non_na % 1 == 0).all()
            and ((non_na >= 19000101) & (non_na <= 21991231)).all()
        ):
            raw = raw.map(lambda v: f"{int(v)}" if pd.notna(v) else None).astype("string")
    parsed = pd.to_datetime(raw, errors="coerce")
    if parsed.notna().sum() == series.notna().sum() and series.notna().any():
        return parsed.dt.strftime("%Y-%m-%d")
    return series.map(
        lambda v: v.strftime("%Y-%m-%d")
        if isinstance(v, (date, datetime, pd.Timestamp))
        else v
    )


def _align_primary_key_dtypes(
    usable: list[tuple[ProviderBinding, pd.DataFrame]],
    primary_key: tuple[str, ...],
) -> list[tuple[ProviderBinding, pd.DataFrame]]:
    date_keys = {
        k for k in primary_key if any(_is_date_like_series(f[k], k) for _, f in usable)
    }
    if not date_keys:
        return usable
    aligned: list[tuple[ProviderBinding, pd.DataFrame]] = []
    for binding, frame in usable:
        copy = frame.copy()
        for k in date_keys:
            copy[k] = _normalize_pk_column(copy[k])
        aligned.append((binding, copy))
    return aligned


def _differs(left: pd.Series, right: pd.Series, tolerance: float) -> pd.Series:
    """Element-wise disagreement, tolerant for floats and exact otherwise."""
    both = left.notna() & right.notna()
    if not both.any():
        return pd.Series(False, index=left.index)
    if pd.api.types.is_numeric_dtype(left) and pd.api.types.is_numeric_dtype(right):
        lhs_arr = pd.to_numeric(left, errors="coerce").to_numpy(dtype=float)
        rhs_arr = pd.to_numeric(right, errors="coerce").to_numpy(dtype=float)
        both_arr = both.to_numpy(dtype=bool)
        both_finite = both_arr & np.isfinite(lhs_arr) & np.isfinite(rhs_arr)
        diff_arr = np.zeros(len(lhs_arr), dtype=bool)
        if both_finite.any():
            a = lhs_arr[both_finite]
            b = rhs_arr[both_finite]
            scale = np.maximum(np.abs(a), np.abs(b))
            scale = np.where(scale == 0.0, 1.0, scale)
            diff_arr[both_finite] = (np.abs(a - b) / scale) > tolerance
        non_finite_pair = both_arr & ~both_finite
        if non_finite_pair.any():
            diff_arr[non_finite_pair] = lhs_arr[non_finite_pair] != rhs_arr[non_finite_pair]
        return pd.Series(diff_arr, index=left.index)
    return (left.astype(str) != right.astype(str)) & both


def merge_sources(
    frames: list[tuple[ProviderBinding, pd.DataFrame]],
    primary_key: tuple[str, ...],
    *,
    tolerance: float = DEFAULT_TOLERANCE,
) -> MergeResult:
    """Merge one partition's frames into a single canonical table.

    The result is independent of the order the sources completed in: frames are
    re-sorted by policy rank before anything is combined, so two runs over the
    same inputs produce the same bytes.
    """
    if not frames:
        return MergeResult(pd.DataFrame(), _empty_state(primary_key), [], partial=True)

    ordered = sorted(frames, key=lambda item: _rank(item[0]))
    usable = [(b, f) for b, f in ordered if all(k in f.columns for k in primary_key)]
    if not usable:
        # Without the primary key there is no way to align rows; publishing the
        # first frame blind would invent an identity the source never asserted.
        return MergeResult(pd.DataFrame(), _empty_state(primary_key), [], partial=True)

    usable = _align_primary_key_dtypes(usable, primary_key)

    duplicates: dict[str, int] = {}
    for b, f in usable:
        extra = int(f.duplicated(list(primary_key)).sum())
        if extra:
            duplicates[b.source_id] = extra

    base_binding, base = usable[0]
    result = base.drop_duplicates(list(primary_key), keep="first").copy()
    origin = {col: base_binding.source_id for col in result.columns if col not in primary_key}
    conflicts: list[dict[str, Any]] = []
    filled: list[pd.DataFrame] = []

    for binding, incoming in usable[1:]:
        incoming = incoming.drop_duplicates(list(primary_key), keep="first")
        merged = result.merge(incoming, on=list(primary_key), how="outer", suffixes=("", "__incoming"))
        for col in incoming.columns:
            if col in primary_key:
                continue
            if col not in result.columns:
                merged[col] = merged.get(col)
                origin[col] = binding.source_id
                continue
            other = f"{col}__incoming"
            if other not in merged.columns:
                continue
            disagree = _differs(merged[col], merged[other], tolerance)
            if disagree.any():
                rows = merged.loc[disagree, [*primary_key, col, other]].head(MAX_RECORDED_CONFLICTS)
                for record in rows.to_dict("records"):
                    conflicts.append(
                        {
                            "field": col,
                            "keys": {k: record[k] for k in primary_key},
                            "kept": record[col],
                            "kept_source": origin.get(col, base_binding.source_id),
                            "rejected": record[other],
                            "rejected_source": binding.source_id,
                        }
                    )
            gap = merged[col].isna() & merged[other].notna()
            if gap.any():
                if merged[col].dtype != merged[other].dtype:
                    merged[col] = merged[col].astype(object)
                merged.loc[gap, col] = merged.loc[gap, other]
                filled.append(
                    pd.DataFrame(
                        {
                            **{k: merged.loc[gap, k] for k in primary_key},
                            "field": col,
                            "source_id": binding.source_id,
                        }
                    )
                )
            merged = merged.drop(columns=[other])
        result = merged

    result = result.drop_duplicates(list(primary_key), keep="first").reset_index(drop=True)
    state = _field_state(result, primary_key, origin, filled)
    return MergeResult(
        result, state, conflicts, partial=bool(conflicts) or bool(duplicates), duplicates=duplicates
    )


def _field_state(
    frame: pd.DataFrame,
    primary_key: tuple[str, ...],
    origin: dict[str, str],
    filled: list[pd.DataFrame],
) -> pd.DataFrame:
    """Long-form per-cell provenance, built by reshape rather than row iteration."""
    value_cols = [c for c in frame.columns if c not in primary_key]
    if not value_cols or frame.empty:
        return _empty_state(primary_key)
    melted = frame.melt(
        id_vars=list(primary_key), value_vars=value_cols, var_name="field", value_name="_value"
    )
    melted["state"] = np.where(
        melted["_value"].isna(), FieldState.VALID_NULL.value, FieldState.VALUE.value
    )
    melted["source_id"] = melted["field"].map(origin)
    if filled:
        overrides = pd.concat(filled, ignore_index=True).drop_duplicates(
            [*primary_key, "field"], keep="first"
        )
        melted = melted.merge(
            overrides.rename(columns={"source_id": "_filled_source"}),
            on=[*primary_key, "field"],
            how="left",
        )
        melted["source_id"] = melted["_filled_source"].fillna(melted["source_id"])
        melted = melted.drop(columns=["_filled_source"])
    return melted.drop(columns=["_value"]).reset_index(drop=True)


def _empty_state(primary_key: tuple[str, ...]) -> pd.DataFrame:
    return pd.DataFrame(columns=[*primary_key, "field", "state", "source_id"])


__all__ = [
    "DEFAULT_TOLERANCE",
    "MAX_RECORDED_CONFLICTS",
    "ROLE_ORDER",
    "FieldState",
    "MergeResult",
    "SourcePolicy",
    "merge_sources",
]
