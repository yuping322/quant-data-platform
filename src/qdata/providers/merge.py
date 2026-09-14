"""Deterministic multi-source field merge with explicit provenance states."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

import pandas as pd

from .spi import ProviderBinding


class FieldState(str, Enum):
    VALUE = "VALUE"; VALID_NULL = "VALID_NULL"; ABSENT = "ABSENT"; INVALID = "INVALID"; UNKNOWN_LEGACY = "UNKNOWN_LEGACY"


@dataclass(frozen=True)
class SourcePolicy:
    bindings: tuple[ProviderBinding, ...]

    def ordered(self) -> tuple[ProviderBinding, ...]:
        role_order = {"authoritative": 0, "supplement": 1, "verification": 2, "emergency": 3}
        return tuple(sorted(self.bindings, key=lambda b: (role_order[b.role], b.priority, b.source_id)))


@dataclass
class MergeResult:
    data: pd.DataFrame
    field_state: pd.DataFrame
    conflicts: list[dict[str, Any]]
    partial: bool = False


def merge_sources(frames: list[tuple[ProviderBinding, pd.DataFrame]], primary_key: tuple[str, ...]) -> MergeResult:
    if not frames:
        return MergeResult(pd.DataFrame(), pd.DataFrame(), [], partial=True)
    ordered = sorted(frames, key=lambda x: ({"authoritative": 0, "supplement": 1, "verification": 2, "emergency": 3}[x[0].role], x[0].priority, x[0].source_id))
    result = ordered[0][1].copy()
    conflicts: list[dict[str, Any]] = []
    states: list[dict[str, Any]] = []
    for binding, incoming in ordered[1:]:
        if not all(k in result.columns for k in primary_key) or not all(k in incoming.columns for k in primary_key):
            continue
        merged = result.merge(incoming, on=list(primary_key), how="outer", suffixes=("", "__incoming"))
        for col in incoming.columns:
            if col in primary_key or col not in result.columns: continue
            inc = f"{col}__incoming"
            if inc not in merged.columns: continue
            both = merged[col].notna() & merged[inc].notna() & (merged[col] != merged[inc])
            if both.any():
                conflicts.extend({"source_id": binding.source_id, "field": col, "keys": {k: row[k] for k in primary_key}} for _, row in merged.loc[both].iterrows())
            missing = merged[col].isna() & merged[inc].notna()
            merged.loc[missing, col] = merged.loc[missing, inc]
            merged = merged.drop(columns=[inc])
        result = merged
    for col in result.columns:
        if col in primary_key: continue
        state = result[col].map(lambda x: FieldState.VALID_NULL.value if pd.isna(x) else FieldState.VALUE.value)
        states.extend({**{k: row[k] for k in primary_key}, "field": col, "state": row["state"]} for _, row in pd.DataFrame({**{k: result[k] for k in primary_key}, "state": state}).iterrows())
    return MergeResult(result, pd.DataFrame(states), conflicts, partial=bool(conflicts))


__all__ = ["FieldState", "MergeResult", "SourcePolicy", "merge_sources"]
