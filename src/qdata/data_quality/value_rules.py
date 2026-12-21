"""Backward-compatible re-export of Layer 1 canonical rules (`qdata.quality.rules` & `physical`).

All rule logic now lives in `qdata.quality.rules` and `qdata.quality.physical`
so the dependency DAG flows strictly one way (`quality` -> `core.store` / `data_quality`).
"""

from __future__ import annotations

from qdata.quality.physical import (
    EXPECTED_COMPRESSION,
    MAX_SHARD_SIZE_MB,
    check_parquet_physical_health,
)
from qdata.quality.rules import (
    CRITICAL_NON_ALL_NULL_COLS,
    OHLCV_TABLES,
    ValueRuleIssue,
    check_date_bounds,
    check_frame_value_sanity,
    check_primary_key_duplicates,
    check_primary_key_integrity,
    check_unit_ratios,
    evaluate_frame,
)

__all__ = [
    "CRITICAL_NON_ALL_NULL_COLS",
    "EXPECTED_COMPRESSION",
    "MAX_SHARD_SIZE_MB",
    "OHLCV_TABLES",
    "ValueRuleIssue",
    "check_date_bounds",
    "check_frame_value_sanity",
    "check_parquet_physical_health",
    "check_primary_key_duplicates",
    "check_primary_key_integrity",
    "check_unit_ratios",
    "evaluate_frame",
]
