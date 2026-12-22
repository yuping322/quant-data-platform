"""Single Source of Truth for physical Parquet shard health checks.

Layer 1 physical rules — readability, ZSTD compression, and `< 7.5 MB` shard redline.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .rules import ValueRuleIssue

MAX_SHARD_SIZE_MB: float = 7.5
EXPECTED_COMPRESSION: str = "ZSTD"


def check_parquet_physical_health(
    ppath: Path,
    *,
    max_size_mb: float = MAX_SHARD_SIZE_MB,
    expected_compression: str = EXPECTED_COMPRESSION,
) -> list[ValueRuleIssue]:
    """Check physical Parquet shard health: readability, ZSTD compression, and size redline."""
    issues: list[ValueRuleIssue] = []
    if not ppath.exists():
        return [
            ValueRuleIssue(
                code="missing_file",
                severity="critical",
                detail=f"Parquet file missing: {ppath}",
            )
        ]

    size_mb = ppath.stat().st_size / (1024 * 1024)
    if size_mb > max_size_mb:
        issues.append(
            ValueRuleIssue(
                code="oversized_shard",
                severity="warning",
                detail=f"Shard size {size_mb:.2f} MB exceeds {max_size_mb:.1f} MB redline",
            )
        )

    try:
        pf = pq.ParquetFile(ppath)
        meta = pf.metadata
        if meta.num_row_groups > 0 and meta.num_columns > 0:
            codecs = {
                meta.row_group(rg).column(c).compression.upper()
                for rg in range(meta.num_row_groups)
                for c in range(meta.num_columns)
            }
            non_expected = sorted(c for c in codecs if c != expected_compression.upper())
            if non_expected:
                issues.append(
                    ValueRuleIssue(
                        code="non_zstd_compression",
                        severity="warning",
                        detail=f"Expected {expected_compression} compression, found {non_expected}",
                    )
                )
        null_cols = [
            f.name for f in pf.schema_arrow if pa.types.is_null(f.type)
        ]
        if null_cols:
            issues.append(
                ValueRuleIssue(
                    code="arrow_null_type",
                    severity="warning",
                    detail=f"Arrow null-typed columns (all-null without concrete type): {null_cols}",
                )
            )
    except Exception as exc:
        issues.append(
            ValueRuleIssue(
                code="unreadable",
                severity="critical",
                detail=f"Failed to read Parquet metadata: {exc}",
            )
        )
    return issues


__all__ = [
    "EXPECTED_COMPRESSION",
    "MAX_SHARD_SIZE_MB",
    "check_parquet_physical_health",
]
