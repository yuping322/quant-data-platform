"""Unified data freshness scoring (migrated from analysis_v2 + coarse/single-file Parquet support)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from qdata.data_quality._layout import extract_latest_date

if TYPE_CHECKING:
    from pathlib import Path

CUTOFF_DAYS: dict[str, int] = {"daily": 7, "event": 30, "quarterly": 90}
MIN_PARTITIONS_FOR_STALE: dict[str, int] = {"daily": 7, "event": 5, "quarterly": 4, "macro": 6}
FORWARD_LOOKING_TABLES: frozenset[str] = frozenset({"trading_calendar", "dividend"})
_SCORE_BUCKETS: list[tuple[int, float]] = [(2, 1.0), (7, 0.8), (30, 0.5), (90, 0.2)]


@dataclass
class FreshnessInfo:
    latest_date: str | None
    days_since: int | None
    n_partitions: int
    score: float
    status: str  # fresh / aging / stale / empty


def score_for_days_since(days_since: int | None) -> float:
    if days_since is None:
        return 0.0
    for cutoff, score in _SCORE_BUCKETS:
        if days_since <= cutoff:
            return score
    return 0.0


def status_for_days_since(days_since: int | None) -> str:
    if days_since is None:
        return "empty"
    score = score_for_days_since(days_since)
    if score >= 0.8:
        return "fresh"
    if score >= 0.5:
        return "aging"
    return "stale"


def is_stale(days_since: int | None, layer: str, *, n_partitions: int = 0) -> bool:
    if days_since is None:
        return False
    cutoff = CUTOFF_DAYS.get(layer, 7)
    min_parts = MIN_PARTITIONS_FOR_STALE.get(layer, 7)
    return n_partitions >= min_parts and days_since > cutoff


def get_freshness(table_dir: Path, layer: str = "daily") -> FreshnessInfo:
    if not table_dir.exists():
        return FreshnessInfo(None, None, 0, 0.0, "empty")
    partition_key = "report_date" if layer == "quarterly" else "date"
    latest, n_parts = extract_latest_date(table_dir, partition_key=partition_key)
    if latest is None:
        return FreshnessInfo(None, None, n_parts, 0.0, "empty")
    today = datetime.now(timezone.utc).date()
    raw_days = (today - latest).days
    table_name = table_dir.stem if table_dir.is_file() else table_dir.name
    if raw_days < -1:
        if table_name in FORWARD_LOOKING_TABLES:
            return FreshnessInfo(
                latest_date=str(latest),
                days_since=0,
                n_partitions=n_parts,
                score=1.0,
                status="forward_looking",
            )
        return FreshnessInfo(
            latest_date=str(latest),
            days_since=raw_days,
            n_partitions=n_parts,
            score=0.0,
            status="future_date",
        )
    days_since = max(0, raw_days)
    return FreshnessInfo(
        latest_date=str(latest),
        days_since=days_since,
        n_partitions=n_parts,
        score=score_for_days_since(days_since),
        status=status_for_days_since(days_since),
    )
