"""Unified data freshness scoring (migrated from analysis_v2 + coarse Parquet support)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

if TYPE_CHECKING:
    from pathlib import Path

CUTOFF_DAYS: dict[str, int] = {"daily": 7, "event": 30, "quarterly": 90, "macro": 45}
MIN_PARTITIONS_FOR_STALE: dict[str, int] = {"daily": 7, "event": 5, "quarterly": 4, "macro": 6}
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


def _partition_dates(table_dir: Path, partition_key: str) -> list[date]:
    dates: list[date] = []
    prefix = f"{partition_key}="
    for dd in table_dir.iterdir():
        if dd.is_dir() and dd.name.startswith(prefix):
            raw = dd.name[len(prefix) :].strip().replace(" 00:00:00", "")
            try:
                dates.append(date.fromisoformat(raw))
            except ValueError:
                continue
    if dates:
        return dates
    # Fallback for coarse Parquet shards (e.g. 2026_12.parquet, 2026.parquet)
    parquets = sorted(table_dir.glob("*.parquet"))
    if not parquets:
        return []
    latest_pq = parquets[-1]
    pf = pq.ParquetFile(latest_pq)
    for cand in (partition_key, "date", "announce_date", "release_date", "ex_date", "report_date"):
        if cand in pf.schema_arrow.names:
            col = pf.read(columns=[cand]).column(0).to_pylist()
            parsed = []
            for v in col:
                if v is None:
                    continue
                try:
                    parsed.append(v if isinstance(v, date) else date.fromisoformat(str(v)[:10]))
                except ValueError:
                    continue
            if parsed:
                return [max(parsed)]
    return []


def get_freshness(table_dir: Path, layer: str = "daily") -> FreshnessInfo:
    if not table_dir.exists() or not table_dir.is_dir():
        return FreshnessInfo(None, None, 0, 0.0, "empty")
    partition_key = "report_date" if layer == "quarterly" else "date"
    dates = _partition_dates(table_dir, partition_key)
    if not dates:
        return FreshnessInfo(None, None, 0, 0.0, "empty")
    latest = max(dates)
    today = datetime.now(timezone.utc).date()
    days_since = max(0, (today - latest).days)
    n_parts = max(len(dates), len(list(table_dir.glob("*.parquet"))))
    return FreshnessInfo(
        latest_date=str(latest),
        days_since=days_since,
        n_partitions=n_parts,
        score=score_for_days_since(days_since),
        status=status_for_days_since(days_since),
    )
