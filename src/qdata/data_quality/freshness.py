"""Unified layer-aware data freshness scoring (Single Source of Truth)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from qdata.data_quality._layout import extract_latest_date

if TYPE_CHECKING:
    from pathlib import Path

CUTOFF_DAYS: dict[str, int] = {
    "daily": 7,
    "event": 120,
    "quarterly": 220,
    "macro": 120,
    "meta": 180,
}
AUDIT_STALE_DAYS: dict[str, int] = {
    "daily": 30,
    "monthly": 90,
    "event": 120,
    "quarterly": 220,
    "macro": 180,
    "meta": 180,
}
MIN_PARTITIONS_FOR_STALE: dict[str, int] = {"daily": 7, "event": 5, "quarterly": 4, "macro": 6}
FORWARD_LOOKING_TABLES: frozenset[str] = frozenset({"trading_calendar", "dividend"})
_SCORE_BUCKETS: list[tuple[int, float]] = [(2, 1.0), (7, 0.8), (30, 0.5), (90, 0.2)]
LAYER_SCORE_BUCKETS: dict[str, list[tuple[int, float]]] = {
    "daily": _SCORE_BUCKETS,
    "quarterly": [(120, 1.0), (180, 0.8), (220, 0.5), (365, 0.2)],
    "event": [(30, 1.0), (90, 0.8), (150, 0.5), (240, 0.2)],
    "macro": [(45, 1.0), (120, 0.8), (180, 0.5), (365, 0.2)],
    "meta": [(30, 1.0), (90, 0.8), (180, 0.5), (365, 0.2)],
}


@dataclass
class FreshnessInfo:
    latest_date: str | None
    days_since: int | None
    n_partitions: int
    score: float
    status: str  # fresh / aging / stale / empty


def resolve_effective_layer(layer: str, table_name: str) -> str:
    """Resolve effective freshness layer using schema frequency and ttl_hours SSoT.

    Tables physically stored under ``daily/`` with monthly/quarterly cadence
    (e.g. ``index_weight`` with ``ttl_hours=720`` or macro series) are evaluated
    against their cadence SLA rather than the daily trading-day SLA.
    """
    if layer != "daily":
        return layer
    try:
        from qdata.schemas import get_table_schema

        meta = get_table_schema(table_name)
    except Exception:
        meta = None
    if meta is None:
        return layer
    freq = str(getattr(meta, "frequency", "") or "").lower()
    ttl_hours = getattr(meta, "ttl_hours", 0) or 0
    if freq == "quarterly" or ttl_hours >= 2160:
        return "quarterly"
    if freq == "monthly" or ttl_hours >= 720:
        return "macro"
    return layer


def score_for_days_since(days_since: int | None, layer: str = "daily") -> float:
    if days_since is None:
        return 0.0
    buckets = LAYER_SCORE_BUCKETS.get(layer, _SCORE_BUCKETS)
    for cutoff, score in buckets:
        if days_since <= cutoff:
            return score
    return 0.0


def status_for_days_since(days_since: int | None, layer: str = "daily") -> str:
    if days_since is None:
        return "empty"
    score = score_for_days_since(days_since, layer=layer)
    if score >= 0.8:
        return "fresh"
    if score >= 0.5:
        return "aging"
    return "stale"


def audit_stale_threshold(storage_layer: str = "daily", frequency: str = "daily") -> int:
    """Return canonical audit staleness threshold (days) honoring both layer and frequency."""
    if storage_layer in ("quarterly", "event", "macro", "meta"):
        return AUDIT_STALE_DAYS[storage_layer]
    if frequency in AUDIT_STALE_DAYS:
        return AUDIT_STALE_DAYS[frequency]
    return AUDIT_STALE_DAYS["daily"]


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
    effective_layer = resolve_effective_layer(layer, table_name)
    days_since = max(0, raw_days)
    return FreshnessInfo(
        latest_date=str(latest),
        days_since=days_since,
        n_partitions=n_parts,
        score=score_for_days_since(days_since, layer=effective_layer),
        status=status_for_days_since(days_since, layer=effective_layer),
    )
