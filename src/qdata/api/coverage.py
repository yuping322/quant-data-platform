"""Coverage resolution.

A query result may only be reported ``COMPLETE`` when the gap between what was
asked for and what the snapshot actually holds has been *checked*, not assumed.
This module produces that check, and says which method produced it so an
unverifiable answer is never dressed up as a verified one.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

import pandas as pd

from qdata.catalog import is_date_partition, is_temporal_partition
from qdata.time_utils import _is_int_yyyymmdd, parse_datetime_series

CoverageMethod = Literal["calendar", "boundary", "unverified", "not_partitioned"]

CALENDAR_DATASET = "trading_calendar"


@dataclass(frozen=True)
class PartitionCoverage:
    method: CoverageMethod
    expected: tuple[str, ...] = ()
    present: tuple[str, ...] = ()
    missing: tuple[str, ...] = ()

    @property
    def verified(self) -> bool:
        return self.method in ("calendar", "boundary", "not_partitioned")


class CoverageResolver:
    """Resolves expected partitions for a dataset inside one snapshot."""

    def __init__(self, catalog: Any, store: Any):
        self.catalog = catalog
        self.store = store
        self._calendar_cache: dict[str, tuple[str, ...] | None] = {}

    def trading_days(self, snapshot_id: str) -> tuple[str, ...] | None:
        """Trading days from the calendar dataset published in this snapshot.

        Returns ``None`` when the snapshot carries no calendar, which is the
        signal that partition coverage cannot be verified exactly.
        """
        if snapshot_id in self._calendar_cache:
            return self._calendar_cache[snapshot_id]
        result: tuple[str, ...] | None = None
        parts = self.catalog.snapshot_partitions(snapshot_id, CALENDAR_DATASET)
        if parts:
            read = self.store.read_paths([p["path"] for p in parts])
            frame = read.frame
            if not frame.empty and "date" in frame.columns:
                if "fetch_date" in frame.columns and frame["fetch_date"].notna().any():
                    # Keep only the most recent observation of the calendar without
                    # letting null values stringify to "None"/"nan" and outrank dates.
                    fetch_dt = parse_datetime_series(frame["fetch_date"], errors="coerce")
                    if fetch_dt.notna().any():
                        latest_dt = fetch_dt.max()
                        frame = frame.loc[fetch_dt == latest_dt]
                    else:
                        non_null = frame["fetch_date"].notna()
                        latest_str = frame.loc[non_null, "fetch_date"].astype(str).max()
                        frame = frame.loc[non_null & (frame["fetch_date"].astype(str) == latest_str)]
                if "is_trading_day" in frame.columns:
                    frame = frame.loc[frame["is_trading_day"].astype("boolean").fillna(False)]
                days = parse_datetime_series(frame["date"], errors="coerce").dropna()
                result = tuple(sorted({d.strftime("%Y-%m-%d") for d in days}))
        self._calendar_cache[snapshot_id] = result
        return result

    def partitions(
        self,
        *,
        snapshot_id: str,
        dataset: str,
        contract: Any,
        start: Any | None,
        end: Any | None,
        present: list[str],
        observed_dates: Sequence[str] | None = None,
    ) -> PartitionCoverage:
        present_sorted = tuple(sorted(str(p) for p in present))
        if not contract.partition_spec:
            return PartitionCoverage("not_partitioned", present=present_sorted)

        if start is None and end is None:
            # Without a requested range there is nothing to be missing.
            return PartitionCoverage("not_partitioned", present=present_sorted)

        # Events, snapshots and periodic reports have no daily trading-day
        # denominator. Even gaps at the request boundaries can be legitimate.
        if (contract.metadata.get("frequency"), contract.metadata.get("storage_layer")) != ("daily", "daily"):
            return PartitionCoverage("unverified", present=present_sorted)

        # When zero partitions matched the requested range, still check against
        # the trading calendar so missing published trading days are reported as
        # PARTIAL rather than silently returning EMPTY.
        if not present_sorted:
            calendar = self.trading_days(snapshot_id) if dataset != CALENDAR_DATASET else None
            if calendar:
                lo = _as_day(start) if start is not None else calendar[0]
                hi = _as_day(end) if end is not None else calendar[-1]
                expected = tuple(d for d in calendar if lo <= d <= hi)
                return PartitionCoverage("calendar", expected, (), expected)
            return PartitionCoverage("unverified", present=())

        date_partitioned = all(is_date_partition(p) for p in present_sorted)
        coarse_partitioned = (
            not date_partitioned
            and all(is_temporal_partition(p) for p in present_sorted)
        )
        if not date_partitioned and not coarse_partitioned:
            return PartitionCoverage("unverified", present=present_sorted)

        if coarse_partitioned:
            observed_sorted = tuple(sorted({str(d)[:10] for d in (observed_dates or ())}))
            if not observed_sorted:
                return PartitionCoverage("unverified", present=present_sorted)
            lo = _as_day(start) if start is not None else observed_sorted[0]
            hi = _as_day(end) if end is not None else observed_sorted[-1]
            calendar = self.trading_days(snapshot_id) if dataset != CALENDAR_DATASET else None
            if calendar:
                expected = tuple(d for d in calendar if lo <= d <= hi)
                observed_set = set(observed_sorted)
                missing = [d for d in expected if d not in observed_set]
                if lo < calendar[0]:
                    missing.append(f"<{calendar[0]} (outside calendar)")
                if hi > calendar[-1]:
                    missing.append(f">{calendar[-1]} (outside calendar)")
                return PartitionCoverage("calendar", expected, observed_sorted, tuple(missing))
            missing_edges = []
            if lo < observed_sorted[0]:
                missing_edges.append(f"<{observed_sorted[0]}")
            if hi > observed_sorted[-1]:
                missing_edges.append(f">{observed_sorted[-1]}")
            return PartitionCoverage(
                "boundary" if missing_edges else "unverified",
                (),
                observed_sorted,
                tuple(missing_edges),
            )

        lo = _as_day(start) if start is not None else present_sorted[0]
        hi = _as_day(end) if end is not None else present_sorted[-1]

        calendar = self.trading_days(snapshot_id) if dataset != CALENDAR_DATASET else None
        if calendar:
            expected = tuple(d for d in calendar if lo <= d <= hi)
            missing = [d for d in expected if d not in set(present_sorted)]
            # The calendar can only speak for the days it covers.  A request that
            # runs past its edges is partly unverifiable, and saying "complete"
            # there would be the same lie as ignoring an interior gap.
            if lo < calendar[0]:
                missing.append(f"<{calendar[0]} (outside calendar)")
            if hi > calendar[-1]:
                missing.append(f">{calendar[-1]} (outside calendar)")
            return PartitionCoverage("calendar", expected, present_sorted, tuple(missing))

        # No calendar: the interior cannot be verified, but a requested range that
        # runs past the published edges is a gap we can prove without one.
        missing_edges = []
        if lo < present_sorted[0]:
            missing_edges.append(f"<{present_sorted[0]}")
        if hi > present_sorted[-1]:
            missing_edges.append(f">{present_sorted[-1]}")
        return PartitionCoverage(
            "boundary" if missing_edges else "unverified",
            (),
            present_sorted,
            tuple(missing_edges),
        )


def missing_instruments(
    frame: pd.DataFrame, requested: tuple[str, ...], columns: tuple[str, ...],
    aliases: dict[str, str] | None = None,
) -> tuple[str, ...]:
    """Requested instruments that produced no row at all."""
    if not requested:
        return ()
    seen: set[str] = set()
    for col in columns:
        if col in frame.columns:
            seen |= {str(v).upper() for v in frame[col].dropna().unique()}
    if aliases and "instrument_id" in frame:
        ids = set(frame["instrument_id"].dropna().astype(str))
        seen.update(alias.upper() for alias, canonical in aliases.items() if canonical in ids)
    return tuple(sorted(x for x in requested if str(x).upper() not in seen))


def missing_fields(frame: pd.DataFrame, requested: tuple[str, ...]) -> tuple[str, ...]:
    """Requested fields that are absent or entirely null in the result."""
    if frame.empty:
        return ()
    out = []
    for name in requested:
        if name not in frame.columns or frame[name].isna().all():
            out.append(name)
    return tuple(out)


def _as_day(value: Any) -> str:
    if _is_int_yyyymmdd(value):
        value = int(value)
        return f"{value // 10000:04d}-{(value // 100) % 100:02d}-{value % 100:02d}"
    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Shanghai")
    return ts.strftime("%Y-%m-%d")


__all__ = [
    "CALENDAR_DATASET",
    "CoverageMethod",
    "CoverageResolver",
    "PartitionCoverage",
    "missing_fields",
    "missing_instruments",
]
