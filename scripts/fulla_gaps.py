"""Replay missing market days and missing reference keys without replacing previous observations."""

from __future__ import annotations

from collections import defaultdict
from functools import lru_cache

import duckdb
import pandas as pd

from qdata.time_utils import parse_date_series
from scripts import fulla_sessions as sessions
from scripts.fulla_coverage import append, files_for, read
from scripts.fulla_panels import _metadata

PRIMARY = ("stock_daily", "stock_valuation", "adj_factor", "stk_limit_price", "etf_hist")


def calendar(source, start, stop):
    cal = read(source, "trading_calendar", ["date", "is_trading_day"])
    dates = parse_date_series(cal.date, errors="raise").dt.date
    flags = cal.is_trading_day.astype("string").str.lower()
    valid = flags.isin(["true", "false", "0", "1", "1.0", "0.0"])
    if not valid.all() or dates.empty or dates.isna().any() or dates.min() > start or dates.max() < stop:
        raise ValueError("Unverified reference calendar")
    opened = flags.isin(["true", "1", "1.0"])
    if opened.groupby(dates).nunique().gt(1).any():
        raise ValueError("Ambiguous reference calendar")
    return sorted({d.isoformat() for d in dates[opened] if start <= d <= stop and d.weekday() < 5})


def check_reference(source, start, stop):
    expected = calendar(source, start, stop)
    with duckdb.connect(config={"memory_limit": "1GB", "threads": 2}) as db:
        paths = [str(p) for p in files_for(source, "stock_daily")]
        rows = db.execute(
            """
           select date::date d,count(*),count(distinct symbol)
           from read_parquet(?, union_by_name=true, hive_partitioning=false)
           where d between ? and ? group by 1""",
            [paths, start, stop],
        ).fetchall()
    if any(n != distinct for _, n, distinct in rows):
        raise ValueError("Duplicate or missing reference symbols")
    counts = {str(day): n for day, n, _ in rows}
    missing = [d for d in expected if not counts.get(d)]
    if not expected or missing:
        raise ValueError(f"Missing reference stock sessions: {missing[:10]}")
    return len(expected)


def _absent(source, name, start, stop):
    """Only reference keys absent from an existing day, never synthesize suspended prices."""
    check_reference(source, start, stop)
    missing = defaultdict(set)
    with duckdb.connect(config={"memory_limit": "1200MB", "threads": 2}) as db:
        for table, view in (("stock_daily", "reference_panel"), (name, "observed")):
            paths = [str(p) for p in files_for(source, table)]
            db.read_parquet(paths, union_by_name=True, hive_partitioning=False).project(
                "date::date as d, symbol"
            ).create_view(view)
        for year in range(start.year, stop.year + 1):
            left = max(start, start.replace(year=year, month=1, day=1))
            right = min(stop, stop.replace(year=year, month=12, day=31))
            rows = db.execute(
                """
                SELECT r.d,r.symbol FROM reference_panel r
                ANTI JOIN observed o ON r.d=o.d AND r.symbol=o.symbol
                WHERE r.d BETWEEN ? AND ? AND r.d IN (SELECT d FROM observed WHERE d BETWEEN ? AND ?)
            """,
                [left, right, left, right],
            ).fetchall()
            for day, symbol in rows:
                missing[day.isoformat()].add(symbol)
    return missing


def _patch_members(source, name, missing, fetch):
    frames = []
    unresolved = {}
    for day, needed in sorted(missing.items()):
        raw = fetch(sessions.APIS[name], day)
        subset = raw.loc[raw.ts_code.isin(needed)]
        if subset.empty:
            unresolved[day] = len(needed)
            continue
        frame = sessions.transform(name, subset, day, fetch)
        if name == "adj_factor":
            valid = frame.adj_factor.gt(0)
        elif name == "stock_valuation":
            valid = frame.market_cap.gt(0)
        else:
            valid = frame.limit_down_price.gt(0) & frame.limit_up_price.ge(frame.limit_down_price)
        frame = frame.loc[valid.fillna(False)].copy()
        if len(frame) < len(needed):
            unresolved[day] = len(needed) - len(frame)
        if not frame.empty:
            frames.append(frame.assign(date=pd.Timestamp(day)))
    if not frames:
        return 0, unresolved
    patch = pd.concat(frames, ignore_index=True)
    result = append(source, name, patch, "tushare")
    if result["state"] != "ok" or result["added"] != len(patch):
        raise ValueError(f"Unexpected {name} repair collision")
    return len(patch), unresolved


def backfill_primary(source, client, start, stop, tables):
    expected = calendar(source, start, stop)
    if not expected:
        raise ValueError("No confirmed market sessions")

    @lru_cache(maxsize=8)
    def fetch(api, day):
        stamp = day.replace("-", "")
        frame = client.pages(api, trade_date=stamp, limit=5000, max_pages=10)
        if (
            frame.empty
            or not frame.trade_date.astype("string").eq(stamp).fillna(False).all()
            or frame.ts_code.isna().any()
            or frame.ts_code.duplicated().any()
        ):
            raise ValueError(f"Invalid historical cross-section {api} {day}")
        return frame

    results = []
    for name in PRIMARY:
        if name not in tables:
            continue
        info = _metadata(source, name)
        directory = source / "daily" / name
        counts, sample = sessions.coverage(directory)
        added = {}
        for day in expected:
            if day in counts:
                continue
            raw = fetch(sessions.APIS[name], day)
            frame = sessions.transform(name, raw, day, fetch)
            if name in ("stock_daily", "etf_hist"):
                if not frame.close.gt(0).fillna(False).all():
                    raise ValueError("Invalid historical close")
                if name == "stock_daily":
                    factors = fetch("adj_factor", day)
                    if set(frame.symbol) - set(factors.loc[factors.adj_factor.gt(0), "ts_code"]):
                        raise ValueError("Historical adjustment coverage")
                elif not frame.adj_factor.gt(0).fillna(False).all():
                    raise ValueError("Historical ETF adjustment coverage")
            if name == "adj_factor" and not frame.adj_factor.gt(0).fillna(False).all():
                raise ValueError("Invalid historical factor")
            # Retain the existing production minimums until a dated denominator is proven.
            added[day] = sessions.write_shard(directory, sample, day, frame)
        gaps = {}
        repaired = 0
        unresolved = {}
        if name in ("stock_valuation", "adj_factor", "stk_limit_price"):
            gaps = _absent(source, name, start, stop)
            repaired, unresolved = _patch_members(source, name, gaps, fetch)
        rows = sum(added.values()) + repaired
        info.update(
            sessions=len(expected),
            fetched_sessions=len(added) + len(gaps),
            missing_symbols_before=sum(map(len, gaps.values())),
            added_symbols=repaired,
            unresolved_by_day=unresolved,
            status="partial" if unresolved else "ok",
            sessions_added=added,
            rows_after=info["rows_before"] + rows,
            added_rows=rows,
            last_session=expected[-1],
        )
        results.append(info)
    return results
