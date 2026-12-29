"""Replay whole missing market days. Never write partial replacements to a published day."""

from __future__ import annotations

from functools import lru_cache

import duckdb

from qdata.time_utils import parse_date_series
from scripts import fulla_sessions as sessions
from scripts.fulla_coverage import files_for, read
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
        rows = sum(added.values())
        info.update(
            sessions=len(expected),
            fetched_sessions=len(added),
            sessions_added=added,
            rows_after=info["rows_before"] + rows,
            added_rows=rows,
            last_session=expected[-1],
        )
        results.append(info)
    return results
