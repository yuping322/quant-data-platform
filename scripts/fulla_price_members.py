"""Append only independently confirmed factor and limit keys in a disposable FullA tree.

A daily bar identifies the observation; it cannot supply a missing factor or a
limit band. Missing *whole* sessions remain subject to fulla_gaps' market-wide
coverage checks. A rejected single-code page contributes no candidate rows.
"""

from __future__ import annotations

import os
from collections import Counter
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_gaps import calendar
from scripts.fulla_panels import _metadata
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_sessions import APIS
from scripts.fulla_snapshot import digest

TABLES = ("adj_factor", "stk_limit_price")
KEYS = ["symbol", "date"]
PRICES = ("open", "high", "low", "close", "pre_close")


def _register(db, source):
    for name in ("stock_daily", *TABLES):
        paths = [str(p) for p in files_for(source, name)]
        if not paths:
            raise ValueError(f"Missing price panel: {name}")
        data = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
        if not set(KEYS) <= set(data.columns):
            raise ValueError(f"Missing price identity: {name}")
        day = "date"
        if str(data.types[data.columns.index("date")]) != "DATE":
            day = "coalesce(try_cast(date::varchar AS date), strptime(date::varchar, '%Y%m%d')::date)"
        fields = ["symbol", f"{day} AS d"]
        if name == "stock_daily":
            if not {"adjust", "close"} <= set(data.columns):
                raise ValueError("Missing raw price evidence")
            data = data.filter("adjust = 'none'")
            fields += [f'"{c}"' for c in (*PRICES, "adj_factor") if c in data.columns]
        data.project(", ".join(fields)).create_view(name)


def _gaps(db, first, last, sessions):
    # Project each physical input once per year. The two joins below operate on
    # the temporary panels, never on a separate scan per symbol or session.
    available = {}
    for name in ("stock_daily", *TABLES):
        db.execute(
            f"CREATE OR REPLACE TEMP TABLE y_{name} AS SELECT * FROM {name} WHERE d BETWEEN ? AND ?",
            [first, last],
        )
        counts = db.execute(
            f"""SELECT d,count(*),count(distinct symbol),
                       countif(trim(symbol) = '' OR upper(trim(symbol)) <> symbol)
                FROM y_{name} GROUP BY d"""
        ).fetchall()
        if any(total != distinct or blank for _, total, distinct, blank in counts):
            raise ValueError(f"Ambiguous or missing {name} identity")
        available[name] = {day for day, *_ in counts}
    if available["stock_daily"] != sessions:
        raise ValueError("Unconfirmed or missing stock_daily sessions")
    gaps = db.execute(
        """SELECT s.* EXCLUDE(d), s.d AS date,
                  a.d IS NULL AS need_adj_factor, l.d IS NULL AS need_stk_limit_price
           FROM y_stock_daily s
           LEFT JOIN y_adj_factor a USING(symbol,d)
           LEFT JOIN y_stk_limit_price l USING(symbol,d)
           WHERE a.d IS NULL OR l.d IS NULL ORDER BY s.symbol,s.d"""
    ).df()
    if not gaps.symbol.astype("string").str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", na=False).all():
        raise ValueError("Invalid reference security")
    for name in TABLES:
        gaps[f"session_{name}"] = gaps.date.dt.date.isin(available[name])
    return gaps


def _fetch(client, api, keys, sessions, rejected):
    if keys.empty:
        return pd.DataFrame(index=keys.index)
    spans = keys.groupby("symbol").date.agg(["min", "max"])
    queries = [
        {"ts_code": code, "start_date": start.strftime("%Y%m%d"), "end_date": end.strftime("%Y%m%d")}
        for code, start, end in spans.itertuples()
    ]
    groups = keys.groupby("symbol").groups
    parts = []
    replies = ordered_pages(client, api, queries, limit=1000, max_pages=3)
    for query, raw in zip(queries, replies, strict=True):
        if raw.empty:
            continue
        code = query["ts_code"]
        if not {"ts_code", "trade_date"} <= set(raw) or not raw.ts_code.eq(code).fillna(False).all():
            rejected[code] = "identity"
            continue
        days = parse_date_series(raw.trade_date)
        dates = keys.loc[groups[code], "date"]
        if not days.between(dates.min(), dates.max()).all() or not days.dt.date.isin(sessions).all():
            rejected[code] = "date"
            continue
        if days.duplicated().any():
            rejected[code] = "duplicate"
            continue
        # Keep only missing keys. Observations between the two endpoints may
        # already be present or belong to days when this security did not trade.
        parts.append(raw.set_axis(days).reindex(dates).set_axis(dates.index))
    if not parts:
        return pd.DataFrame(index=keys.index)
    return pd.concat(parts).reindex(keys.index)


def _value(frame, field):
    if field not in frame:
        return pd.Series(np.nan, index=frame.index)
    x = pd.to_numeric(frame[field], errors="coerce").astype(float)
    return x.where(np.isfinite(x))


def _matches(frame, field, expected):
    if field not in frame:
        return pd.Series(True, index=frame.index)
    return frame[field].isna() | np.isclose(_value(frame, field), expected, rtol=0, atol=1e-7)


def _confirmed_bars(keys, daily):
    close = _value(daily, "close")
    valid = close.gt(0) & np.isclose(_value(keys, "close"), close, rtol=0, atol=1e-7)
    if "adjust" in daily:
        valid &= daily.adjust.eq("none").fillna(False)
    for field in PRICES:
        if field in keys:
            valid &= _matches(keys, field, _value(daily, field))
        if field in daily:
            valid &= _value(daily, field).gt(0)
    if "low" in daily and "high" in daily:
        low, high = _value(daily, "low"), _value(daily, "high")
        valid &= close.between(low, high)
        if "open" in daily:
            valid &= _value(daily, "open").between(low, high)
    return valid


def _confirmed_values(name, keys, daily, raw):
    valid = _matches(raw, "close", _value(keys, "close"))
    if name == "adj_factor":
        factor = _value(raw, "adj_factor")
        valid &= factor.gt(0) & _matches(keys, "adj_factor", factor) & _matches(daily, "adj_factor", factor)
        patch = keys[KEYS].assign(adj_factor=factor)
    else:
        low, high = _value(raw, "down_limit"), _value(raw, "up_limit")
        valid &= low.gt(0) & high.gt(low)
        valid &= _matches(raw, "pre_close", _value(daily, "pre_close"))
        for field in ("open", "high", "low", "close"):
            if field in daily:
                valid &= _value(daily, field).between(low, high)
        patch = keys[KEYS].assign(limit_up_price=high, limit_down_price=low)
    return patch.loc[valid].assign(_source=f"tushare.{APIS[name]}")


def _stage(work, source, report, year, patch):
    if patch.duplicated(KEYS).any():
        raise ValueError("Duplicate price repair key")
    table = pa.table(
        {
            col: pa.array(
                patch[col],
                type=pa.date32()
                if col == "date"
                else pa.string()
                if col in {"symbol", "_source"}
                else pa.float64(),
            )
            for col in patch
        }
    )
    if any(col.null_count for col in table.columns):
        raise ValueError("Incomplete price repair evidence")
    path = work / f"{report['table']}_{year}.parquet"
    pq.write_table(table, path, compression="zstd")
    if not pq.ParquetFile(path).read().equals(table):
        raise ValueError("Price member readback mismatch")
    target = source / report["table_path"] / f"members_{year}_{digest(path)[:24]}.parquet"
    if target.exists():
        raise ValueError("Existing price member patch")
    return path, target


def run(source: Path, start: date, stop: date, client):
    sessions = {date.fromisoformat(day) for day in calendar(source, start, stop)}
    if not sessions:
        raise ValueError("No confirmed market sessions")
    reports = {}
    for name in TABLES:
        info = _metadata(source, name)
        info.update(
            maintenance="price_members",
            sessions=len(sessions),
            missing_before=0,
            filled=0,
            unresolved=0,
            unresolved_year={},
            unresolved_market=Counter(),
            unresolved_by_day={},
            missing_session_keys=0,
            unconfirmed_bars=0,
            rejected_requests=Counter(),
        )
        reports[name] = info
    pending = []
    with TemporaryDirectory(dir=source, prefix=".price-members-") as tmp:
        with duckdb.connect(config={"threads": 2, "memory_limit": "1500MB"}) as db:
            _register(db, source)
            for year in range(start.year, stop.year + 1):
                expected = {d for d in sessions if d.year == year}
                first, last = max(start, date(year, 1, 1)), min(stop, date(year, 12, 31))
                gaps = _gaps(db, first, last, expected)
                if gaps.empty:
                    continue
                query = (gaps.need_adj_factor & gaps.session_adj_factor) | (
                    gaps.need_stk_limit_price & gaps.session_stk_limit_price
                )
                keys = gaps.loc[query]
                rejected = {}
                daily = _fetch(client, "daily", keys, expected, rejected)
                valid = _confirmed_bars(keys, daily)
                for name, report in reports.items():
                    needed = gaps.loc[gaps[f"need_{name}"]]
                    eligible = needed.loc[needed[f"session_{name}"]]
                    confirmed = eligible.loc[valid.reindex(eligible.index)]
                    refusals = {}
                    raw = _fetch(client, APIS[name], confirmed, expected, refusals)
                    patch = _confirmed_values(name, confirmed, daily.loc[confirmed.index], raw)
                    if not patch.empty:
                        pending.append(_stage(Path(tmp), source, report, year, patch))
                    remaining = needed.drop(index=patch.index)
                    report["missing_before"] += len(needed)
                    report["missing_session_keys"] += len(needed) - len(eligible)
                    report["unconfirmed_bars"] += len(eligible) - len(confirmed)
                    report["filled"] += len(patch)
                    report["unresolved"] += len(remaining)
                    if len(remaining):
                        report["unresolved_year"][str(year)] = len(remaining)
                        report["unresolved_market"].update(remaining.symbol.str[-2:].tolist())
                        report["unresolved_by_day"].update(
                            remaining.date.dt.strftime("%Y-%m-%d").value_counts().to_dict()
                        )
                    report["rejected_requests"].update(
                        f"daily.{rejected[code]}" for code in eligible.symbol.unique() if code in rejected
                    )
                    report["rejected_requests"].update(
                        f"{APIS[name]}.{reason}" for reason in refusals.values()
                    )
        for info in reports.values():
            info.update(complete=info["unresolved"] == 0, added_rows=info["filled"])
            info["rows_after"] += info["filled"]
            if info["added_rows"] + info["unresolved"] != info["missing_before"]:
                raise ValueError("Price member reconciliation failed")
        for staged, target in pending:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.link(staged, target)  # atomic append, never replace a pre-existing file
    return list(reports.values())
