"""Append missing FullA daily_basic cross sections without replacing observed values."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.storage._parquet import write_atomic_parquet
from scripts.fulla_coverage import files_for
from scripts.fulla_snapshot import digest
from scripts.fulla_supplement import normalize_daily_basic

_METRICS = ("turnover_rate", "turnover_rate_f", "circ_mv", "pb")
# daily_basic and stock_daily can have slightly different populations. Test the
# actual intersection, so an unrelated or truncated cross section cannot pass.
_MIN_COVERAGE = 0.98


def _view(db, name, paths):
    table = db.read_parquet([str(p) for p in paths], union_by_name=True, hive_partitioning=False)
    columns = ["trim(symbol::varchar) AS symbol", "date::date AS day"]
    if name == "daily_basic":
        columns.extend(_METRICS)
    table.project(", ".join(columns)).create_view(name)
    if db.execute(f"SELECT 1 FROM {name} WHERE day IS NULL OR coalesce(symbol,'')='' LIMIT 1").fetchall():
        raise ValueError(f"{name}: invalid key")


def _year(db, name, start, end):
    """Keep only one year's projected keys and required metrics in memory."""
    result = db.execute(f"SELECT * FROM {name} WHERE day BETWEEN ? AND ?", [start, end]).df()
    if result.duplicated(["symbol", "day"]).any():
        raise ValueError(f"{name}: duplicate key")
    return {day.date(): frame.set_index("symbol") for day, frame in result.groupby("day")}


def _fetch(client, day, schema):
    stamp = day.strftime("%Y%m%d")
    raw = client.pages("daily_basic", trade_date=stamp, limit=5000, max_pages=4)
    required = {"ts_code", "trade_date", *_METRICS}
    if raw.empty or not required.issubset(raw.columns):
        raise ValueError(f"daily_basic {day}: empty or missing required fields")
    if not raw.trade_date.astype("string").str.replace("-", "", regex=False).eq(stamp).fillna(False).all():
        raise ValueError(f"daily_basic {day}: unexpected date")
    raw = raw.copy()
    raw["ts_code"] = raw.ts_code.astype("string").str.strip()
    if raw.ts_code.fillna("").eq("").any() or raw.ts_code.duplicated().any():
        raise ValueError(f"daily_basic {day}: invalid or duplicate symbol")
    frame = normalize_daily_basic(raw).assign(date=day, _source="daily_basic")
    frame = frame[[c for c in schema if c in frame]].copy()
    numeric = [c for c in frame if schema[c] == "float64"]
    frame[numeric] = frame[numeric].apply(pd.to_numeric, errors="raise").astype("float64")
    if (
        np.isinf(frame[numeric].to_numpy()).any()
        or frame.circ_mv.le(0).any()
        or frame[["turnover_rate", "turnover_rate_f"]].lt(0).any().any()
    ):
        raise ValueError(f"daily_basic {day}: invalid values")
    return frame.set_index("symbol")


def _covered(frame, expected):
    if frame is None or frame.empty:
        return False
    quoted = frame.loc[frame.index.isin(expected)]
    valid = quoted.circ_mv.gt(0) & quoted.turnover_rate.ge(0) & quoted.turnover_rate_f.ge(0)
    return valid.sum() >= len(expected) * _MIN_COVERAGE and quoted.pb.notna().any()


def _strict_mainland(frame, expected):
    """For an explicit SH/SZ scope, require every SH/SZ key and track unverified BJ rows."""
    if frame is None or frame.empty:
        return None
    exchanges = expected.str.extract(r"^\d{6}\.(SH|SZ|BJ)$", expand=False)
    if exchanges.hasnans or not {"SH", "SZ"}.issubset(exchanges):
        raise ValueError("daily_basic: unexpected exchanges")
    matched = frame.reindex(expected)
    valid = (matched.circ_mv.gt(0) & matched.turnover_rate.ge(0) & matched.turnover_rate_f.ge(0)).fillna(
        False
    )
    for exchange in ("SH", "SZ"):
        selected = exchanges == exchange
        if not valid[selected].all() or not matched.pb[selected].notna().any():
            return None
    return int((~valid[exchanges == "BJ"]).sum())


def backfill_daily_basic(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
    start_date: date | None = None,
    end_date: date | None = None,
    require_sh_sz: bool = False,
) -> dict[str, Any]:
    """Use published stock sessions as the denominator, never today's static universe."""
    first = max(date(start_year, 1, 1), start_date or date.min)
    stop = min(date(end_year, 12, 31), observed, end_date or date.max)
    prices = files_for(source, "stock_daily")
    if not prices or first > stop:
        raise ValueError("daily_basic: missing stock_daily or invalid interval")
    previous = files_for(source, "daily_basic")
    contract = DEFAULT_CONTRACTS.get("daily_basic")
    schema = {field.name: field.dtype for field in contract.fields}
    layer = previous[0].relative_to(source).parts[0] if previous else contract.metadata["storage_layer"]
    table_path = f"{layer}/daily_basic"
    folder = source / table_path
    before = added = sessions = fetched = 0
    latest = None
    counts = dict.fromkeys(_METRICS, 0)
    files = []
    missing_bj = {}

    def sufficient(frame, expected, day):
        if not require_sh_sz:
            return _covered(frame, expected)
        missing = _strict_mainland(frame, expected)
        if missing is None:
            return False
        missing_bj.pop(day.isoformat(), None)
        if missing:
            missing_bj[day.isoformat()] = missing
        return True

    # Validate the entire request before exposing any newly staged months.
    with (
        TemporaryDirectory(dir=source, prefix=".daily-basic-") as tmp,
        duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db,
    ):
        _view(db, "stock_daily", prices)
        if previous:
            _view(db, "daily_basic", previous)
            metrics = ", ".join(f"count({col})" for col in _METRICS)
            before, latest, *values = db.execute(
                f"SELECT count(*), max(day), {metrics} FROM daily_basic"
            ).fetchall()[0]
            counts = dict(zip(_METRICS, values, strict=True))

        for year in range(first.year, stop.year + 1):
            start, end = max(first, date(year, 1, 1)), min(stop, date(year, 12, 31))
            bars = _year(db, "stock_daily", start, end)
            known = _year(db, "daily_basic", start, end) if previous else {}
            sessions += len(bars)
            for month in range(1, 13):
                parts = []
                for day in sorted(d for d in bars if d.month == month):
                    expected = bars[day].index
                    old = known.get(day)
                    if sufficient(old, expected, day):
                        continue
                    fresh = _fetch(client, day, schema)
                    fetched += 1
                    if not sufficient(fresh, expected, day):
                        raise ValueError(f"daily_basic {day}: insufficient stock_daily coverage")
                    if old is not None:
                        fresh = fresh.loc[~fresh.index.isin(old.index)]
                        merged = pd.concat([old[list(_METRICS)], fresh[list(_METRICS)]])
                        if not sufficient(merged, expected, day):
                            raise ValueError(f"daily_basic {day}: incomplete existing rows require revision")
                    parts.append(fresh.sort_index().reset_index())
                    latest = max(day, latest) if latest else day
                if not parts:
                    continue
                block = pd.concat(parts, ignore_index=True)
                added += len(block)
                for col in counts:
                    counts[col] += int(block[col].count())
                path = Path(tmp) / f"backfill_{year}_{month:02}.parquet"
                write_atomic_parquet(block, path, schema=schema)
                files.append((path, folder / f"{path.stem}_{digest(path)[:24]}.parquet"))
        if not sessions:
            raise ValueError("daily_basic: no stock_daily sessions in range")
        if files:
            folder.mkdir(exist_ok=True, parents=True)
            for path, target in files:
                os.link(path, target)  # atomic and cannot overwrite an existing file

    return {
        "table": "daily_basic",
        "status": "ok",
        "table_path": table_path,
        "rows_before": before,
        "rows_after": before + added,
        "added_rows": added,
        "sessions": sessions,
        "scope": "SH_SZ_complete" if require_sh_sz else "reference_98pct",
        "unverified_bj_by_day": missing_bj,
        "fetched_sessions": fetched,
        "latest": latest.isoformat(),
        "non_null_pct": {col: round(n * 100 / (before + added), 2) for col, n in counts.items()},
        "replaced_files": [],
    }
