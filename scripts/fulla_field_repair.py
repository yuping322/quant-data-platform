"""Repair missing ratios from published, consolidated reports in a disposable FullA tree.

PCF is price / cash flow, consistent with factor-compute's 1 / PCF cash-flow
yield. PEG here is a trailing, realised measure, never a forecast. Keep the
method and latest input disclosure beside each derived field. Never carry
forward an old complete result when a new incomplete filing becomes known.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_metrics import _replace
from scripts.fulla_panels import _metadata

METHODS = {
    "pcf_ratio": "derived.market_cap_over_operating_cf_ttm.v1",
    "peg_ratio": "derived.pe_ttm_over_parent_profit_ttm_yoy_pct.v1",
    "ap_turnover": "derived.operating_cost_ytd_over_mean_accounts_payable.v1",
}


def _dates(frame, key):
    return parse_date_series(frame[key]).astype("datetime64[ns]")


def _period(dates):
    # A December year end is divisible by four.
    return (dates.dt.year * 4 + dates.dt.quarter).astype("int64")


def _number(frame, key):
    if key not in frame:
        return pd.Series(np.nan, index=frame.index)
    values = pd.to_numeric(frame[key], errors="coerce").astype(float)
    return values.where(np.isfinite(values))


def _statements(source, name, fields, stop):
    keys = ["symbol", "report_date", "pub_date", "report_type"]
    parts = []
    for path in files_for(source, name):
        file = pq.ParquetFile(path)
        cols = file.schema_arrow.names
        if set(keys) <= set(cols):
            parts.append(file.read(columns=keys + [c for c in fields if c in cols]).to_pandas())
    if not parts:
        return pd.DataFrame()
    data = pd.concat(parts, ignore_index=True)
    reports = _dates(data, "report_date")
    disclosed = _dates(data, "pub_date")
    valid = (
        _number(data, "report_type").eq(1)
        & reports.dt.is_quarter_end
        & disclosed.between(reports, pd.Timestamp(stop))
        & data.symbol.astype("string").str.strip().ne("")
    )
    result = pd.DataFrame(
        {
            "symbol": data.symbol.loc[valid].astype("string"),
            "period": _period(reports.loc[valid]),
            "disclosed": disclosed.loc[valid],
        }
    )
    key = ["symbol", "period", "disclosed"]
    for field in fields:
        result[field] = _number(data, field)
        # Do not pick a winner across conflicting same-day revisions. Retain
        # an invalidation event so an old, now disputed number cannot leak in.
        conflict = result.groupby(key)[field].transform("nunique") > 1
        result.loc[conflict, field] = np.nan
    return result.groupby(key, as_index=False).first().sort_values("disclosed")


def _ttm(known, period):
    current = known.get(period, np.nan)
    if not period % 4:
        return current
    return current + known.get(period - period % 4, np.nan) - known.get(period - 4, np.nan)


def _timeline(data, field, growth=False):
    if data.empty:
        return pd.DataFrame()
    rows = []
    known: dict[int, float] = {}
    previous = None
    for symbol, period, day, value in data.sort_values(["symbol", "disclosed", "period"])[
        ["symbol", "period", "disclosed", field]
    ].itertuples(index=False, name=None):
        if symbol != previous:
            known = {}
            previous = symbol
            latest = period
        latest = max(latest, period)
        known[period] = value
        amount = _ttm(known, latest)
        if growth:
            prior = _ttm(known, latest - 4)
            amount = (amount / prior - 1) * 100 if amount > prior > 0 else np.nan
        rows.append((symbol, day, latest, amount))
    changes = pd.DataFrame(rows, columns=["symbol", "disclosed", "period", "denominator"])
    changes["symbol"] = changes.symbol.astype("string")
    return changes.drop_duplicates(["symbol", "disclosed"], keep="last").sort_values("disclosed")


def _asof(keys, events, *, daily=False):
    return pd.merge_asof(
        keys.sort_values("day"),
        events,
        by=["symbol"] if daily else ["symbol", "period"],
        left_on="day",
        right_on="disclosed",
        allow_exact_matches=not daily,
    ).set_index("row")


def _market_cap(source):
    """Use independent, same-day daily_basic.total_mv (10k CNY) to verify old archives."""
    paths = [str(path) for path in files_for(source, "daily_basic")]

    @lru_cache(maxsize=1)
    def reference(year):
        if not paths:
            return pd.Series(dtype=float)
        with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
            raw = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
            if not {"symbol", "date", "total_mv"} <= set(raw.columns):
                return pd.Series(dtype=float)
            table = (
                raw.project(
                    "symbol, coalesce(try_cast(date::varchar AS date), "
                    "try_strptime(date::varchar, '%Y%m%d')::date) AS day, total_mv"
                )
                .filter(f"year(day) = {int(year)}")
                .df()
            )
        table["day"] = _dates(table, "day")
        table["symbol"] = table.symbol.astype("string")
        values = _number(table, "total_mv").set_axis(pd.MultiIndex.from_frame(table[["symbol", "day"]]))
        return values.loc[~values.index.duplicated(keep=False)] * 10_000.0

    def verify(keys, market_cap):
        valid = pd.Series(False, index=keys.index)
        for year, part in keys.groupby(keys.day.dt.year):
            totals = reference(year)
            if not totals.empty:
                found = totals.reindex(pd.MultiIndex.from_frame(part[["symbol", "day"]]))
                valid.loc[part.index] = np.isclose(market_cap.loc[part.index], found, rtol=1e-7)
        return valid

    return verify


def _valuations(data, days, inputs):
    keys = pd.DataFrame({"symbol": data.symbol.astype("string"), "day": days, "row": data.index})
    for field, numerator in (("pcf_ratio", "market_cap"), ("peg_ratio", "pe_ttm")):
        events = inputs[field]
        if events.empty or numerator not in data:
            continue
        available = _asof(keys, events, daily=True)
        # Do not reuse an entire prior year's stale report across a data outage.
        valid = _period(available.day) - available.period < 4
        top = _number(data, numerator)
        if field == "pcf_ratio":
            top = top.where(inputs["verify"](keys, top))
        bottom = available.denominator
        ratio = top.where(top > 0) / bottom.where(valid & bottom.ne(0))
        yield field, ratio, available.disclosed


def _payables(data, days, inputs):
    income, balances = inputs["income"], inputs["balances"]
    if income.empty or balances.empty:
        return
    # A quarterly indicator may use only reports known on its own pub_date.
    # Match the opening balance to the preceding fiscal year end, not Q-1.
    keys = pd.DataFrame(
        {
            "symbol": data.symbol.astype("string"),
            "day": _dates(data, "pub_date"),
            "period": _period(days),
            "row": data.index,
        }
    )
    costs = _asof(keys, income)
    closing = _asof(keys, balances)
    opening = _asof(keys.assign(period=days.dt.year.astype("int64") * 4), balances)
    start = opening.accounts_payable
    end = closing.accounts_payable
    denominator = (start + end) / 2
    valid = (costs.operating_cost >= 0) & (start >= 0) & (end >= 0) & (denominator > 0)
    ratio = costs.operating_cost / denominator.where(valid)
    disclosed = pd.concat([df.disclosed for df in (costs, closing, opening)], axis=1).max(axis=1)
    yield "ap_turnover", ratio, disclosed


def _repair(table, info, start, stop, inputs, incremental):
    daily = info["table"] == "stock_valuation"
    data = table.to_pandas().reset_index(drop=True)
    dates = _dates(data, "date" if daily else "report_date")
    if "pub_date" not in data:
        return table
    pub = _dates(data, "pub_date")
    window = pub if incremental and not daily else dates
    eligible = window.between(pd.Timestamp(start), pd.Timestamp(stop))
    eligible &= data.symbol.astype("string").str.strip().ne("")
    eligible &= pub.eq(dates) if daily else dates.dt.is_quarter_end & pub.between(dates, pd.Timestamp(stop))
    if not eligible.any():
        return table
    calculate = _valuations if daily else _payables
    for field, values, disclosed in calculate(data.loc[eligible], dates.loc[eligible], inputs):
        original = _number(data, field)
        missing = data[field].isna() if field in data else pd.Series(True, index=data.index)
        fill = missing & np.isfinite(values.reindex(data.index))
        if not fill.any():
            continue
        if field in data and (original.isna() & ~missing).any():
            raise ValueError(f"Invalid existing {field}, refusing lossy conversion")
        provenance = f"_{field}_source"
        visibility = f"_{field}_pub_date"
        sources = data.reindex(columns=[provenance])[provenance].astype("string")
        known = _dates(data, visibility) if visibility in data else pd.Series(pd.NaT, index=data.index)
        original.loc[fill] = values.reindex(data.index[fill])
        sources.loc[fill] = METHODS[field]
        known.loc[fill] = disclosed.reindex(data.index[fill])
        table = _replace(table, field, original, pa.float64())
        table = _replace(table, provenance, sources, pa.string())
        table = _replace(table, visibility, known, pa.date32())
        info["filled"][field] += int(fill.sum())
    return table


def run(source: Path, start, stop, client=None, *, incremental=False, tables=None, new_files=None):
    """Use only accepted source events; no SDK, live quote or current-universe lookups."""
    if start > stop:
        raise ValueError("Invalid repair interval")
    targets = {"fina_indicator", "stock_valuation"}
    tables = targets if tables is None else set(tables)
    if not tables <= targets:
        raise ValueError("Unsupported field repair table")
    allowed = None if new_files is None else {Path(path).absolute() for path in new_files}
    targets_by_table = {
        name: [p for p in files_for(source, name) if allowed is None or p.absolute() in allowed]
        for name in tables
    }
    tables = {name for name, paths in targets_by_table.items() if paths}
    if not tables:
        return []
    income = _statements(source, "financial_income", ["operating_cost", "net_profit_parent"], stop)
    inputs = {"income": income}
    if "fina_indicator" in tables:
        inputs["balances"] = _statements(source, "financial_balance", ["accounts_payable"], stop)
    if "stock_valuation" in tables:
        cash = _statements(source, "financial_cashflow", ["operating_cf"], stop)
        inputs["pcf_ratio"] = _timeline(cash, "operating_cf")
        inputs["peg_ratio"] = _timeline(income, "net_profit_parent", growth=True)
        inputs["verify"] = _market_cap(source)
    reports = []
    with TemporaryDirectory(dir=source, prefix=".fields-") as work:
        pending: list[tuple[Path, Path]] = []
        for name, fields in (
            ("stock_valuation", ("pcf_ratio", "peg_ratio")),
            ("fina_indicator", ("ap_turnover",)),
        ):
            if name not in tables:
                continue
            paths = targets_by_table[name]
            info = _metadata(source, name)
            info.update(
                maintenance="field_repair",
                filled=dict.fromkeys(fields, 0),
                methods={key: METHODS[key] for key in fields},
            )
            for path in paths:
                file = pq.ParquetFile(path)
                if incremental:
                    day = "date" if name == "stock_valuation" else "pub_date"
                    if day not in file.schema_arrow.names:
                        continue
                    dates = _dates(file.read(columns=[day]).to_pandas(), day)
                    if not dates.between(pd.Timestamp(start), pd.Timestamp(stop)).any():
                        continue
                original = file.read()
                result = _repair(original, info, start, stop, inputs, incremental)
                if result is original:
                    continue
                staged = Path(work) / f"{len(pending)}.parquet"
                pq.write_table(result, staged, compression="zstd")
                if not pq.ParquetFile(staged).read().equals(result):
                    raise ValueError(f"Failed field repair readback for {name}")
                pending.append((staged, path))
                info["replaced_files"].append(path.relative_to(source).as_posix())
            reports.append(info)
        for staged, path in pending:
            os.replace(staged, path)
    return reports
