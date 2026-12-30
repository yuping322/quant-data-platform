"""Date-bounded metrics repair for a disposable FullA compatibility tree.

Do not infer units from magnitudes or from a filename. Both fractional and
percentage-point producers have written FullA archives. Compare to an
independent, dated observation and keep the original value if unresolved.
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

from qdata.providers.tushare import _normalize_block_trade, _normalize_north_money
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_panels import _metadata
from scripts.fulla_sessions import UNIT_VERSION


def _reference(source, name):
    """Keep at most one year of the dated denominator in memory."""
    paths = [str(path) for path in files_for(source, name)]
    requested = ["turnover_rate"] if name == "daily_basic" else ["close"]

    @lru_cache(maxsize=1)
    def year(number):
        if not paths:
            return pd.DataFrame()
        with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
            relation = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
            cols = [c for c in requested if c in relation.columns]
            if not cols:
                return pd.DataFrame()
            projected = relation.filter(f"year(date::date) = {int(number)}").project(
                ", ".join(["symbol", "date::date AS day", *cols])
            )
            if name == "stock_daily" and "adjust" in relation.columns:
                projected = relation.filter(f"year(date::date) = {int(number)} AND adjust = 'none'").project(
                    "symbol, date::date AS day, close"
                )
            block = projected.df().set_index(["symbol", "day"])
            if not block.index.is_unique:
                raise ValueError(f"Duplicate {name} reference key for {number}")
            return block

    def lookup(frame, dates, mask, column):
        result = pd.Series(np.nan, index=frame.index)
        for number, days in dates.loc[mask].groupby(dates.dt.year):
            block = year(number)
            if column not in block:
                continue
            keys = pd.MultiIndex.from_arrays([frame.symbol.loc[days.index], days])
            result.loc[days.index] = block[column].reindex(keys).to_numpy()
        return result

    return lookup


def _source_window(client, name, period, start, stop):
    first = max(start, period.start_time.date())
    last = min(stop, period.end_time.date())
    api = "moneyflow_hsgt" if name == "north_money" else "block_trade"
    raw = client.pages(api, start_date=first.strftime("%Y%m%d"), end_date=last.strftime("%Y%m%d"), limit=1000)
    if raw.empty:
        return raw
    days = parse_date_series(raw.trade_date, errors="raise")
    if not days.between(pd.Timestamp(first), pd.Timestamp(last)).all():
        raise ValueError(f"{api}: unexpected reference dates")
    if name == "north_money":
        if days.duplicated().any():
            raise ValueError("Duplicate Connect session")
        return _normalize_north_money(raw)
    return _normalize_block_trade(raw)


def _scale(frame, refs, fields, multiplier):
    """Only convert where every present observation matches the same source scale."""
    raw = np.ones(len(frame), dtype=bool)
    same = raw.copy()
    present = ~raw
    for key in fields:
        value = pd.to_numeric(frame[key], errors="raise").to_numpy(float, na_value=np.nan)
        expected = refs.reindex(columns=[key])[key].to_numpy(float, na_value=np.nan)
        null = np.isnan(value)
        present |= ~null
        raw &= null | np.isclose(value * multiplier, expected, rtol=1e-7, atol=1e-10)
        same &= null | np.isclose(value, expected, rtol=1e-7, atol=1e-10)
    return pd.Series(np.select([present & same, present & raw], [1.0, multiplier], np.nan), index=frame.index)


def _resolve(name, frame, dates, todo, fields, lookup, window):
    scale = pd.Series(np.nan, index=frame.index)
    if name == "stock_valuation":
        reference = lookup(frame, dates, todo, "turnover_rate").to_frame("turnover_ratio")
        scale.loc[todo] = _scale(frame.loc[todo], reference.loc[todo], fields, 0.01)
        return scale
    for period, days in dates.loc[todo].groupby(dates.dt.to_period("M")):
        ref = window(name, period)
        if ref.empty:
            continue
        rows = frame.loc[days.index].copy()
        rows["date"] = days.dt.strftime("%Y-%m-%d")
        if name == "north_money":
            aligned = ref.set_index("date").reindex(rows.date)
            scale.loc[days.index] = _scale(rows, aligned, fields, 1e6)
        else:
            # Exchange ordering (rank) can change. Require a unique scale
            # across all matching trades, even for repeated identical seats.
            keys = ["date", "symbol", "price"]
            keys.extend(c for c in ("buyer_broker", "seller_broker") if c in rows and c in ref)
            pairs = rows[keys + fields].assign(_row=days.index).merge(ref, on=keys, suffixes=("", "_ref"))
            if pairs.empty:
                continue
            aligned = pairs[[f"{k}_ref" for k in fields]].rename(columns=lambda k: k.removesuffix("_ref"))
            matches = _scale(pairs, aligned, fields, 1e4).groupby(pairs._row)
            unique = matches.first().where(matches.nunique() == 1)
            scale.loc[unique.index] = unique
    return scale


def _replace(table, field, values, dtype):
    column = pa.array(values, type=dtype, from_pandas=True)
    if field not in table.column_names:
        return table.append_column(field, column)
    return table.set_column(table.column_names.index(field), field, column)


def enrich_history(source: Path, start, stop, client=None):
    """Enrich from actual dated references, preserving all rows and unrelated columns."""
    if start > stop:
        raise ValueError("Invalid repair interval")

    @lru_cache(maxsize=12)
    def window(name, period):
        if client is None:
            return pd.DataFrame()
        return _source_window(client, name, period, start, stop)

    basics = _reference(source, "daily_basic")
    prices = _reference(source, "stock_daily")
    reports = []
    with TemporaryDirectory(dir=source, prefix=".metrics-") as work:
        pending = []
        for name in ("stock_daily", "stock_valuation", "block_trade", "north_money"):
            paths = files_for(source, name)
            if not paths:
                continue
            info = _metadata(source, name)
            info.update(maintenance="metrics", filled={}, converted_rows=0, unverified_unit_rows=0)
            if name == "stock_valuation":
                info["pub_date_semantics"] = "valuation session date, after close only"
            reports.append(info)
            for path in paths:
                table = pq.ParquetFile(path).read().replace_schema_metadata(None)
                data = table.to_pandas()
                dates = parse_date_series(data.date, errors="raise")
                included = dates.between(pd.Timestamp(start), pd.Timestamp(stop))
                if not included.any():
                    continue
                updates = {}
                if name == "stock_daily":
                    updates["turnover_rate"] = basics(data, dates, included, "turnover_rate")
                if name == "stock_valuation":
                    # This is the existing FullA daily valuation convention.
                    # A dated valuation is not a timestamped corporate filing.
                    updates["pub_date"] = dates
                if name == "block_trade":
                    close = prices(data, dates, included, "close")
                    if "close" in data:
                        close = pd.to_numeric(data.close, errors="raise").fillna(close)
                    updates["close"] = close.where(close.gt(0))
                    updates["premium_rate"] = (data.price / updates["close"] - 1.0) * 100

                changed = False
                for key, reference in updates.items():
                    old = data.reindex(columns=[key])[key]
                    fill = included & old.isna() & reference.notna()
                    if not fill.any():
                        continue
                    if key == "pub_date":
                        values = parse_date_series(old, errors="raise").where(~fill, reference)
                        dtype = pa.date32()
                    else:
                        values = pd.to_numeric(old, errors="raise").astype(float).where(~fill, reference)
                        dtype = pa.float64()
                    table = _replace(table, key, values, dtype)
                    info["filled"][key] = info["filled"].get(key, 0) + int(fill.sum())
                    changed = True

                fields = {
                    "stock_daily": [],
                    "stock_valuation": ["turnover_ratio"],
                    "block_trade": ["amount", "volume"],
                    "north_money": [c for c in data if c.endswith("net_inflow")],
                }[name]
                fields = [key for key in fields if key in data]
                if fields:
                    versions = data.reindex(columns=["_unit_version"])["_unit_version"].astype("string")
                    todo = included & versions.isna() & data[fields].notna().any(axis=1)
                    scale = _resolve(name, data, dates, todo, fields, basics, window)
                    verified = scale.notna()
                    convert = verified & scale.ne(1.0)
                    info["converted_rows"] += int(convert.sum())
                    info["unverified_unit_rows"] += int((todo & ~verified).sum())
                    if convert.any():
                        for key in fields:
                            values = pd.to_numeric(data[key], errors="raise").astype(float)
                            table = _replace(table, key, values * scale.fillna(1.0), pa.float64())
                    if verified.any():
                        versions.loc[verified] = UNIT_VERSION
                        table = _replace(table, "_unit_version", versions, pa.string())
                        changed = True
                if not changed:
                    continue
                target = Path(work) / f"{len(pending)}.parquet"
                pq.write_table(table, target, compression="zstd")
                if not pq.ParquetFile(target).read().equals(table):
                    raise ValueError(f"Failed metrics readback for {name}")
                pending.append((target, path))
                info["replaced_files"].append(path.relative_to(source).as_posix())
        # No compatibility mutation until the complete requested set has been checked.
        for target, path in pending:
            os.replace(target, path)
    return reports
