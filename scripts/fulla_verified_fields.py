"""Add only supported missing values, preserving the existing rows, keys and available values.

This operation runs inside the standard disposable backfill. Never publish from
here. Only aggregated counts and method names enter the public job report.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series
from scripts import fulla_market_fields as market
from scripts import fulla_verified_filings as filings
from scripts.fulla_coverage import files_for, read
from scripts.fulla_panels import _metadata
from scripts.fulla_snapshot import partition_stats

QUOTES = {"bond_yield", "index_spot", "gold_price", "currency_exchange_rate", "index_valuation"}
GROUPS = {
    "verified_filings": filings.TARGETS,
    "verified_quotes": QUOTES | market.TARGETS,
}


def _number(frame, col):
    if col not in frame:
        return pd.Series(np.nan, index=frame.index)
    values = pd.to_numeric(frame[col], errors="coerce").astype(float)
    return values.where(np.isfinite(values))


def _direct(client, api, code, first, last, fields):
    """Single security, bounded pages and no choice between conflicting versions."""
    raw = client.pages(
        api,
        ts_code=code,
        start_date=first.strftime("%Y%m%d"),
        end_date=last.strftime("%Y%m%d"),
        fields=f"ts_code,trade_date,{fields}",
        limit=1000,
    )
    if raw.empty:
        return pd.DataFrame()
    days = parse_date_series(raw.trade_date)
    if not raw.ts_code.eq(code).fillna(False).all() or not days.between(first, last).all():
        raise ValueError(f"Unexpected {api} response scope")
    rows = raw.set_axis(days)
    return rows.loc[~rows.index.duplicated(keep=False)]


def _quotes(source, client, name, data, days):
    if name == "bond_yield":
        spread = _number(data, "yield_us_10y") - _number(data, "yield_us_2y")
        return {"yield_us_spread_10_2": (spread, "derived.us_10y_minus_2y.pp")}
    if name == "index_spot":
        close, previous = _number(data, "close"), _number(data, "pre_close")
        valid = previous.gt(0) & close.gt(0)
        valid &= np.isclose(close - previous, _number(data, "change"), rtol=1e-6, atol=0.0001)
        change = (close / previous.where(valid) - 1) * 100
        return {"change_pct": (change, "derived.same_index_close_over_previous.pct")}
    if name == "gold_price":
        calendar = read(source, "trading_calendar")
        if not {"date", "is_trading_day"} <= set(calendar):
            return {}
        # A missing or duplicated weekday cannot be treated as a closed market.
        dates = parse_date_series(calendar.date)
        flags = (
            calendar.is_trading_day.astype("string")
            .str.lower()
            .map({"1": True, "1.0": True, "true": True, "0": False, "0.0": False, "false": False})
            .set_axis(dates)
        )
        flags = flags.loc[~dates.duplicated(False).to_numpy() & dates.notna().to_numpy()]
        if flags.empty:
            return {}
        schedule = flags.reindex(pd.bdate_range(flags.index.min(), flags.index.max()))
        sessions = schedule.index[schedule.eq(True).fillna(False)]
        groups = schedule.isna().cumsum().reindex(sessions)
        previous_day = pd.Series(sessions, index=sessions).groupby(groups).shift()
        history = read(source, "gold_price")
        reference = _number(history, "gold_price_cny").set_axis(parse_date_series(history.date))
        reference = reference.loc[~reference.index.duplicated(keep=False)]
        prior = days.map(previous_day).map(reference)
        current = _number(data, "gold_price_cny")
        change = (current / prior.where(prior.gt(0) & current.gt(0)) - 1) * 100
        return {"gold_change_pct": (change, "derived.cny_gold_previous_mainland_session.pct")}
    if name == "currency_exchange_rate":
        raw = _direct(client, "fx_daily", "USDCNH.FXCM", days.min(), days.max(), "bid_close")
        rates = days.map(_number(raw, "bid_close"))
        return {"usd_cnh": (rates.where(rates.gt(0)), "fx_daily.USDCNH.FXCM.bid_close")}
    if name == "index_valuation":
        pe = pd.Series(np.nan, index=data.index)
        for code, rows in data.loc[days.notna()].groupby("index_code"):
            current = days.loc[rows.index]
            raw = _direct(client, "index_dailybasic", code, current.min(), current.max(), "pe,pb,pe_ttm")
            valid = np.isclose(_number(rows, "pe"), current.map(_number(raw, "pe")), rtol=1e-7)
            valid &= np.isclose(_number(rows, "pb"), current.map(_number(raw, "pb")), rtol=1e-7)
            pe.loc[rows.index] = current.map(_number(raw, "pe_ttm")).where(valid)
        return {"pe_ttm": (pe, "index_dailybasic.pe_ttm")}
    raise ValueError("Unrecognized quote table")


def _put(table, col, values, dtype, mask):
    """Preserve the existing Arrow values, including NaN, string and temporal columns."""
    new = pa.array(values, type=dtype, from_pandas=True)
    if col not in table.column_names:
        return table.append_column(col, new)
    old = table.column(col)
    if old.type != dtype:
        if pa.types.is_large_string(old.type) and pa.types.is_string(dtype):
            dtype = old.type
            new = new.cast(dtype)
        elif old.null_count != len(old) and not (
            pa.types.is_float32(old.type) and pa.types.is_float64(dtype)
        ):
            raise ValueError(f"Unexpected nonempty column type for {col}")
    if old.type != dtype and b"pandas" in (table.schema.metadata or {}):
        # Arrow set_column retains pandas' extension dtype. A former all-null
        # Int64 or string must not reinterpret newly verified doubles on read.
        meta = dict(table.schema.metadata)
        pandas = json.loads(meta[b"pandas"])
        pandas["columns"] = [c for c in pandas["columns"] if c["field_name"] != col]
        meta[b"pandas"] = json.dumps(pandas, allow_nan=False).encode()
        table = table.replace_schema_metadata(meta)
    return table.set_column(
        table.column_names.index(col), col, pc.if_else(pa.array(mask), new, old.cast(dtype))
    )


def _counts(paths, fields):
    counts = dict.fromkeys(fields, 0)
    for path in paths:
        for field, n in partition_stats(path, counts)["non_null"].items():
            counts[field] += n
    return counts


def verify_payload(root, partitions, report):
    """Check values and their provenance after unioning shards into annual partitions."""
    name = report["table"]
    fields = {f.name: f.dtype for f in DEFAULT_CONTRACTS.get(name).fields}
    expected = report["physical_counts"]
    paths = [root / part["path"] / "data.parquet" for part in partitions]
    if not paths or _counts(paths, expected) != expected:
        raise ValueError(f"Changed verified coverage for {name}")
    for path in paths:
        schema = pq.read_schema(path)
        for col in expected:
            typ = schema.field(col).type
            if fields.get(col) == "float64":
                valid = pa.types.is_float64(typ)
            else:
                valid = pa.types.is_string(typ) or pa.types.is_large_string(typ)
            if not (valid or pa.types.is_null(typ)):
                raise ValueError(f"Unexpected verified payload type for {name}.{col}")


def enrich(table, name, eligible, candidates, report):
    contract = DEFAULT_CONTRACTS.get(name)
    schema = {f.name: f for f in contract.fields}
    for field, (values, method) in candidates.items():
        if field in contract.storage_key or field not in schema or not method:
            raise ValueError("Invalid field target")
        if not values.index.equals(eligible.index):
            raise ValueError("Candidate row alignment mismatch")
        available = eligible.copy()
        for col in (field, *schema[field].aliases, f"_{field}_source"):
            if col in table.column_names:
                available &= table.column(col).is_null().to_numpy()
        if schema[field].dtype == "string":
            dtype = pa.string()
            valid = values.astype("string").str.strip()
            available &= valid.notna() & ~valid.isin(["", "-", "--"])
        elif schema[field].dtype == "float64":
            dtype = pa.float64()
            valid = pd.to_numeric(values, errors="raise").astype(float)
            available &= np.isfinite(valid)
        else:
            raise ValueError("Unsupported evidence column type")
        missing = int(eligible.sum())
        if field in table.column_names:
            missing = int((eligible & table[field].is_null().to_numpy()).sum())
        remaining = report.setdefault("remaining_null", {})
        remaining[field] = remaining.get(field, 0) + missing - int(available.sum())
        if not available.any():
            continue
        changed = int(available.sum())
        old_count = table[field].null_count if field in table.column_names else len(table)
        table = _put(table, field, valid.where(available), dtype, available)
        provenance = pd.Series(method, index=eligible.index, dtype="string").where(available)
        table = _put(table, f"_{field}_source", provenance, pa.string(), available)
        if old_count - table[field].null_count != changed:
            raise ValueError("Unexpected field coverage delta")
        report["filled"][field] = report["filled"].get(field, 0) + changed
        report["methods"][field] = method
    return table


def run(source, operation, start, stop, client):
    if start > stop:
        raise ValueError("Invalid verified field window")
    is_filing = operation == "verified_filings"
    day = "report_date" if is_filing else "date"
    engine = (
        filings.FilingFields(start, stop, client)
        if is_filing
        else market.MarketFields(source, start, stop, client)
    )
    results = []
    pending = []
    with TemporaryDirectory(dir=source, prefix=".verified-") as work:
        for name in sorted(GROUPS[operation]):
            paths = files_for(source, name)
            if not paths:
                continue
            report = _metadata(source, name)
            report.update(maintenance=operation, filled={}, methods={}, remaining_null={}, window_rows=0)
            staged_paths = {}
            for path in paths:
                file = pq.ParquetFile(path)
                if day not in file.schema_arrow.names:
                    continue
                days = parse_date_series(file.read(columns=[day]).to_pandas()[day])
                eligible = days.between(pd.Timestamp(start), pd.Timestamp(stop))
                if not eligible.any():
                    continue
                report["window_rows"] += int(eligible.sum())
                original = file.read()
                data = original.to_pandas().reset_index(drop=True)
                days = days.reset_index(drop=True)
                eligible = eligible.reset_index(drop=True)
                if name in QUOTES:
                    props = _quotes(source, client, name, data, days.where(eligible))
                else:
                    props = engine.candidates(name, data)
                result = enrich(original, name, eligible, props, report)
                if result is original:
                    continue
                staged = Path(work) / f"{len(pending)}.parquet"
                pq.write_table(result, staged, compression="zstd")
                reread = pq.ParquetFile(staged).read()
                if not reread.equals(result):
                    raise ValueError(f"Failed verified field readback for {name}")
                for field in props:
                    if field in report["filled"] and field in reread.column_names:
                        pandas_values = reread.select([field]).to_pandas()[field]
                        if (
                            not pa.array(pandas_values, from_pandas=True)
                            .cast(reread[field].type)
                            .equals(reread[field].combine_chunks())
                        ):
                            raise ValueError(f"Failed pandas readback for {name}.{field}")
                staged_paths[path] = staged
                pending.append((staged, path))
                report["replaced_files"].append(path.relative_to(source).as_posix())
            report["filled_values"] = sum(report["filled"].values())
            if not is_filing and engine.diagnostics.get(name):
                report["market_checks"] = engine.diagnostics[name]
            if report["filled"]:
                columns = set(report["filled"]) | {f"_{col}_source" for col in report["filled"]}
                report["physical_counts"] = _counts([staged_paths.get(p, p) for p in paths], columns)
            results.append(report)
        for staged, path in pending:
            os.replace(staged, path)
    return results
