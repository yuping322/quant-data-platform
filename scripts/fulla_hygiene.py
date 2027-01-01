"""Prepare date-bounded corrections in a disposable FullA compatibility tree.

Only the regular backfill publisher may create a new canonical snapshot.
No original observation, including a disputed or superseded filing, is dropped.
"""

from __future__ import annotations

import os
from functools import lru_cache, partial
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.contracts.overlay import SHAREHOLDER_DISCLOSURES
from qdata.providers._free_utils import is_valid_secucode
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_filing_resolution import _company_holders, _holder_payload
from scripts.fulla_panels import _metadata
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_snapshot import digest

HOLDER_APIS = {
    "shareholder": "stk_holdernumber",
    "top_shareholders": "top10_holders",
    "top10_float_shareholders": "top10_floatholders",
}
DIVIDENDS = ("dividend", "dividend_detail")
QUOTES = ("convert_bond_hist", "commodity_futures_daily")
SUPPORTED_DATASETS = ("stock_valuation", *HOLDER_APIS, *DIVIDENDS, *QUOTES)


def _duplicates(paths, name):
    """Protect every business key which already has another observation in any shard."""
    keys = DEFAULT_CONTRACTS.get(name).business_key
    columns = []
    for key in keys:
        if key.endswith("date"):
            columns.append(
                f"""coalesce(strftime(try_cast("{key}"::VARCHAR AS DATE), '%Y%m%d'),
                        regexp_extract(trim("{key}"::VARCHAR), '^([0-9]{{8}})([.]0+)?$', 1)) AS "{key}" """
            )
        elif key == "rank":
            columns.append("rank::BIGINT::VARCHAR AS rank")
        else:
            columns.append(f'trim("{key}"::VARCHAR) AS "{key}"')
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        rows = db.read_parquet([str(p) for p in paths], union_by_name=True, hive_partitioning=False)
        return set(
            rows.project(", ".join(columns))
            .query("observed", "SELECT * FROM observed GROUP BY ALL HAVING count(*) > 1")
            .fetchall()
        )


def _ambiguous(frame, name, duplicates):
    keys = DEFAULT_CONTRACTS.get(name).business_key
    values = frame.reindex(columns=keys).astype("string")
    for key in keys:
        if key.endswith("date"):
            values[key] = parse_date_series(frame[key]).dt.strftime("%Y%m%d")
        elif key == "rank":
            values[key] = values[key].str.replace(r"\.0+$", "", regex=True)
        else:
            values[key] = values[key].str.strip().replace("", pd.NA)
    mask = values.isna().any(axis=1)
    if duplicates:
        mask |= pd.MultiIndex.from_frame(values).isin(duplicates)
    return mask


def _dividend_dates(raw, row, report):
    """A schedule or ex-date is never evidence of an announcement date."""
    required = {"ts_code", "end_date", "ex_date", "ann_date"}
    if not required.issubset(raw) or not raw.ts_code.eq(row.symbol).fillna(False).all():
        return []
    ex = parse_date_series([row.ex_date]).iloc[0]
    match = parse_date_series(raw.end_date).eq(report) & parse_date_series(raw.ex_date).eq(ex)
    fields = {
        "cash_dividend": "cash_div_tax",
        "stock_dividend": "stk_div",
        "cash_div": "cash_div",
        "stock_div": "stk_div",
        "transfer_div": "stk_co_rate",
        "bonus_distribution": "stk_bo_rate",
    }
    observed = [key for key in fields if pd.notna(row.get(key))]
    if not observed or not any(float(row[key]) > 0 for key in observed):
        return []
    for key in observed:
        source = fields[key]
        if source not in raw:
            return []
        match &= pd.to_numeric(raw[source], errors="raise").eq(float(row[key]))
    if pd.notna(row.get("record_date")):
        if "record_date" not in raw:
            return []
        match &= parse_date_series(raw.record_date).eq(parse_date_series([row.record_date]).iloc[0])
    dates = parse_date_series(raw.ann_date)
    return list(dates.loc[match & dates.between(report, ex)].drop_duplicates())


def _holder_dates(raw, name, rows, report):
    if raw.empty or not raw.symbol.eq(rows.symbol.iloc[0]).fillna(False).all():
        return []
    fields = [
        c
        for c in DEFAULT_CONTRACTS.get(name).field_names
        if c not in {"symbol", "report_date", "pub_date", "_source"}
    ]
    expected = _holder_payload(rows, fields)
    metric = "num_shareholders" if name == "shareholder" else "holding_shares"
    if not expected[metric].gt(0).all():
        return []
    raw = raw.loc[parse_date_series(raw.report_date).eq(report)]
    return [
        day
        for day, values in raw.groupby(parse_date_series(raw.pub_date))
        if day >= report and _holder_payload(values, fields).equals(expected)
    ]


def _lookup(client):
    """Cache by actual request shape, not by the report being checked.

    A stock's holder count and dividend queries return all report periods.
    Only the top-holder endpoints require a period in each company query.
    """
    failures = 0

    @lru_cache(maxsize=8192)
    def fetch(name, *, symbol, period):
        if client is None or not is_valid_secucode(symbol):
            return pd.DataFrame()
        try:
            if name in DIVIDENDS:
                return client.pages("dividend", ts_code=symbol, limit=1000)
            return _company_holders(
                name, HOLDER_APIS[name], partial(client.pages, limit=1000), symbol, period
            )
        except Exception:
            return None

    reader = SimpleNamespace(pages=fetch, parallel_pages=getattr(client, "parallel_pages", False) is True)

    def lookup(name, requests):
        nonlocal failures
        if failures >= 3:
            return
        params = ({"symbol": symbol, "period": period} for symbol, period in requests)
        for key, raw in zip(requests, ordered_pages(reader, name, params), strict=True):
            if raw is None:
                failures += 1
                if failures >= 3:
                    break
                continue
            failures = 0
            if not raw.empty:
                yield key, raw

    return lookup


def _announcements(name, data, mask, field, stop, lookup):
    revised = pd.Series(pd.NaT, index=data.index, dtype="datetime64[ns]")
    keys = ["symbol", "report_date", field]
    if name in DIVIDENDS:
        keys.append("ex_date")
    candidates = data.loc[mask]
    reports = parse_date_series(candidates.report_date)
    per_period = name in ("top_shareholders", "top10_float_shareholders")
    requests = list(dict.fromkeys(
        (str(symbol), period if per_period else "")
        for symbol, period in zip(candidates.symbol, reports.dt.strftime("%Y%m%d"), strict=True)
    ))
    inputs = dict(lookup(name, requests))
    for _, rows in candidates.groupby(keys, dropna=False):
        row = rows.iloc[0]
        report = reports.loc[rows.index[0]]
        raw = inputs.get((str(row.symbol), report.strftime("%Y%m%d") if per_period else ""))
        if raw is None:
            continue
        try:
            if name in DIVIDENDS:
                if len(rows) != 1:
                    continue
                dates = _dividend_dates(raw, row, report)
            else:
                dates = _holder_dates(raw, name, rows, report)
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
            continue
        if len(dates) == 1 and dates[0].date() <= stop:
            revised.loc[rows.index] = dates[0]
    return revised.dropna()


def _patches(name, data, start, stop, lookup, duplicates):
    """Return sparse replacement cells, evidence rows, and unresolved observations."""
    day = DEFAULT_CONTRACTS.get(name).partition_spec
    empty = pd.Series(False, index=data.index)
    if day not in data:
        return {}, empty, empty
    dates = parse_date_series(data[day])
    window = dates.between(pd.Timestamp(start), pd.Timestamp(stop))
    if not window.any():
        return {}, empty, empty
    if name in QUOTES:
        if "close" not in data:
            return {}, empty, empty
        columns = ["open", "high", "low"]
        prices = data.reindex(columns=columns).apply(pd.to_numeric, errors="coerce")
        invalid = window & prices.le(0).any(axis=1)
        close = pd.to_numeric(data.close, errors="coerce")
        allowed = invalid & np.isfinite(close) & close.gt(0)
        if name == "convert_bond_hist":
            # A traded bond with invalid prices is a dispute, not an untraded session.
            turnover = data.reindex(columns=["volume", "amount"]).apply(pd.to_numeric, errors="coerce")
            allowed &= prices.eq(0).fillna(False).all(axis=1) & turnover.eq(0).fillna(False).all(axis=1)
        fixes = {}
        for col in columns:
            fix = allowed & prices[col].le(0)
            if fix.any():
                fixes[col] = pd.Series(None, index=data.index[fix], dtype=object)
        return fixes, invalid, invalid & ~allowed
    if name == "stock_valuation":
        # The contract defines a daily close observation, with an intraday
        # knowledge-time guard at 16:00. Never change a dated revision.
        eligible = window & data.reindex(columns=["pub_date"]).pub_date.isna()
        if not eligible.any():
            return {}, empty, empty
        ambiguous = _ambiguous(data.loc[eligible], name, duplicates())
        changes = dates.loc[ambiguous.index[~ambiguous]]
        held = eligible & ~data.index.isin(changes.index)
        return {"pub_date": changes} if len(changes) else {}, held, held
    field = "pub_date" if name in SHAREHOLDER_DISCLOSURES else "announce_date"
    if not {"symbol", field, "report_date"}.issubset(data):
        return {}, empty, empty
    inverted = window & parse_date_series(data[field]).lt(parse_date_series(data.report_date))
    if not inverted.any() or lookup is None:
        return {}, inverted, inverted
    changes = _announcements(name, data, inverted, field, stop, lookup)
    if not changes.empty:
        blocked = _ambiguous(data.loc[changes.index], name, duplicates())
        if name in SHAREHOLDER_DISCLOSURES:
            # Never move only a subset of a ranked disclosure.
            filing = data.loc[changes.index, ["symbol", "report_date", field]]
            blocked = blocked.groupby([filing[c] for c in filing], dropna=False).transform("any")
        changes = changes.loc[~blocked]
    held = inverted & ~data.index.isin(changes.index)
    return {field: changes} if len(changes) else {}, inverted, held


def _patch(table, field, changes):
    """Replace only explicit cells, retaining nullable integers and vendor columns."""
    if field not in table.column_names:
        table = table.append_column(field, pa.nulls(len(table), pa.date32()))
    values = table[field].combine_chunks()
    if pa.types.is_null(values.type):
        values = pa.nulls(len(table), pa.date32())
    if field.endswith("date"):
        if pa.types.is_string(values.type) or pa.types.is_large_string(values.type):
            changes = changes.dt.strftime("%Y-%m-%d")
        elif pa.types.is_integer(values.type) or pa.types.is_floating(values.type):
            changes = changes.dt.strftime("%Y%m%d").astype(int)
        elif pa.types.is_date(values.type):
            changes = changes.dt.date
    mask = pd.RangeIndex(len(table)).isin(changes.index)
    replacements = pa.array(changes.sort_index(), type=values.type, from_pandas=True)
    column = pc.replace_with_mask(values, pa.array(mask), replacements)
    return table.set_column(table.column_names.index(field), field, column)


def _evidence(source, name, table, work):
    original = Path(work) / "evidence.parquet"
    pq.write_table(table, original, compression="zstd")
    if not pq.ParquetFile(original).read().equals(table):
        raise ValueError(f"{name}: evidence readback mismatch")
    filename = digest(original)
    target = source.parent / "disclosure_review" / "hygiene" / name / f"{filename}.parquet"
    if not target.resolve().is_relative_to(source.parent.resolve() / "disclosure_review"):
        raise ValueError("Unsafe evidence path")
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        os.link(original, target)
    if target.is_symlink() or digest(target) != filename:
        raise ValueError(f"{name}: unverified evidence already present")
    original.unlink()
    return target.relative_to(source.parent).as_posix()


def _scan(paths, name, start, stop, *, source=None, work=None, pending=None, client=None):
    info: dict[str, Any] = {
        "maintenance": "hygiene",
        "files_scanned": len(paths),
        "files_changed": 0,
        "replaced_files": [],
        "review_files": [],
        "conflicting_rows_held": 0,
        "totals": {"pub_date_backfilled": 0, "ohl_nullified": 0, "pit_corrected": 0, "held": 0},
    }
    if source is not None:
        info.update(_metadata(source, name))
    lookup = _lookup(client) if client is not None else None
    duplicates = lru_cache(maxsize=1)(lambda: _duplicates(paths, name))
    totals = info["totals"]
    for path in paths:
        version = path.stat()
        file = pq.ParquetFile(path)
        columns = None
        if name == "stock_valuation":
            columns = [c for c in ("date", "symbol", "pub_date") if c in file.schema_arrow.names]
        data = file.read(columns=columns).to_pandas(ignore_metadata=True)
        fixes, disputed, held = _patches(name, data, start, stop, lookup, duplicates)
        totals["held"] += int(held.sum())
        info["conflicting_rows_held"] += int(held.sum())
        if fixes:
            info["files_changed"] += 1
            if name in QUOTES:
                totals["ohl_nullified"] += sum(len(values) for values in fixes.values())
            elif name == "stock_valuation":
                totals["pub_date_backfilled"] += len(fixes["pub_date"])
            else:
                totals["pit_corrected"] += sum(len(values) for values in fixes.values())
        if work is None or (not disputed.any() and not fixes):
            continue
        before = file.read()
        if disputed.any():
            original = before.filter(pa.array(disputed.fillna(False)))
            info["review_files"].append(_evidence(source, name, original, work))
        if not fixes:
            continue
        table = before
        for field, values in fixes.items():
            table = _patch(table, field, values)
        target = Path(work) / f"{len(pending)}.parquet"
        pq.write_table(table, target, compression="zstd")
        if len(table) != len(data) or not pq.ParquetFile(target).read().equals(table):
            raise ValueError(f"{name}: staged parquet readback mismatch")
        previous = digest(path)
        current = path.stat()
        if not os.path.samestat(version, current) or version.st_mtime_ns != current.st_mtime_ns:
            raise ValueError("Compatibility shard changed during hygiene read")
        pending.append((target, path, previous))
        info["replaced_files"].append(path.relative_to(source).as_posix())
    return info


def prepare(source, start, stop, datasets, client=None):
    """Stage every repair before promoting any compatibility file. Never follow symlinks."""
    source = Path(source)
    if start > stop:
        raise ValueError("Invalid hygiene interval")
    if source.is_symlink() or "canonical" in source.resolve().parts or not source.is_dir():
        raise ValueError("Expected a disposable FullA compatibility tree")
    reports = []
    with TemporaryDirectory(dir=source, prefix=".hygiene-") as work:
        pending: list[tuple[Path, Path, str]] = []
        for name in datasets:
            if name not in SUPPORTED_DATASETS:
                raise ValueError(f"Unsupported dataset for repair: {name}")
            paths = files_for(source, name)
            for path in paths:
                if path.resolve() != source.resolve() / path.relative_to(source):
                    raise ValueError("Unsafe compatibility shard path")
                if (path.parent / "_COMMITTED").exists():
                    raise ValueError("Committed versions cannot be modified")
            if paths:
                reports.append(
                    _scan(paths, name, start, stop, source=source, work=work, pending=pending, client=client)
                )
        if any(digest(path) != previous for _, path, previous in pending):
            raise ValueError("Compatibility shard changed during hygiene staging")
        for target, path, _ in pending:
            os.replace(target, path)
    return reports


def run(source, start, stop, client=None):
    return prepare(source, start, stop, SUPPORTED_DATASETS, client)
