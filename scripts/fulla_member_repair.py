"""Reconcile individual instruments after paged, market-wide FullA backfills.

Only run inside the disposable copy used by fulla_backfill. Reference keys
remain in the denominator even if a provider does not cover the exchange.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_gaps import check_reference
from scripts.fulla_metrics import _replace
from scripts.fulla_panels import _metadata
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_sessions import transform
from scripts.fulla_snapshot import digest
from scripts.fulla_supplement import normalize_daily_basic

KEYS = ["symbol", "date"]
TABLES = ("daily_basic", "stock_valuation", "money_flow")


def _gaps(source, start, stop):
    """Bound the working set to a single year and distinguish missing keys from missing fields."""
    frames = []
    with duckdb.connect(config={"threads": 2, "memory_limit": "1500MB"}) as db:
        for name in ("stock_daily", *TABLES):
            paths = [str(p) for p in files_for(source, name)]
            if not paths:
                raise ValueError(f"Missing reference table: {name}")
            db.read_parquet(paths, union_by_name=True, hive_partitioning=False).create_view(name)
        for year in range(start.year, stop.year + 1):
            bounds = [max(start, date(year, 1, 1)), min(stop, date(year, 12, 31))]
            for name in TABLES:
                if db.execute(
                    f"""SELECT 1 FROM {name} WHERE date::date BETWEEN ? AND ?
                    GROUP BY symbol,date::date HAVING count(*) > 1 LIMIT 1""",
                    bounds,
                ).fetchone():
                    raise ValueError(f"Duplicate {name} member")
            part = db.execute(
                """WITH s AS (
                    SELECT symbol,date::date AS d,close,volume,turnover_rate,adjust FROM stock_daily
                    WHERE date::date BETWEEN ? AND ?
                ), b AS (
                    SELECT symbol,date::date AS d, turnover_rate_f, turnover_rate AS ordinary, circ_mv
                    FROM daily_basic WHERE date::date BETWEEN ? AND ?
                ), v AS (SELECT symbol,date::date AS d FROM stock_valuation WHERE date::date BETWEEN ? AND ?),
                m AS (SELECT symbol,date::date AS d FROM money_flow WHERE date::date BETWEEN ? AND ?)
                SELECT s.symbol,s.d AS date,close,volume,adjust,ordinary,circ_mv,
                       b.d IS NULL AS daily_basic, v.d IS NULL AS stock_valuation,
                       m.d IS NULL AS money_flow, s.turnover_rate IS NULL AS stock_daily,
                       (b.d IS NOT NULL AND turnover_rate_f IS NULL) AS free_float
                FROM s LEFT JOIN b USING(symbol,d) LEFT JOIN v USING(symbol,d) LEFT JOIN m USING(symbol,d)
                WHERE b.d IS NULL OR v.d IS NULL OR m.d IS NULL OR s.turnover_rate IS NULL
                   OR turnover_rate_f IS NULL""",
                bounds * 4,
            ).df()
            frames.append(part)
    gaps = pd.concat(frames, ignore_index=True)
    if (
        not gaps.symbol.astype("string").str.fullmatch(r"\d{6}\.(SH|SZ|BJ)", na=False).all()
        or gaps.duplicated(KEYS).any()
    ):
        raise ValueError("Invalid reference symbol or duplicate key")
    if not gaps.adjust.eq("none").fillna(False).all():
        raise ValueError("Expected unadjusted closing prices")
    return gaps


def _listings(source, gaps):
    paths = [str(p) for p in files_for(source, "stock_info")]
    if not paths:
        return pd.Series(False, index=gaps.index)
    with duckdb.connect() as db:
        directory = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
        if "list_date" not in directory.columns:
            return pd.Series(False, index=gaps.index)
        rows = directory.project("symbol, list_date").distinct().df()
    rows["list_date"] = parse_date_series(rows.list_date)
    known = rows.dropna().drop_duplicates()
    known = known.loc[~known.symbol.duplicated(keep=False)].set_index("symbol").list_date
    return gaps.date.lt(gaps.symbol.map(known))


def _probe(client, api, needed):
    if needed.empty:
        return pd.DataFrame()
    spans = needed.groupby("symbol").date.agg(["min", "max"])
    queries = [
        {"ts_code": symbol, "start_date": first.strftime("%Y%m%d"), "end_date": last.strftime("%Y%m%d")}
        for symbol, first, last in spans.itertuples()
    ]
    print(f"{api}: checking {len(needed)} specific observations across {len(spans)} symbols", flush=True)
    output = []
    windows = ordered_pages(client, api, queries, limit=4000, max_pages=5)
    for query, raw in zip(queries, windows, strict=True):
        if raw.empty:
            continue
        dates = parse_date_series(raw.trade_date, errors="raise")
        if (
            not raw.ts_code.eq(query["ts_code"]).fillna(False).all()
            or not dates.between(pd.Timestamp(query["start_date"]), pd.Timestamp(query["end_date"])).all()
            or dates.duplicated().any()
        ):
            raise ValueError(f"{api}: ignored filter or ambiguous observation")
        output.append(raw.assign(symbol=raw.ts_code, date=dates))
    if not output:
        return pd.DataFrame()
    answers = pd.concat(output, ignore_index=True)
    result = answers.merge(
        needed[[*KEYS, "close", "ordinary", "circ_mv"]], on=KEYS, suffixes=("", "_ref"), validate="1:1"
    )
    if api == "daily_basic" and not result.empty:
        if "close_ref" not in result or "circ_mv_ref" not in result:
            raise ValueError("daily_basic: missing confirmation fields")
        matched = np.isclose(result.close, result.close_ref, rtol=0, atol=1e-6)
        matched &= result.close.gt(0) & result.turnover_rate.ge(0) & result.circ_mv.gt(0)
        matched &= result.ordinary.isna() | np.isclose(result.turnover_rate / 100, result.ordinary)
        matched &= result.circ_mv_ref.isna() | np.isclose(result.circ_mv_ref, result.circ_mv, rtol=1e-7)
        result = result.loc[matched.fillna(False)]
    elif api == "moneyflow" and not result.empty:
        required = ["net_mf_amount", "net_mf_vol"] + [
            f"{side}_{size}_amount" for side in ("buy", "sell") for size in ("sm", "md", "lg", "elg")
        ]
        result = result.loc[np.isfinite(result[required].astype(float)).all(axis=1)]
    return result.drop(columns=["symbol", "date", "close_ref", "ordinary", "circ_mv_ref"], errors="ignore")


def _converted(name, raw, keys):
    if raw.empty or keys.empty:
        return pd.DataFrame()
    days = parse_date_series(raw.trade_date, errors="raise")
    if name == "daily_basic":
        result = normalize_daily_basic(raw)
    elif name == "stock_valuation":
        result = transform(name, raw, days.iloc[0], None).assign(pub_date=days)
        result = result.loc[result.market_cap.gt(0) & result.circulating_shares.gt(0)]
    else:
        result = transform(name, raw, None, None)
    result["date"] = days
    result = result.merge(keys[KEYS], on=KEYS, validate="1:1")
    return result.assign(_source="moneyflow" if name == "money_flow" else "daily_basic")


def _stage_new(work, source, report, patch, pending):
    if patch.empty:
        return
    name = report["table"]
    schema = {f.name: f.dtype for f in DEFAULT_CONTRACTS.get(name).fields}
    if name == "stock_valuation":
        schema["_unit_version"] = "string"
    patch = patch.reindex(columns=list(schema)).sort_values(KEYS)
    if not np.isfinite(patch.select_dtypes("number").fillna(0)).all().all():
        raise ValueError(f"Non-finite {name} values")
    tmp = work / f"{name}.parquet"
    write_atomic_parquet(patch, tmp, schema=schema)
    stored = pq.ParquetFile(tmp).read(columns=KEYS).to_pandas()
    stored["date"] = parse_date_series(stored.date, errors="raise")
    if not pd.MultiIndex.from_frame(stored).equals(pd.MultiIndex.from_frame(patch[KEYS])):
        raise ValueError(f"{name}: failed key readback")
    target = source / report["table_path"] / f"members_{digest(tmp)[:24]}.parquet"
    if target.exists():
        raise ValueError(f"Unexpected existing patch for {name}")
    pending.append((tmp, target))
    report["added_rows"] = len(patch)
    report["rows_after"] += len(patch)


def _fill(work, source, name, field, confirmed, pending):
    if confirmed.empty or field not in confirmed:
        return 0
    values = confirmed.set_index(KEYS)[field].dropna()
    values = values.loc[values.ge(0) & np.isfinite(values)]
    if values.empty:
        return 0
    count = 0
    for path in files_for(source, name):
        pf = pq.ParquetFile(path)
        sample = pf.read(columns=[*KEYS, field]).to_pandas()
        missing = sample.reindex(columns=[field])[field].isna()
        if not missing.any():
            continue
        dates = parse_date_series(sample.date.loc[missing], errors="raise")
        selected = pd.MultiIndex.from_arrays([sample.symbol.loc[missing], dates])
        matches = values.reindex(selected).set_axis(dates.index).dropna()
        if matches.empty:
            continue
        table = pf.read()
        column = pd.to_numeric(sample.reindex(columns=[field])[field], errors="raise").astype(float)
        column.loc[matches.index] = matches
        updated = _replace(table, field, column, pa.float64())
        tmp = work / f"part-{len(pending)}.parquet"
        pq.write_table(updated, tmp, compression="zstd")
        if pq.read_metadata(tmp).num_rows != len(sample):
            raise ValueError("Updated file failed readback")
        pending.append((tmp, path))
        count += len(matches)
    return count


def run(source: Path, start: date, stop: date, client):
    sessions = check_reference(source, start, stop)
    gaps = _gaps(source, start, stop)
    gaps["pre_listing"] = _listings(source, gaps)
    basic_keys = gaps[["daily_basic", "stock_valuation", "free_float", "stock_daily"]].any(axis=1)
    basic = _probe(client, "daily_basic", gaps.loc[basic_keys])
    money = _probe(client, "moneyflow", gaps.loc[gaps.money_flow])
    reports = []
    pending: list[tuple[Path, Path]] = []
    with TemporaryDirectory(dir=source, prefix=".members-") as folder:
        work = Path(folder)
        for name in (*TABLES, "stock_daily"):
            info = _metadata(source, name)
            needed = gaps.loc[gaps[name]]
            info.update(maintenance="member_repair", sessions=sessions, missing_before=len(needed))
            if name == "stock_daily":
                fields = _converted("daily_basic", basic, needed)
                if not fields.empty:
                    fields = fields[[*KEYS, "turnover_rate"]]
                existing = needed.loc[needed.ordinary.notna(), [*KEYS, "ordinary"]].rename(
                    columns={"ordinary": "turnover_rate"}
                )
                fields = pd.concat([existing, fields], ignore_index=True).drop_duplicates(KEYS)
                added = _fill(work, source, name, "turnover_rate", fields, pending)
                info["turnover_filled"] = added
                remaining = needed.loc[
                    ~pd.MultiIndex.from_frame(needed[KEYS]).isin(pd.MultiIndex.from_frame(fields[KEYS]))
                ]
            else:
                patch = _converted(name, money if name == "money_flow" else basic, needed)
                _stage_new(work, source, info, patch, pending)
                added = len(patch)
                remaining = (
                    needed
                    if not added
                    else needed.loc[
                        ~pd.MultiIndex.from_frame(needed[KEYS]).isin(pd.MultiIndex.from_frame(patch[KEYS]))
                    ]
                )
                if name == "daily_basic":
                    free = _converted(name, basic, gaps.loc[gaps.free_float])
                    info["free_float_missing_before"] = int(gaps.free_float.sum())
                    info["free_float_filled"] = _fill(work, source, name, "turnover_rate_f", free, pending)
            if len(remaining) + added != len(needed):
                raise ValueError(f"Member reconciliation failed for {name}")
            info.update(
                unresolved=len(remaining),
                unresolved_market=remaining.symbol.str[-2:].value_counts().to_dict(),
                unresolved_year=remaining.date.dt.year.value_counts().to_dict(),
                before_known_listing=int(remaining.pre_listing.sum()),
                without_volume=int(remaining.volume.eq(0).sum()),
            )
            old_paths = set(files_for(source, name))
            info["replaced_files"] = [
                target.relative_to(source).as_posix() for _, target in pending if target in old_paths
            ]
            reports.append(info)
        for tmp, target in pending:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(tmp, target)
    return reports
