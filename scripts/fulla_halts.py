"""Enrich already observed S/R identities without using predicted resumption dates."""

from __future__ import annotations

import os
import time
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_metrics import _replace
from scripts.fulla_panels import _metadata

SOURCE = "https://datacenter-web.eastmoney.com/api/data/v1/get"
REPORT = "RPT_CUSTOM_SUSPEND_DATA_INTERFACE"


def reasons(first, last):
    """Eastmoney DATETIME alone may return later halts. Recheck the explicit start range."""
    filters = (
        f"""(MARKET="全部")(DATETIME='{first}')"""
        f"(SUSPEND_START_DATE>='{first}')(SUSPEND_START_DATE<='{last}')"
    )
    pages = count = None
    rows = []
    for page in range(1, 101):
        params: dict[str, str | int] = {
            "sortColumns": "SUSPEND_START_DATE,SECURITY_CODE",
            "sortTypes": "-1,1",
            "pageSize": 500,
            "pageNumber": page,
            "reportName": REPORT,
            "columns": "ALL",
            "source": "WEB",
            "client": "WEB",
            "filter": filters,
        }
        response = requests.get(SOURCE, params=params, timeout=(5, 12))
        response.raise_for_status()
        payload = response.json()
        result = payload.get("result")
        if not payload.get("success") or not result:
            raise ValueError("Missing suspension evidence")
        if page == 1:
            pages, count = result["pages"], result["count"]
        if (pages, count) != (result["pages"], result["count"]):
            raise ValueError("Suspension evidence changed during pagination")
        rows.extend(result["data"])
        if page == pages:
            break
        time.sleep(0.4)
    if page != pages or len(rows) != count:
        raise ValueError("Truncated suspension evidence")
    raw = pd.DataFrame(rows)
    start = parse_date_series(raw.SUSPEND_START_DATE, errors="raise")
    end = parse_date_series(raw.SUSPEND_END_TIME, errors="raise")
    if not start.between(pd.Timestamp(first), pd.Timestamp(last)).all() or end.lt(start).any():
        raise ValueError("Inconsistent suspension interval")
    notes = pd.DataFrame(
        {
            "symbol": raw.SECUCODE,
            "first": start,
            "last": end.fillna(start),
            "text": raw.SUSPEND_REASON.astype("string").str.strip(),
        }
    )
    if notes.duplicated().any():
        raise ValueError("Repeated suspension evidence")
    return notes.loc[
        notes.symbol.str.fullmatch(r"\d{6}\.(SH|SZ|BJ)", na=False)
        & notes.text.notna()
        & ~notes.text.isin(["", "-", "--"])
    ]


def _sessions(source, start, stop, paths):
    prices = [str(p) for p in files_for(source, "stock_daily")]
    with duckdb.connect(config={"memory_limit": "1GB", "threads": 2}) as db:
        return db.execute(
            """SELECT symbol, date::date AS date FROM
               read_parquet(?, union_by_name=true, hive_partitioning=false) AS b
               SEMI JOIN read_parquet(?, union_by_name=true, hive_partitioning=false) AS s
               ON b.symbol = s.symbol AND b.date::date = s.date::date AND s.suspend_type = 'R'
               WHERE b.date::date BETWEEN ? AND ? AND adjust='none' AND close>0 AND volume>0""",
            [prices, [str(p) for p in paths], start, stop],
        ).df()


def _changes(data, evidence, sessions, start, stop):
    keys = data[["symbol", "date", "suspend_type"]].copy()
    keys["date"] = parse_date_series(keys.date, errors="raise")
    keys = keys.loc[keys.date.between(pd.Timestamp(start), pd.Timestamp(stop))]
    keys["pos"] = keys.index
    resume = keys.loc[keys.suspend_type.eq("R")]
    # An actual same-day trade corroborates a reported R. The next observed
    # daily bar alone does not establish the date of a resumption.
    resumed = resume.merge(sessions, on=["symbol", "date"], validate="1:1")
    resume_dates = pd.Series(dtype="datetime64[ns]") if resumed.empty else resumed.set_index("pos").date
    reasons_found = pd.Series(dtype="string")
    if not evidence.empty:
        pairs = keys.loc[keys.suspend_type.eq("S")].merge(evidence, on="symbol")
        pairs = pairs.loc[pairs.date.between(pairs["first"], pairs["last"])]
        group = pairs.groupby("pos").text
        reasons_found = group.first().loc[group.nunique().eq(1)]
    return {"reason": reasons_found, "resume_date": resume_dates}


def run(source: Path, start: date, stop: date, client=None, *, new_files=None, fetch=reasons):
    paths = [p for p in files_for(source, "stock_suspend") if new_files is None or p in new_files]
    if not paths:
        return []
    info = _metadata(source, "stock_suspend")
    info.update(maintenance="halt_evidence", filled={"reason": 0, "resume_date": 0}, unavailable_years=[])
    notes = []
    for year in range(start.year, stop.year + 1):
        try:
            notes.append(fetch(max(start, date(year, 1, 1)), min(stop, date(year, 12, 31))))
        except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError) as exc:
            info["unavailable_years"].append({"year": year, "error": type(exc).__name__})
        if year != stop.year:
            time.sleep(0.4)
    evidence = pd.concat(notes, ignore_index=True) if notes else pd.DataFrame()
    info["source_intervals"] = len(evidence)
    prices = _sessions(source, start, stop, paths)
    with TemporaryDirectory(dir=source, prefix=".halts-") as work:
        staged: list[tuple[Path, Path]] = []
        for path in paths:
            table = pq.ParquetFile(path).read()
            data = table.to_pandas().reset_index(drop=True)
            changes = _changes(data, evidence, prices, start, stop)
            updated = table
            for name, values in changes.items():
                if values.empty:
                    continue
                old = data.reindex(columns=[name])[name]
                matched = values.loc[old.loc[values.index].isna()]
                if matched.empty:
                    continue
                if name == "resume_date":
                    column = parse_date_series(old, errors="raise")
                    dtype = pa.date32()
                else:
                    column = old.astype("string")
                    dtype = pa.string()
                column.loc[matched.index] = matched
                updated = _replace(updated, name, column, dtype)
                info["filled"][name] += len(matched)
            if updated is table:
                continue
            target = Path(work) / f"{len(staged)}.parquet"
            pq.write_table(updated, target, compression="zstd")
            if not pq.ParquetFile(target).read().equals(updated):
                raise ValueError("Suspension enrichment readback failed")
            staged.append((target, path))
            info["replaced_files"].append(path.relative_to(source).as_posix())
        for target, path in staged:
            os.replace(target, path)
    return [info]
