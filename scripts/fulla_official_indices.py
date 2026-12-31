"""Append independently dated CSI and CNI constituent lists and complete official weights.

The current list and the monthly weight workbook can describe different days.
Neither a download time nor the requested date is a substitute for the date in a sheet.
"""

from __future__ import annotations

import hashlib
import io
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import requests

from qdata.contracts.market_rules import market_prefix
from qdata.time_utils import parse_date_series, shanghai_now
from scripts.fulla_coverage import _quarantine, append, files_for, read
from scripts.fulla_index_resolution import membership_conflicts
from scripts.fulla_panels import _metadata

SIZES = {
    "000016.SH": 50,
    "000300.SH": 300,
    "000688.SH": 50,
    "000852.SH": 1000,
    "000905.SH": 500,
    "000906.SH": 800,
    "399303.SZ": 2000,
}
MEMBERS = "index_components"
WEIGHTS = "index_weight"
TABLES = (MEMBERS, WEIGHTS)
CSI = "https://oss-ch.csindex.com.cn/static/html/csindex/public/uploads/file/autofile"
CNI = "https://www.cnindex.com.cn/sample-detail"
EXCHANGES = {"上海证券交易所": "SH", "深圳证券交易所": "SZ", "北京证券交易所": "BJ"}


def _origin(code, table):
    if code == "399303.SZ":
        return "cnindex.download-history" if table == WEIGHTS else "cnindex.download"
    return "csindex.closeweight" if table == WEIGHTS else "csindex.cons"


def _url(code, table):
    provider, label = _origin(code, table).split(".")
    if provider == "cnindex":
        return f"{CNI}/{label}?indexcode={code[:6]}"
    return f"{CSI}/{label}/{code[:6]}{label}.xls"


def _download(url):
    response = requests.get(
        url, timeout=(5, 25), allow_redirects=False, headers={"User-Agent": "Mozilla/5.0"}
    )
    response.raise_for_status()
    if response.status_code != 200 or not 0 < len(response.content) <= 4_000_000:
        raise ValueError("Unexpected official workbook")
    return response.content


def _workbook(payload):
    with pd.ExcelFile(io.BytesIO(payload)) as book:
        if len(book.sheet_names) != 1:
            raise ValueError("Ambiguous official workbook")
        return book.sheet_names[0], pd.read_excel(book, dtype=str)


def _parse(code, table, sheet, raw):
    """Bind the file to an index, one date, named securities, and a known sample size."""
    cni = code == "399303.SZ"
    weighted = table == WEIGHTS
    dates = raw["日期" if cni else "日期Date"].astype("string").str.strip()
    pattern = r"\d{4}-\d{2}-\d{2}" if cni else r"\d{8}"
    if not dates.str.fullmatch(pattern, na=False).all() or dates.nunique() != 1:
        raise ValueError("Invalid snapshot date")
    day = pd.to_datetime(dates.iloc[0], format="%Y-%m-%d" if cni else "%Y%m%d").date()
    if cni:
        expected = f"{code[:6]}_cons" + ("" if weighted else f"_{day}")
    else:
        expected = f"{code[:6]}{'closeweight' if weighted else 'cons'}.xls"
        index_name = raw["指数名称 Index Name"].astype("string").str.strip()
        if (
            not raw["指数代码 Index Code"].astype("string").eq(code[:6]).fillna(False).all()
            or index_name.nunique(dropna=False) != 1
            or index_name.fillna("").eq("").any()
        ):
            raise ValueError("Unexpected index")
    if sheet != expected or len(raw) != SIZES[code]:
        raise ValueError("Wrong index or partial cross-section")
    bare = raw["样本代码" if cni else "成份券代码Constituent Code"].astype("string").str.strip()
    names = raw["样本简称" if cni else "成份券名称Constituent Name"].astype("string").str.strip()
    if (
        not bare.str.fullmatch(r"(?:60|68|00|30|92)\d{4}|[48]\d{5}", na=False).all()
        or bare.duplicated().any()
        or names.fillna("").isin(["", "-", "--"]).any()
    ):
        raise ValueError("Invalid constituents")
    frame = pd.DataFrame({"index_code": code, "date": day, "symbol": bare})
    if not cni:
        exchange = raw["交易所Exchange"].map(EXCHANGES)
        if (
            exchange.isna().any()
            or not exchange.eq(bare.map(lambda v: market_prefix(v, uppercase=True))).all()
        ):
            raise ValueError("Exchange mismatch")
        frame["symbol"] = bare + "." + exchange
    # The CNI current file only discloses the top ten weights. Never
    # treat the other 1,990 placeholders as zero, or mix workbook dates.
    if weighted:
        weights = pd.to_numeric(raw["权重\uff08%\uff09" if cni else "权重(%)weight"], errors="raise")
        if not np.isfinite(weights).all() or weights.lt(0).any() or not 98 <= weights.sum() <= 102:
            raise ValueError("Incomplete official weights")
        frame["weight"] = weights.astype(float)
    return frame


def _request(code, table, fetch):
    info = {"source": _origin(code, table)}
    try:
        payload = fetch(_url(code, table))
        info.update(sha256=hashlib.sha256(payload).hexdigest(), downloaded_at=shanghai_now().isoformat())
        sheet, raw = _workbook(payload)
        data = _parse(code, table, sheet, raw)
    except Exception as error:
        # One failed public endpoint must not discard verified sibling files.
        # Never include a response body, security names, or an SDK exception message.
        info.update(state="invalid" if "sha256" in info else "unavailable", error=type(error).__name__)
        return info, None
    info.update(observed_date=str(data.date.iloc[0]), rows=len(data))
    if code != "399303.SZ":
        info["index_name"] = raw["指数名称 Index Name"].iloc[0]
    if table == WEIGHTS:
        info["weight_total_pct"] = round(float(data.weight.sum()), 8)
    return info, data


def _references(source, days):
    """Use only sessions observed in the market lake and same-day qualified securities."""
    sessions = read(source, "trading_calendar", ["date", "is_trading_day"])
    dates = parse_date_series(sessions.date, errors="raise").dt.date
    opened = sessions.is_trading_day.astype("string").str.lower().isin(["1", "1.0", "true"])
    eligible = {d for d in days if d.weekday() < 5 and dates.eq(d).any() and opened.loc[dates.eq(d)].all()}
    verified: set[date] = set()
    evidence: defaultdict[date, defaultdict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    if not eligible:
        return verified, evidence
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        # A suspended CNI member may have no quote and this job may run
        # after midnight. A same-day dated exchange halt can supply its suffix.
        for table, field in (
            ("stock_daily", "date"),
            ("stock_info", "fetch_date"),
            ("stock_suspend", "date"),
        ):
            files = [str(p) for p in files_for(source, table)]
            if not files:
                continue
            rows = db.execute(
                f"""SELECT DISTINCT "{field}"::DATE AS day, symbol FROM
                read_parquet(?, union_by_name=true, hive_partitioning=false)
                WHERE "{field}"::DATE IN (SELECT unnest(?))
                AND regexp_full_match(symbol, '[0-9]{{6}}[.](SH|SZ|BJ)')""",
                [files, sorted(eligible)],
            ).fetchall()
            for day, symbol in rows:
                if table == "stock_daily":
                    verified.add(day)
                evidence[day][symbol[:6]].add(symbol)
    return verified, evidence


def _qualify(data, evidence):
    """CNI omits the exchange. Prefix rules alone cannot supply that evidence."""
    names = []
    for value in data.symbol:
        code = value[:6]
        candidates = evidence.get(code, set())
        if "." not in value:
            if len(candidates) != 1:
                return False
            value = next(iter(candidates))
        if (candidates and candidates != {value}) or value[7:] != market_prefix(code, uppercase=True):
            return False
        names.append(value)
    data["symbol"] = names
    return True


def _compare(old, incoming, table):
    """No subset merges or same-day revisions, even between the two official products."""
    for other, existing in old.items():
        if existing.empty:
            continue
        differences, _ = membership_conflicts(existing, incoming)
        if differences:
            return {"state": "membership_conflict", "against": other, "differences": differences}
    prior = old[table]
    if prior.empty:
        return {"state": "ready"}
    if table == WEIGHTS:
        archived = prior.set_index("symbol").weight.sort_index()
        fresh = incoming.set_index("symbol").weight.sort_index()
        same = np.isclose(
            pd.to_numeric(archived, errors="coerce").to_numpy(float, na_value=np.nan),
            fresh.to_numpy(float),
            rtol=1e-10,
            atol=1e-12,
        )
        if not same.all():
            return {"state": "weight_conflict", "changed_weights": int((~same).sum())}
    return {"state": "published"}


def run(source: Path, start: date, stop: date, client=None, *, apply=True, codes=None, fetch=None):
    """Inspect the latest official files. Append only whole, independently verified index-days."""
    selected = list(dict.fromkeys(SIZES if codes is None else codes))
    if start > stop or not selected or not set(selected) <= set(SIZES):
        raise ValueError("Invalid official index request")
    reports = {table: _metadata(source, table) for table in TABLES}
    for report in reports.values():
        report.update(maintenance="official_indices", scope="verified_official_snapshots", benchmarks={})
    incoming = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks = {
            (table, code): pool.submit(_request, code, table, fetch or _download)
            for code in selected
            for table in TABLES
        }
        for (table, code), task in tasks.items():
            item, data = task.result()
            reports[table]["benchmarks"][code] = item
            if data is None:
                continue
            day = data.date.iloc[0]
            if day < start or day > stop:
                item["state"] = "before_window" if day < start else "after_cutoff"
                continue
            incoming[table, code] = data
    days = {frame.date.iloc[0] for frame in incoming.values()}
    verified, reference = _references(source, days)
    history = {}
    for table in TABLES if days else ():
        columns = ["symbol", "index_code", "date"] + (["weight"] if table == WEIGHTS else [])
        old = read(source, table, columns)
        old["date"] = parse_date_series(old.date, errors="raise").dt.date
        history[table] = old.loc[old.date.isin(days)]
    additions = defaultdict(list)
    for (table, code), data in incoming.items():
        item = reports[table]["benchmarks"][code]
        day = data.date.iloc[0]
        if day not in verified:
            item["state"] = "unconfirmed_session"
            continue
        if not _qualify(data, reference[day]):
            item["state"] = "unverified_market"
            continue
        peer = incoming.get((WEIGHTS if table == MEMBERS else MEMBERS, code))
        if (
            peer is not None
            and peer.date.iloc[0] == day
            and set(peer.symbol.str[:6]) != set(data.symbol.str[:6])
        ):
            item["state"] = "source_membership_conflict"
        else:
            old = {k: v.loc[v.date.eq(day) & v.index_code.eq(code)] for k, v in history.items()}
            item.update(_compare(old, data, table))
        if item["state"].endswith("conflict") and apply:
            item["review_file"] = _quarantine(source, table, "official_indices", data)
        if item["state"] == "ready":
            additions[table, item["source"]].append(data)
    if apply:
        for (table, origin), frames in additions.items():
            frame = pd.concat(frames, ignore_index=True)
            audit = append(source, table, frame, origin)
            if audit["state"] != "ok" or audit["added"] != len(frame):
                raise ValueError("Unexpected change to official index baseline")
            report = reports[table]
            report["added_rows"] += len(frame)
            report["rows_after"] += len(frame)
            for code in frame.index_code.unique():
                report["benchmarks"][code]["state"] = "appended"
    for report in reports.values():
        accepted = {"appended", "published", "ready"}
        items = report["benchmarks"]
        report["accepted_benchmarks"] = [code for code, item in items.items() if item["state"] in accepted]
        report["benchmark_gaps"] = {
            code: item["state"] for code, item in items.items() if item["state"] not in accepted
        }
        report["benchmark_lag"] = [
            code
            for code in report["accepted_benchmarks"]
            if items[code]["observed_date"][:7] < stop.isoformat()[:7]
        ]
        report["complete"] = not (report["benchmark_gaps"] or report["benchmark_lag"])
        report["applied"] = apply
        report["observed_rows"] = sum(items[c]["rows"] for c in report["accepted_benchmarks"])
    return list(reports.values())


def record(state, reports, snapshot):
    """Retain attribution only for complete new index-days actually written."""
    for report in reports:
        for code, item in report["benchmarks"].items():
            if item["state"] != "appended":
                continue
            scopes = state.setdefault("historical_scopes", {})
            series = scopes.setdefault("official_indices", {}).setdefault(report["table"], {})
            day = series.setdefault(item["observed_date"], {})
            day.setdefault(code, {**item, "snapshot": snapshot})


def refresh_lagging(source, end, supplement):
    """Check delayed monthly releases without changing the primary source's diagnostics."""
    primary = supplement.get(WEIGHTS, {})
    codes = [code for code in primary.get("benchmark_lag", []) if code in SIZES]
    if not codes or MEMBERS not in supplement:
        return []
    required = {code: primary["benchmarks"][code]["required_months"] for code in codes}
    start = min(date.fromisoformat(month + "-01") for months in required.values() for month in months)
    reports = run(source, start, end, codes=codes)
    for report in reports:
        entry = supplement[report["table"]]
        entry["official_benchmarks"] = report["benchmarks"]
        entry["added"] = entry.get("added", 0) + report["added_rows"]
        if report["added_rows"] and entry.get("state") in {"cached", "empty"}:
            entry["state"] = "ok"
        # The current composition never satisfies an overdue weight month.
        supplied = {
            code
            for code in report["accepted_benchmarks"]
            if report["benchmarks"][code]["observed_date"][:7] in required[code]
        }
        entry["benchmark_lag"] = [c for c in entry.get("benchmark_lag", codes) if c not in supplied]
    return reports
