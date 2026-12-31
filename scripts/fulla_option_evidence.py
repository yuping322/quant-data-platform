"""Append complete missing IV sessions from dated SSE/SZSE contract bulletins.

The numeric tail of an adjusted trading code is the ORIGINAL strike. Both
exchanges publish the new strike in that session's marked short name. Require
the exchange identity and adjustment flag, a matching master strike for
adjustments, plus agreement with the full option_daily / option_stats panel.
https://www.sse.com.cn/assortment/options/disclo/update/c/c_20261201_10839660.shtml
https://www.szse.cn/option/notice/notify/t20251205_617786.html
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from threading import local
from xml.etree import ElementTree

import numpy as np
import pandas as pd
import requests

from qdata.providers.tushare_etf import TushareETFProvider, match_option_underlying
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for, read
from scripts.fulla_derived import recent
from scripts.fulla_gaps import calendar, check_reference
from scripts.fulla_option_events import active_terms
from scripts.fulla_panels import _append, _metadata
from scripts.fulla_views import aggregate_options

TABLE = "etf_option_iv_surface"
SZSE = "https://www.szse.cn/api/report/ShowReport"
CODES = {
    "SSE": re.compile(r"(5\d{5})([CP])(\d{4})([MAB])(\d{5})"),
    "SZSE": re.compile(r"(1\d{5})([CP])(\d{4})M(\d{6})([AB]?)"),
}


class Pending(ValueError):
    """A single incomplete trading day must not invalidate unrelated days."""


_worker = local()


def _get(url, **params):
    """Reuse one connection pool per reader. Never retry an invalid bulletin as an empty one."""
    if not hasattr(_worker, "session"):
        _worker.session = requests.Session()
    for attempt in range(3):
        try:
            return _request(_worker.session, url, params)
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
            if attempt == 2 or (exc.response is not None and exc.response.status_code < 500):
                raise
            time.sleep(2**attempt)
    raise RuntimeError("Exhausted exchange request budget")


def _request(session, url, params):
    response = session.get(
        url,
        params=params,
        headers={
            "Referer": "https://www.sse.com.cn/"
            if "query.sse" in url
            else "https://www.szse.cn/option/quotation/delay/risk/index.html"
        },
        timeout=(5, 20),
    )
    response.raise_for_status()
    return response


def _shanghai(day):
    response = _get(
        "https://query.sse.com.cn/commonQuery.do",
        isPagination="false",
        trade_date=day.replace("-", ""),
        sqlId="SSE_ZQPZ_YSP_GGQQZSXT_YSHQ_QQFXZB_DATE_L",
        contractSymbol="",
    )
    rows = response.json()["result"]
    if not rows or any(row["TRADE_DATE"] != day for row in rows):
        raise Pending("SSE_date")
    return [(r["SECURITY_ID"] + ".SH", r["CONTRACT_ID"], r["CONTRACT_SYMBOL"]) for r in rows]


def _workbook(payload):
    # SZSE exports one sheet with inline strings, no executable workbook content.
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        sheet = archive.getinfo("xl/worksheets/sheet1.xml")
        if sheet.file_size > 8_000_000:
            raise Pending("SZSE_oversize")
        xml = archive.read(sheet)
    if b"<!DOCTYPE" in xml:
        raise Pending("SZSE_schema")
    root = ElementTree.fromstring(xml)
    rows = [[next(cell.itertext(), "") for cell in row] for row in root.findall(".//{*}row")]
    if not rows or rows[0][:4] != ["序号", "合约编码", "合约代码", "合约简称"]:
        raise Pending("SZSE_schema")
    return rows[1:]


def _shenzhen(day):
    # The workbook alone is undated. Bind it to the dated JSON page by
    # record count and a full page of contract identities and risk values.
    params = {"CATALOGID": "option_hyfxzb", "TABKEY": "tab1", "txtSearchDate": day}
    page = _get(SZSE + "/data", SHOWTYPE="JSON", **params).json()[0]
    meta = page["metadata"]
    if meta["subname"] != day or not page["data"] or int(meta["pageno"]) != 1:
        raise Pending("SZSE_date")
    rows = _workbook(_get(SZSE, SHOWTYPE="xlsx", **params).content)
    names = ("rowid", "hybm", "hydm", "hyjc", "delta", "theta", "gamma", "vega", "rho")
    sample = [[str(record[key]) for key in names] for record in page["data"]]
    if (
        len(rows) != int(meta["recordcount"])
        or len(sample) != min(len(rows), int(meta["pagesize"]))
        or rows[: len(sample)] != sample
        or any(len(row) != len(names) or row[0] != str(n) for n, row in enumerate(rows, 1))
    ):
        raise Pending("SZSE_mismatch")
    return [(row[1] + ".SZ", row[2], row[3]) for row in rows]


def _terms(day, record, master):
    symbol, code, name = record
    exchange = master.exchange
    matched = CODES[exchange].fullmatch(code)
    title = re.search(r"([购沽])(\d{1,2})月(\d+)([AB]?)$", name)
    if not matched or not title:
        raise Pending("contract_format")
    fund, side, month, a, b = matched.groups()
    flag, raw = (a.replace("M", ""), b) if exchange == "SSE" else (b, a)
    underlying = match_option_underlying(master.name, exchange, master.underlying)
    expected = fund + (".SH" if exchange == "SSE" else ".SZ")
    if (
        underlying != expected
        or symbol != master.ts_code
        or side != master.call_put
        or month != master.maturity_date.strftime("%y%m")
        or int(title[2]) != int(month[2:])
        or title[1] != ("购" if side == "C" else "沽")
        or title[4] != flag
    ):
        raise Pending("contract_identity")
    strike = int(title[3]) / 1000
    if strike <= 0 or (not flag and int(title[3]) != int(raw)):
        raise Pending("strike")
    # Never pull a post-adjustment price from the numeric tail of a code.
    if flag and (int(title[3]) == int(raw) or strike not in master.strikes):
        raise Pending("adjustment_unconfirmed")
    return {
        "ts_code": symbol,
        "exchange": exchange,
        "name": name,
        "opt_code": fund,
        "call_put": side,
        "exercise_price": strike,
        "maturity_date": master.maturity_date,
        "exchange_trade_date": day,
    }


def _contracts(source):
    original = active_terms(read(source, "option_list"))
    original["exercise_price"] = pd.to_numeric(original.exercise_price, errors="coerce")
    strikes = original.groupby("ts_code").exercise_price.agg(frozenset)
    columns = [
        "ts_code",
        "exchange",
        "underlying",
        "name",
        "call_put",
        "list_date",
        "expiry",
        "maturity_date",
    ]
    fixed = original[columns].drop_duplicates([c for c in columns if c != "name"]).copy()
    fixed["strikes"] = fixed.ts_code.map(strikes)
    return fixed


def _checked_panel(active, bars, stats):
    if active.ts_code.duplicated().any() or active.empty:
        raise Pending("master")
    actual = aggregate_options(active, bars)
    if actual.attrs["coverage"]["missing_by_day"] or actual.empty:
        raise Pending("bars")
    columns = ["contract_count", "total_volume", "open_interest", "total_amount", "call_volume", "put_volume"]
    expected = stats.set_index("underlying_code").sort_index()
    actual = actual.set_index("underlying_code").sort_index()
    if list(expected.index) != list(actual.index) or not np.allclose(
        expected[columns].to_numpy(float), actual[columns].to_numpy(float), rtol=1e-9
    ):
        raise Pending("statistics")


def _surface(day, active, bars, stats, pool):
    _checked_panel(active, bars, stats)
    jobs = [pool.submit(fetch, day) for fetch in (_shanghai, _shenzhen)]
    rows = jobs[0].result() + jobs[1].result()
    master = {row.ts_code: row for row in active.itertuples(index=False)}
    if len(rows) != len(master) or {r[0] for r in rows} != set(master):
        raise Pending("exchange_coverage")
    terms = pd.DataFrame([_terms(day, r, master[r[0]]) for r in rows])
    quotes = bars.rename(columns={"date": "trade_date", "volume": "vol", "open_interest": "oi"})
    result = TushareETFProvider.option_surface_from_bars(terms, quotes)
    if (
        result.empty
        or len(result) != len(stats)
        or set(result.underlying_code) != set(stats.underlying_code)
        or not np.isfinite(result.atm_iv).all()
        or not result.atm_iv.gt(0).all()
    ):
        raise Pending("iv_coverage")
    raw = json.dumps(sorted(rows), separators=(",", ":"), allow_nan=False)
    digest = hashlib.sha256(raw.encode()).hexdigest()
    return result, digest


def _daily_groups(source, name, start, stop):
    data = recent(source, name, start, stop)
    return dict(iter(data.groupby(parse_date_series(data.date).dt.strftime("%Y-%m-%d"))))


def run(source, start, stop, client=None):
    """Historical jobs may fill complete missing sessions independently."""
    if start > stop:
        raise ValueError("Invalid IV evidence interval")
    deadline = time.monotonic() + 70 * 60
    days = calendar(source, start, stop)
    if not days:
        raise ValueError("Expected at least one exchange session")
    sealed = _daily_groups(source, TABLE, start, stop) if files_for(source, TABLE) else {}
    stats = _daily_groups(source, "option_stats", start, stop)
    bars = _daily_groups(source, "option_daily", start, stop)
    master = _contracts(source)
    pending: dict[str, str] = {}
    evidence: dict[str, str] = {}
    additions = []
    try:
        check_reference(source, start, stop)
        all_days = True
    except ValueError:
        all_days = False
    with ThreadPoolExecutor(max_workers=2) as pool:
        failures = 0
        for number, day in enumerate(days):
            if number % 50 == 0:
                print(
                    f"IV {day}: {number}/{len(days)}, verified {len(evidence)}, pending {len(pending)}",
                    flush=True,
                )
            if day not in stats or day not in bars:
                pending[day] = "missing_history"
                continue
            if day in sealed:
                if sorted(sealed[day].underlying_code) != sorted(stats[day].underlying_code):
                    pending[day] = "partial_existing"
                continue
            if failures >= 6 or time.monotonic() >= deadline:
                pending[day] = "transport_unavailable" if failures >= 6 else "time_budget"
                continue
            stamp = pd.Timestamp(day)
            try:
                if not all_days:
                    check_reference(source, stamp.date(), stamp.date())
                active = master.loc[(master.list_date <= stamp) & (master.expiry >= stamp)]
                surface, digest = _surface(day, active, bars[day], stats[day], pool)
            except Pending as error:
                failures = 0
                pending[day] = str(error)
            except requests.RequestException as error:
                failures += 1
                pending[day] = type(error).__name__
            except (
                zipfile.BadZipFile,
                ElementTree.ParseError,
                ValueError,
                TypeError,
                KeyError,
                IndexError,
                AttributeError,
            ) as error:
                failures = 0
                pending[day] = type(error).__name__
            else:
                failures = 0
                additions.append(surface)
                evidence[day] = digest
    result = _metadata(source, TABLE)
    if additions:
        data = pd.concat(additions, ignore_index=True)
        result = _append(source, TABLE, data, "option_daily+sse.szse.dated_contracts.v1")
        if result["status"] != "ok" or result["added_rows"] != len(data):
            raise ValueError("Incomplete verified surface append")
    elif pending:
        result["status"] = "empty"
    result.update(
        maintenance="option_iv_evidence",
        sessions=len(days),
        added_sessions=len(evidence),
        complete=not pending,
        sealed_sessions=len((set(days) & set(sealed)) - set(pending)),
        pending_sessions=len(pending),
        pending_by_day=pending,
        evidence_sha256=evidence,
    )
    return [result]


def dated_surfaces(source, days):
    """Recover a late master in a rolling update, without writing a partial group."""
    first, last = days[0], days[-1]
    if len(days) > 7 or calendar(source, first, last) != [str(day) for day in days]:
        raise Pending("Use a historical job for non-contiguous or longer intervals")
    check_reference(source, first, last)
    master = _contracts(source)
    stats = _daily_groups(source, "option_stats", first, last)
    bars = _daily_groups(source, "option_daily", first, last)
    frames, hashes = [], {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        for day in days:
            stamp, key = pd.Timestamp(day), str(day)
            active = master.loc[(master.list_date <= stamp) & (master.expiry >= stamp)]
            if key not in bars or key not in stats:
                raise Pending("missing_history")
            data, digest = _surface(key, active, bars[key], stats[key], pool)
            frames.append(data)
            hashes[key] = digest
    result = pd.concat(frames, ignore_index=True)
    result["date"] = parse_date_series(result.date, errors="raise")
    return result, hashes
