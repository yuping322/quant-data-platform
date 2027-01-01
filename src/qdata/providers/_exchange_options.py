"""Read dated SSE/SZSE risk reports and validate the effective ETF option terms.

The numeric tail of an adjusted code denotes its original strike. The exchange
short name identifies the effective strike, which the master must corroborate.
https://www.sse.com.cn/assortment/options/disclo/update/c/c_20261201_10839660.shtml
https://www.szse.cn/option/notice/notify/t20251205_617786.html
"""

from __future__ import annotations

import io
import re
import time
import zipfile
from collections.abc import Callable
from threading import local
from typing import Any
from xml.etree import ElementTree

import requests  # type: ignore[import-untyped]

_Record = tuple[str, str, str]
_Get = Callable[..., requests.Response]
SZSE = "https://www.szse.cn/api/report/ShowReport"
CODES = {
    "SSE": re.compile(r"(5\d{5})([CP])(\d{4})([MAB])(\d{5})"),
    "SZSE": re.compile(r"(1\d{5})([CP])(\d{4})M(\d{6})([AB]?)"),
}


class Pending(ValueError):
    """A single incomplete trading day must not invalidate unrelated days."""


_worker = local()


def _get(url: str, **params: str) -> requests.Response:
    return _fetch(url, params, _request)


def _fetch(url: str, params: dict[str, str], request: _Get) -> requests.Response:
    """Reuse one connection pool per reader. Never retry an invalid bulletin as an empty one."""
    if not hasattr(_worker, "session"):
        _worker.session = requests.Session()
    for attempt in range(3):
        try:
            return request(_worker.session, url, params)
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
            if attempt == 2 or (exc.response is not None and exc.response.status_code < 500):
                raise
            time.sleep(2**attempt)
    raise RuntimeError("Exhausted exchange request budget")


def _request(session: requests.Session, url: str, params: dict[str, str]) -> requests.Response:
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


def _shanghai(day: str, *, get: _Get | None = None) -> list[_Record]:
    if get is None:
        get = _get
    response = get(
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


def _workbook(payload: bytes) -> list[list[str]]:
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


def _shenzhen(
    day: str,
    *,
    get: _Get | None = None,
    workbook: Callable[[bytes], list[list[str]]] | None = None,
) -> list[_Record]:
    if get is None:
        get = _get
    if workbook is None:
        workbook = _workbook
    # The workbook alone is undated. Bind it to the dated JSON page by
    # record count and a full page of contract identities and risk values.
    params = {"CATALOGID": "option_hyfxzb", "TABKEY": "tab1", "txtSearchDate": day}
    page = get(SZSE + "/data", SHOWTYPE="JSON", **params).json()[0]
    meta = page["metadata"]
    if meta["subname"] != day or not page["data"] or int(meta["pageno"]) != 1:
        raise Pending("SZSE_date")
    rows = workbook(get(SZSE, SHOWTYPE="xlsx", **params).content)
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


def _terms(day: str, record: _Record, master: Any) -> dict[str, Any]:
    from .tushare_etf import match_option_underlying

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
