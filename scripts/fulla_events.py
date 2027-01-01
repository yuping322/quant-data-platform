"""Read public Eastmoney reports without credentials or provider SDKs."""

import math
import re
import time
from datetime import date, timedelta

import numpy as np
import pandas as pd
import requests

from qdata.providers._free_utils import normalize_cn_symbol

REPORT_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
NOTICE_URL = "https://np-anotice-stock.eastmoney.com/api/security/ann"
REPORTS = {
    "insider_trade": ("RPT_EXECUTIVE_HOLD_DETAILS", "CHANGE_DATE,SECURITY_CODE,PERSON_NAME"),
    "major_contract": ("RPTA_WEB_ZDHT_LIST", "DIM_RDATE,SECURITYCODE"),
    "analyst_forecast": ("RPT_WEB_RESPREDICT", "SECURITY_CODE"),
}
# An IPO applicant may have an Eastmoney ID (Axxxxx), not an exchange ticker.
A_SHARE = re.compile(r"(?:00|30|60|68|92)\d{4}|[48]\d{5}")


def _request(session, url, params, deadline):
    for attempt in range(3):
        if time.monotonic() >= deadline:
            raise TimeoutError("Eastmoney page budget")
        try:
            response = session.get(url, params=params, timeout=(4, 12))
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            status = exc.response.status_code if exc.response is not None else None
            if attempt == 2 or (status is not None and status < 500):
                raise
            delay = 2**attempt
            if exc.response is not None and "Retry-After" in exc.response.headers:
                retry = exc.response.headers["Retry-After"]
                if not retry.isdigit() or len(retry) > 6:
                    raise
                delay = max(delay, int(retry))
            if time.monotonic() + delay >= deadline:
                raise TimeoutError("Eastmoney page budget") from exc
            time.sleep(delay)


class _UnstableNotice(ValueError):
    """A moving notice window must be read again from its first page."""


def _pages(name, start, end, *, deadline=None):
    notice = name == "stock_announcement"
    if notice:
        params = {
            "ann_type": "A",
            "client_source": "web",
            "sr": -1,
            "f_node": 0,
            "s_node": 0,
            "begin_time": max(start, end - timedelta(days=2)).isoformat(),
            "end_time": end.isoformat(),
            "page_size": 100,
        }
    else:
        report, order = REPORTS[name]
        params = {
            "reportName": report,
            "columns": "WEB_RESPREDICT" if name == "analyst_forecast" else "ALL",
            "pageSize": 500,
            "source": "WEB",
            "client": "WEB",
            "sortColumns": order,
            "sortTypes": "-1" + ",1" * order.count(","),
        }
        if name != "analyst_forecast":
            field = order.split(",")[0]
            params["filter"] = f"({field}>='{start}')({field}<='{end}')"

    budget = time.monotonic() + 180 if deadline is None else deadline
    articles = set()
    rows, seen = [], set()
    total = None
    size = 100 if notice else 500
    with requests.Session() as session:
        for page in range(1, 151):
            params["page_index" if notice else "pageNumber"] = page
            doc = _request(session, NOTICE_URL if notice else REPORT_URL, params, budget)
            if notice:
                if doc.get("success") != 1:
                    raise ValueError("notice unavailable")
                data = doc["data"]
                if int(data["page_index"]) != page or int(data["page_size"]) != size:
                    raise ValueError("pagination ignored")
                count, chunk = int(data["total_hits"]), data["list"]
            else:
                if page == 1 and doc.get("code") == 9201 and doc.get("message") == "返回数据为空":
                    return []
                if doc.get("success") is not True or doc.get("code") != 0:
                    raise ValueError("report unavailable")
                data = doc["result"]
                count, chunk = int(data["count"]), data["data"]
                if int(data["pages"]) != math.ceil(count / size):
                    raise ValueError("pagination ignored")
            if total is None:
                total = count
            if (
                count < 0
                or count != total
                or not isinstance(chunk, list)
                or len(chunk) != min(size, total - len(rows))
            ):
                if notice:
                    raise _UnstableNotice("incomplete page")
                raise ValueError("incomplete page")
            if total > 150 * size:
                raise ValueError("page budget")
            if notice:
                for item in chunk:
                    key = (item["art_code"], tuple(sorted(c["stock_code"] for c in item["codes"])))
                    if key in articles:
                        raise _UnstableNotice("overlapping notice pages")
                    articles.add(key)
            if chunk:
                stamp = tuple(str(value) for value in chunk[0].values())
                if stamp in seen:
                    raise ValueError("pagination ignored")
                seen.add(stamp)
            rows.extend(chunk)
            if len(rows) == total:
                return rows
            time.sleep(0.15)
    raise ValueError("page budget")


def _notices(start, end):
    """Keep the short stable-window fast path. Never stitch pages from different attempts."""
    # A 3-day notice set can use 150 pages and still need a full, by-day
    # replay when the result set moves. Retain one deadline across attempts.
    deadline = time.monotonic() + 420
    first = max(start, end - timedelta(days=2))
    try:
        return _pages("stock_announcement", first, end, deadline=deadline)
    except _UnstableNotice:
        pass
    rows = []
    for offset in range((end - first).days + 1):
        day = first + timedelta(days=offset)
        for attempt in range(3):
            try:
                batch = _pages("stock_announcement", day, day, deadline=deadline)
                if any(str(item["notice_date"])[:10] != day.isoformat() for item in batch):
                    raise ValueError("ignored notice date")
                rows.extend(batch)
                break
            except _UnstableNotice:
                if attempt == 2:
                    raise
                time.sleep(2**attempt)
    return rows


def _announcements(rows):
    results = []
    for row in rows:
        article = row["art_code"]
        if not re.fullmatch(r"AN\d+", article):
            raise ValueError("invalid notice id")
        categories = [col["column_name"] for col in row.get("columns") or [] if col.get("column_name")]
        for item in row["codes"]:
            code = item["stock_code"]
            if "A" not in item["ann_type"].split(",") or not A_SHARE.fullmatch(code):
                continue
            results.append(
                {
                    "symbol": normalize_cn_symbol(code)[1],
                    "announce_date": row["notice_date"],
                    "title": row["title"],
                    "category": ",".join(categories) or None,
                    "url": f"https://data.eastmoney.com/notices/detail/{code}/{article}.html",
                }
            )
    return pd.DataFrame(results)


def _estimates(data, observed):
    # This is a current snapshot, never a reconstruction at a past report date.
    # RATING_ORG_NUM counts institutions, not individual analysts.
    parts = []
    for i in range(1, 5):
        keep = data[f"YEAR_MARK{i}"].eq("E") & pd.to_numeric(data[f"YEAR{i}"]).eq(observed.year)
        eps = data.loc[keep, ["symbol", f"EPS{i}"]].rename(columns={f"EPS{i}": "eps_mean"})
        parts.append(eps.dropna(subset=["eps_mean"]))
    result = pd.concat(parts, ignore_index=True)
    if result.symbol.duplicated().any():
        raise ValueError("ambiguous fiscal year estimates")
    return result.assign(report_date=observed, forecast_year=observed.year)


def fetch_event(name: str, start: date, end: date, observed: date) -> tuple[pd.DataFrame, str]:
    """Fetch dated events or a current-year EPS estimate as sampled on observed."""
    if start > end or end > observed:
        raise ValueError("invalid event window")
    rows = _notices(start, end) if name == "stock_announcement" else _pages(name, start, end)
    origin = "eastmoney." + ("ann" if name == "stock_announcement" else REPORTS[name][0])
    if not rows:
        return pd.DataFrame(), origin
    if name == "stock_announcement":
        start = max(start, end - timedelta(days=2))
        frame = _announcements(rows)
        stamp = "announce_date"
    else:
        raw = pd.DataFrame(rows)
        code = "SECURITYCODE" if name == "major_contract" else "SECURITY_CODE"
        data = raw.loc[raw[code].astype("string").str.fullmatch(A_SHARE, na=False)].copy()
        data["symbol"] = data[code].map(lambda s: normalize_cn_symbol(s)[1])
        if name == "analyst_forecast":
            frame = _estimates(data, observed)
            stamp = "report_date"
            start = end = observed
        else:
            if name == "insider_trade":
                stamp = "trade_date"
                mapping = {
                    "CHANGE_DATE": stamp,
                    "PERSON_NAME": "trader_name",
                    "PERSON_DSE_RELATION": "relation",
                    "CHANGE_SHARES": "change_shares",
                    "AVERAGE_PRICE": "change_price",
                    "CHANGE_AFTER_HOLDNUM": "hold_shares_after",
                    "CHANGE_REASON": "change_type",
                }
            else:
                stamp = "announce_date"
                mapping = {
                    "DIM_RDATE": stamp,
                    "CONTRACTNAME": "contract_name",
                    "CONTRACTTYPENAME": "contract_type",
                    "COUNTERPARTY": "counterpart",
                    "AMOUNTS": "contract_amount",
                    "ZSNDYYSRBL": "revenue_ratio",
                }
            frame = data[["symbol", *mapping]].rename(columns=mapping)
    if not frame.empty:
        frame[stamp] = pd.to_datetime(frame[stamp], errors="raise").dt.date
        if not frame[stamp].between(start, end).all():
            raise ValueError("ignored date")
        for field in (
            "eps_mean",
            "change_shares",
            "change_price",
            "hold_shares_after",
            "contract_amount",
            "revenue_ratio",
        ):
            if field in frame:
                frame[field] = pd.to_numeric(frame[field], errors="raise")
                if not np.isfinite(frame[field].dropna()).all():
                    raise ValueError("invalid numeric value")
    return frame, origin
