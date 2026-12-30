"""Collect completed Shanghai calendar days from the public Sina Finance 7x24 feed."""

import hashlib
import json
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from qdata.contracts import DEFAULT_CONTRACTS
from scripts.fulla_coverage import max_day

_URL = "https://zhibo.sina.com.cn/api/zhibo/feed"
SINA_NAME = "新浪财经7x24"
_PAGE_SIZE = 100
_MAX_PAGES = 80
DEFAULT_NEWS_DAYS = 3
_MAX_DAYS = 5
_A_SHARE = re.compile(r"(?:sh(?:60[0135]|688)|sz(?:00[0-3]|30[01])|bj(?:43\d|8[378]\d|920))[0-9]{3}")


def news_lookback(source: Path, observed: date) -> int:
    """Compute once before appending to keep all article and view windows aligned."""
    latest = max_day(source, "news_flash", "pub_date")
    if latest is None:
        return DEFAULT_NEWS_DAYS
    missing = (observed - latest).days - 1
    if missing > _MAX_DAYS:
        print(f"::warning::Sina feed is missing {missing} days, recovering the last {_MAX_DAYS}")
    return min(_MAX_DAYS, max(DEFAULT_NEWS_DAYS, missing))


def news_start(observed: date, days: int) -> date:
    if not isinstance(days, int) or not DEFAULT_NEWS_DAYS <= days <= _MAX_DAYS:
        raise ValueError("Sina news window must cover 3 to 5 completed days")
    return observed - timedelta(days=days)


def _page(session, number, deadline):
    params = {
        "page": number,
        "page_size": _PAGE_SIZE,
        "pagesize": _PAGE_SIZE,
        "zhibo_id": 152,
        "tag_id": "0",
        "dire": "f",
        "dpc": "1",
        "type": "1",
    }
    for attempt in range(3):
        if time.monotonic() >= deadline:
            raise TimeoutError("Sina news time budget exhausted")
        try:
            response = session.get(_URL, params=params, timeout=(4, 12))
            response.raise_for_status()
            result = response.json()["result"]
            if int(result["status"]["code"]) != 0:
                raise ValueError("Sina feed unavailable")
            feed = result["data"]["feed"]
            rows = feed["list"]
            # totalPage is capped by the service even for valid subsequent pages.
            if int(feed["page_info"]["page"]) != number or len(rows) != _PAGE_SIZE:
                raise ValueError("incomplete Sina page")
            if len({row["id"] for row in rows}) != len(rows):
                raise ValueError("duplicate Sina page records")
            return rows
        except (requests.RequestException, KeyError, TypeError, ValueError) as exc:
            if attempt == 2:
                raise ValueError(f"Sina news page {number} unavailable or incomplete") from exc
            time.sleep(2**attempt)


def _articles(observed, days):
    start = news_start(observed, days)
    deadline = time.monotonic() + 180
    articles = {}
    oldest = None
    with requests.Session() as session:
        for page in range(1, _MAX_PAGES + 1):
            if page > 1:
                time.sleep(0.2)
            rows = _page(session, page, deadline)
            stamps = [datetime.strptime(row["create_time"], "%Y-%m-%d %H:%M:%S") for row in rows]
            if stamps != sorted(stamps, reverse=True) or (oldest and stamps[-1] >= oldest):
                raise ValueError("Sina news pagination did not advance in time order")
            if page == 1 and stamps[0].date() < observed:
                raise ValueError("Sina feed does not cover the end of the requested interval")
            oldest = stamps[-1]
            for stamp, row in zip(stamps, rows, strict=True):
                if not start <= stamp.date() < observed or int(row.get("is_delete", 0)):
                    continue
                article = str(row["id"])
                content = row["rich_text"].strip()
                if not article.isdecimal() or not content:
                    raise ValueError("Invalid Sina article")
                # New live items can shift the page boundary during a download.
                if article in articles:
                    if articles[article][:2] != (stamp, content):
                        raise ValueError("Conflicting Sina article")
                    continue
                articles[article] = stamp, content, row
            if oldest.date() < start:
                break
        else:
            raise ValueError(f"Sina news depth insufficient to cover {start} after {_MAX_PAGES} pages")
    if len({stamp.date() for stamp, _, _ in articles.values()}) != days:
        raise ValueError("Missing full day of Sina news")
    return articles


def _symbols(ext):
    """Use explicit provider tags only. Funds, indices and overseas tags are excluded."""
    symbols = set()
    for field in ("stocks", "stocks_new"):
        for item in ext.get(field) or []:
            tag = str(item.get("symbol", "")).lower()
            if _A_SHARE.fullmatch(tag):
                symbols.add(f"{tag[2:]}.{tag[:2].upper()}")
    return sorted(symbols)


def fetch_news(observed: date, *, days: int = DEFAULT_NEWS_DAYS) -> dict[str, pd.DataFrame]:
    """Return a consistent set of frames or fail before returning any partial batch."""
    articles = _articles(observed, days)
    seen = datetime.now(ZoneInfo("Asia/Shanghai")).replace(tzinfo=None)
    raw, flashes, stocks = [], [], []
    for article, (stamp, content, row) in articles.items():
        ext = json.loads(row.get("ext") or "{}")
        url = row.get("docurl") or ext.get("docurl") or None
        headline = re.match(r"【([^】]+)】", content)
        shared = {"source": "sina", "title": headline[1] if headline else None, "content": content}
        raw.append(
            {
                **shared,
                "date": stamp.date(),
                "content_hash": hashlib.sha256(content.encode("utf-8")).hexdigest(),
                "source_id": "sina",
                "url": url,
                "pub_ts": stamp,
                "first_seen_at": seen,
            }
        )
        # The flash and stock contracts use source_id as an article key.
        event = {**shared, "source_id": f"sina:{article}", "pub_date": stamp.date()}
        flashes.append({**event, "pub_time": stamp.strftime("%H:%M:%S")})
        stocks.extend({**event, "symbol": symbol, "url": url} for symbol in _symbols(ext))
    return {
        "news_raw": pd.DataFrame(raw).drop_duplicates("content_hash", keep="last"),
        "news_flash": pd.DataFrame(flashes),
        "stock_news": pd.DataFrame(stocks, columns=DEFAULT_CONTRACTS.get("stock_news").field_names),
        "news_sources": pd.DataFrame([{"source_id": "sina", "name": SINA_NAME, "fetch_date": observed}]),
    }
