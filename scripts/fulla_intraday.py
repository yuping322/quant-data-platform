"""Independent, bounded alternatives for unavailable intraday subscriptions."""

from __future__ import annotations

import json
import re
import time

import numpy as np
import pandas as pd
import requests

from qdata.providers._free_utils import normalize_cn_symbol
from scripts.fulla_coverage import read


def universe(refresh, stocks):
    weights = read(refresh.source, "index_weight", ["date", "index_code", "symbol"])
    dates = pd.to_datetime(weights.date)
    weights = weights.assign(date=dates).loc[dates.dt.date <= refresh.end].copy()
    if not stocks:
        return sorted(weights.index_code.dropna().unique())
    weights = weights[weights.index_code == "000016.SH"]
    codes = sorted(weights.loc[weights.date == weights.date.max(), "symbol"].unique())
    if len(codes) != 50 or not all(re.fullmatch(r"6\d{5}\.SH", c) for c in codes):
        raise ValueError("invalid SSE 50 membership")
    return codes


def get(url, **params):
    for attempt in range(2):
        time.sleep(0.25 if not attempt else 2)
        try:
            response = requests.get(url, params=params, timeout=(4, 10))
            response.raise_for_status()
            return response
        except requests.RequestException:
            if attempt:
                raise


# End-stamped sessions. Sina folds the final call auction into the closing
# print. Stocks omit 14:58 and 14:59, indices omit only 14:59.
_SESSION = frozenset(
    f"{minute // 60:02}:{minute % 60:02}:00"
    for minute in (*range(9 * 60 + 31, 11 * 60 + 31), *range(13 * 60 + 1, 15 * 60 + 1))
)


def minute_sessions(refresh):
    # A daily supplement only looks back three calendar days. Include five
    # confirmed sessions even over weekends, extended holidays or a missed job.
    if hasattr(refresh, "open"):
        days = refresh.open[refresh.open.date <= refresh.end][-5:].strftime("%Y%m%d").tolist()
    else:
        days = refresh.days[-5:]
    if not days or days[-1] != refresh.end.strftime("%Y%m%d"):
        raise ValueError("unconfirmed minute session")
    return days


def complete_minutes(data, code, field, sessions):
    """Retain whole symbol-days only. Missing sessions are assessed across the universe."""
    required = _SESSION - ({"14:58:00", "14:59:00"} if field == "symbol" else {"14:59:00"})
    frame = data.loc[pd.to_datetime(data.date).dt.strftime("%Y%m%d").isin(sessions)].copy()
    columns = ["open", "high", "low", "close", "volume"]
    for col in columns + (["amount"] if "amount" in frame else []):
        frame[col] = pd.to_numeric(frame[col], errors="raise")
    valid = (
        np.isfinite(frame[columns]).all(axis=1)
        & frame.volume.ge(0)
        & frame.low.gt(0)
        & frame.close.between(frame.low, frame.high)
        & frame.open.between(frame.low, frame.high)
    )
    complete = []
    for day, bars in frame.groupby("date"):
        stamps = set(bars.time)
        if (
            len(stamps) == len(bars)
            and required <= stamps <= _SESSION | {"09:30:00"}
            and valid.loc[bars.index].all()
        ):
            complete.append(day)
    return frame.loc[frame.date.isin(complete)].assign(**{field: code}, freq="1min")


def minute_coverage(refresh, frame, codes, field, sessions):
    """Count missing active securities separately from dated suspension notices."""
    seen = {day.strftime("%Y%m%d"): set(group[field]) for day, group in frame.groupby("date")}
    gaps = {day: set(codes) - seen.get(day, set()) for day in sessions}
    suspended = {}
    if field == "symbol" and any(gaps.values()):
        events = read(refresh.source, "stock_suspend")
        if {"date", "symbol", "suspend_type"} <= set(events):
            dates = pd.to_datetime(events.date.astype("string"), format="mixed").dt.strftime("%Y%m%d")
            for day, missing in gaps.items():
                notices = events.loc[dates.eq(day)]
                paused = set(notices.loc[notices.suspend_type.eq("S"), "symbol"])
                resumed = set(notices.loc[notices.suspend_type.eq("R"), "symbol"])
                excused = missing & (paused - resumed)
                if excused:
                    suspended[day] = sorted(excused)
                    missing.difference_update(excused)
    frame.attrs["coverage"] = {
        "expected_codes": len(codes),
        "latest_codes": len(seen.get(sessions[-1], set())),
        "missing_codes": sorted(gaps[sessions[-1]]),
        "missing_by_day": {day: sorted(missing) for day, missing in gaps.items() if missing},
        "suspended_by_day": suspended,
    }


def minutes(code, field, sessions):
    symbol = normalize_cn_symbol(code)[2]
    r = get(
        "https://quotes.sina.cn/cn/api/jsonp_v2.php/=/CN_MarketDataService.getKLineData",
        symbol=symbol,
        scale=1,
        ma="no",
        datalen=1970,
    )
    data = pd.DataFrame(json.loads(r.text.split("=(", 1)[1].split(");", 1)[0]))
    dt = pd.to_datetime(data.day, format="%Y-%m-%d %H:%M:%S")
    data["date"] = dt.dt.date
    data["time"] = dt.dt.strftime("%H:%M:%S")
    # The oldest day can be truncated by the rolling provider window.
    data = data.loc[dt.dt.date > dt.min().date()]
    verified = complete_minutes(data, code, field, sessions)
    if verified.empty:
        raise ValueError("no complete minute day")
    return verified


def auction(code, sessions):
    """Match an actual 09:25 execution with the dated opening print, never infer it from OHLC."""
    symbol = normalize_cn_symbol(code)[2]
    response = get("https://stock.gtimg.cn/data/index.php", appn="detail", action="data", c=symbol, p=0)
    prefix = f"v_detail_data_{symbol}="
    if not response.text.strip().startswith(prefix):
        raise ValueError("unexpected tick header")
    page, trades = json.loads(response.text.strip().removeprefix(prefix).rstrip(";"))
    idx, stamp, price, _, lots, amount, _ = trades.split("|", 1)[0].split("/")
    if page != 0 or idx != "0" or not re.fullmatch(r"09:25:[0-5]\d", stamp):
        raise ValueError("no opening execution")
    daily = get("https://web.ifzq.gtimg.cn/appstock/app/day/query", code=symbol).json()
    matches = []
    for d in daily["data"][symbol]["data"]:
        if d["date"] not in sessions or not d["data"]:
            continue
        t, p, v, a = d["data"][0].split()[:4]
        if (
            t == "0930"
            and float(p) == float(price)
            and int(v) == int(lots)
            and abs(float(a) - float(amount)) < 1
        ):
            matches.append(d["date"])
    volume = int(lots) * 100
    if (
        len(matches) != 1
        or volume <= 0
        or float(price) <= 0
        or abs(float(price) * volume - float(amount)) > 1
    ):
        raise ValueError("unconfirmed auction date or units")
    return pd.DataFrame(
        [
            {
                "symbol": code,
                "date": matches[0],
                "time": stamp,
                "price": float(price),
                "volume": volume,
                "amount": float(amount),
            }
        ]
    )


def fallback(refresh, name):
    stocks = name != "index_minute"
    field = "symbol" if stocks else "index_code"
    codes = universe(refresh, stocks)
    is_auction = name == "call_auction"
    sessions = refresh.days if is_auction else minute_sessions(refresh)
    pieces = []
    missing = []
    started = time.monotonic()
    for code in codes:
        if time.monotonic() - started > 150:
            raise TimeoutError("intraday time budget")
        try:
            part = auction(code, sessions) if is_auction else minutes(code, field, sessions)
            if pd.to_datetime(part.date).max().date() < refresh.end:
                missing.append(code)
            pieces.append(part)
        except (IndexError, ValueError, KeyError, TypeError, requests.RequestException):
            missing.append(code)
            if len(missing) == 5 and not pieces:
                break
    if not pieces:
        raise ValueError("no verified intraday records")
    frame = pd.concat(pieces, ignore_index=True)
    origin = "tencent.opening_tick" if is_auction else "sina.minute"
    if not is_auction:
        minute_coverage(refresh, frame, codes, field, sessions)
        return frame, origin
    frame.attrs["coverage"] = {
        "expected_codes": len(codes),
        "latest_codes": len(codes) - len(missing),
        "missing_codes": missing,
    }
    return frame, origin
