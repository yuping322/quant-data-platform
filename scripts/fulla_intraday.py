"""Independent, bounded alternatives for unavailable intraday subscriptions."""

from __future__ import annotations

import contextlib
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
    dt = pd.to_datetime(data["day"], format="%Y-%m-%d %H:%M:%S")
    data["date"] = dt.dt.date
    data["time"] = dt.dt.strftime("%H:%M:%S")
    # The oldest day can be truncated by the rolling provider window.
    data = data.loc[dt.dt.date > dt.min().date()]
    verified = complete_minutes(data, code, field, sessions)
    if verified.empty:
        raise ValueError("no complete minute day")
    return verified


def opening_tick(symbol, price, units, amount):
    """A dated snapshot may be available after the live tick page has rolled over."""
    response = get("https://stock.gtimg.cn/data/index.php", appn="detail", action="data", c=symbol, p=0)
    prefix = f"v_detail_data_{symbol}="
    if not response.text.strip().startswith(prefix):
        raise ValueError("unexpected tick header")
    page, trades = json.loads(response.text.strip().removeprefix(prefix).rstrip(";"))
    idx, stamp, p, _, v, a, _ = trades.split("|", 1)[0].split("/")
    # The tick page uses rounded lots on both boards. Confirm the integer
    # shares against the reported turnover and the dated snapshot's units.
    shares = round(float(a) / price)
    snapshot_volume = units if symbol.startswith("sh688") else units * 100
    if (
        page != 0
        or idx != "0"
        or not re.fullmatch(r"09:25:[0-5]\d", stamp)
        or float(p) != price
        or shares <= 0
        or int(v) != (shares + 50) // 100
        or abs(shares * price - float(a)) > 0.501
        or (shares != snapshot_volume if symbol.startswith("sh688") else int(v) != units)
        or abs(float(a) + (snapshot_volume - shares) * price - amount) > 0.011
    ):
        raise ValueError("unconfirmed execution timestamp")
    return stamp, shares, float(a)


def auction(code, sessions, opens=None):
    """Tencent labels the opening match 0930, separate from the first continuous minute.

    Only attach the exact 09:25 timestamp if the live page still agrees. On
    rollover retain the snapshot time and require an independent unadjusted open.
    """
    symbol = normalize_cn_symbol(code)[2]
    daily = get("https://web.ifzq.gtimg.cn/appstock/app/day/query", code=symbol).json()
    days = daily["data"][symbol]["data"]
    latest = max(d["date"] for d in days)
    if len({d["date"] for d in days}) != len(days):
        raise ValueError("duplicate opening dates")
    records = []
    for d in days:
        day = d["date"]
        if day not in sessions or not d["data"]:
            continue
        t, p, v, a = d["data"][0].split()[:4]
        price, units, amount = float(p), int(v), float(a)
        # STAR Market quotes use shares, the SSE main board uses 100-share lots.
        volume = units if code.startswith("688") else units * 100
        if (
            t != "0930"
            or not np.isfinite([price, amount]).all()
            or volume <= 0
            or price <= 0
            or amount <= 0
            or abs(price * volume - amount) > 1
        ):
            continue
        if opens is not None and opens.get((code, day)) != price:
            continue
        stamp = None
        if day == latest:
            with contextlib.suppress(
                OverflowError, IndexError, ValueError, TypeError, AttributeError, requests.RequestException
            ):
                stamp, volume, amount = opening_tick(symbol, price, units, amount)
        if not stamp and opens is None:
            continue
        records.append(
            {
                "symbol": code,
                "date": day,
                "time": stamp or "09:30:00",
                "price": price,
                "volume": volume,
                "amount": amount,
            }
        )
    if not records:
        raise ValueError("unconfirmed opening match")
    return pd.DataFrame(records)


def fallback(refresh, name):
    stocks = name != "index_minute"
    field = "symbol" if stocks else "index_code"
    codes = universe(refresh, stocks)
    is_auction = name == "call_auction"
    sessions = minute_sessions(refresh)
    opens = None
    if is_auction:
        from scripts.fulla_derived import recent

        bars = recent(refresh.source, "stock_daily", pd.Timestamp(sessions[0]).date(), refresh.end)
        bars = bars.loc[bars.adjust.eq("none") & bars.symbol.isin(codes)].copy()
        bars["date"] = pd.to_datetime(bars.date).dt.strftime("%Y%m%d")
        opens = bars.set_index(["symbol", "date"], verify_integrity=True).open.round(2).to_dict()
    # Retry a short/malformed HTTP 200 as well as transport errors. Keep
    # verified whole symbol-days between attempts, never splice individual bars.
    required = sessions[-1:] if is_auction else sessions
    pending = list(codes)
    parts = {}
    deadline = time.monotonic() + 300
    attempts = 0
    for attempt, delay in enumerate((0, 5, 15)):
        if delay:
            time.sleep(delay)
        for i, code in enumerate(pending):
            if time.monotonic() >= deadline or (i >= 5 and not parts):
                break
            attempts += 1
            try:
                part = auction(code, sessions, opens) if is_auction else minutes(code, field, sessions)
                if is_auction:
                    part["date"] = pd.to_datetime(part.date, format="%Y%m%d").dt.date
                for day, bars in part.groupby("date"):
                    parts.setdefault((code, day), bars)
            except (IndexError, ValueError, KeyError, TypeError, requests.RequestException):
                continue
        if not parts:
            if time.monotonic() >= deadline:
                raise TimeoutError("intraday time budget")
            continue
        frame = pd.concat(parts.values(), ignore_index=True)
        minute_coverage(refresh, frame, codes, field, required)
        coverage = frame.attrs["coverage"]
        pending = sorted({c for missed in coverage["missing_by_day"].values() for c in missed})
        if not pending or time.monotonic() >= deadline:
            break
        if attempt < 2:
            print("Retrying intraday gaps", name, len(pending), flush=True)
    if not parts:
        raise ValueError("no verified intraday records")
    coverage["requests_by_symbol"] = attempts
    if is_auction:
        coverage["snapshot_times"] = int(frame.time.eq("09:30:00").sum())
    return frame, "tencent.opening_print" if is_auction else "sina.minute"
