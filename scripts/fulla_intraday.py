"""Independent, bounded alternatives for unavailable intraday subscriptions."""

from __future__ import annotations

import json
import re
import time

import pandas as pd
import requests

from qdata.providers._free_utils import normalize_cn_symbol
from scripts.fulla_coverage import read


def universe(refresh, stocks):
    weights = read(refresh.source, "index_weight", ["date", "index_code", "symbol"])
    dates = pd.to_datetime(weights.date)
    weights = weights.loc[dates.dt.date <= refresh.end].copy()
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
    data = data.loc[dt.dt.strftime("%Y%m%d").isin(sessions) & (dt.dt.date > dt.min().date())].copy()
    if data.empty or data.duplicated(["date", "time"]).any():
        raise ValueError("missing or duplicate minute data")
    columns = ["open", "high", "low", "close", "volume"]
    for col in columns + (["amount"] if "amount" in data else []):
        data[col] = pd.to_numeric(data[col], errors="raise")
    if (
        data[columns].isna().any().any()
        or (data.volume < 0).any()
        or (data.low <= 0).any()
        or not data.close.between(data.low, data.high).all()
        or not data.open.between(data.low, data.high).all()
    ):
        raise ValueError("invalid minute data")
    return data.assign(**{field: code}, freq="1min")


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
    pieces = []
    missing = []
    started = time.monotonic()
    for code in codes:
        if time.monotonic() - started > 150:
            raise TimeoutError("intraday time budget")
        try:
            part = auction(code, refresh.days) if is_auction else minutes(code, field, refresh.days[-5:])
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
    frame.attrs["coverage"] = {
        "expected_codes": len(codes),
        "latest_codes": len(codes) - len(missing),
        "missing_codes": missing,
    }
    return frame, origin
