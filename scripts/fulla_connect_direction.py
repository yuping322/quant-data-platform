"""Separate northbound A-share positions from HK holdings without changing the archive."""

import re
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation

import pandas as pd

from qdata.time_utils import parse_date_series

_FIELDS = {"ts_code": "symbol", "trade_date": "date", "vol": "holding_shares", "ratio": "holding_ratio"}
_EXCHANGES = {"SH": "SH", "SZ": "SZ", "HK": "HK", "沪股通": "SH", "深股通": "SZ", "港股通": "HK"}
# Require A-share blocks as well as the exchange suffix. The same six digits
# can denote a different instrument on the other exchange.
_SH = r"(?:600|601|603|605|688)[0-9]{3}\.SH"
_SZ = r"(?:000|001|002|003|300|301)[0-9]{3}\.SZ"


def _markets(codes):
    codes = codes.astype("string")
    market = pd.Series("other", index=codes.index, dtype="string")
    market.loc[codes.str.fullmatch(_SH, na=False)] = "SH"
    market.loc[codes.str.fullmatch(_SZ, na=False)] = "SZ"
    market.loc[codes.str.fullmatch(r"[0-9]{5}\.HK", na=False)] = "HK"
    market.loc[codes.isin(["000000.SZ", "00000.HK"])] = "other"
    return market


def _counts(markets):
    counts = markets.value_counts()
    return {"rows": len(markets), **{k: int(counts.get(k, 0)) for k in ("SH", "SZ", "HK", "other")}}


def _measures(shares, ratio):
    if any(not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]+)?", str(x)) for x in (shares, ratio)):
        return False
    try:
        volume, pct = Decimal(str(shares)), Decimal(str(ratio))
    except InvalidOperation:
        return False
    return (
        volume.is_finite()
        and pct.is_finite()
        and 0 <= volume < 2**53
        and volume == volume.to_integral_value()
        and 0 <= pct <= 100
        and Decimal(str(float(pct))) == pct
        and (volume > 0 or pct == 0)
    )


def _dated(frame):
    day = frame.date.astype("string")
    return parse_date_series(
        day.where(day.str.fullmatch(r"[0-9]{4}(?:-[0-9]{2}-[0-9]{2}|[0-9]{4})", na=False))
    )


def _valid(frame):
    return pd.Series(
        [_measures(v, p) for v, p in zip(frame.holding_shares, frame.holding_ratio, strict=True)],
        index=frame.index,
        dtype=bool,
    )


def archive_counts(source, through=None):
    """Physical market counts and usable, unique mainland records across all shards."""
    from scripts.fulla_coverage import read

    old = read(source, "north_holdings")
    rows = old.reindex(columns=list(_FIELDS.values()))
    markets = _markets(rows.symbol)
    counts = _counts(markets)
    day = _dated(rows)
    valid = markets.isin(["SH", "SZ"]) & day.notna()
    if through is not None:
        valid &= day.le(pd.Timestamp(through))
    if "exchange" in old:
        valid &= old.exchange.map(_EXCHANGES).eq(markets).fillna(False)
    valid &= ~rows.assign(date=day).duplicated(["date", "symbol"], keep=False)
    available = rows.loc[valid]
    usable = day.loc[available.index][_valid(available)]
    return {
        **counts,
        "valid_northbound": len(usable),
        "latest_northbound": usable.max().date().isoformat() if len(usable) else None,
    }


def north_holdings(fetch):
    """Query each channel explicitly. Reject the window on an invalid mainland response."""
    checks = {
        "archive": archive_counts(fetch.source, fetch.end),
        "queries": {market: Counter() for market in ("SH", "SZ")},
        "invalid_rows": 0,
    }
    parts = []
    for day in fetch.days:
        expected = datetime.strptime(day, "%Y%m%d")
        if expected.strftime("%Y%m%d") != day or not fetch.start <= expected.date() <= fetch.end:
            raise ValueError("Invalid northbound query date")
        for exchange, counts in checks["queries"].items():
            raw = fetch.pages(
                "hk_hold", trade_date=day, exchange=exchange, fields="ts_code,trade_date,vol,ratio,exchange"
            )
            if raw.columns.has_duplicates:
                raise ValueError("Ambiguous hk_hold columns")
            rows = raw.reindex(columns=[*_FIELDS, "exchange"]).rename(columns=_FIELDS).reset_index(drop=True)
            markets = _markets(rows.symbol)
            counts.update(_counts(markets))
            counts["requests"] += 1
            if rows.empty:
                continue
            dates = _dated(rows)
            channel = rows.exchange.map(_EXCHANGES).fillna("")
            hk = markets.eq("HK") & channel.eq("HK")
            selected = markets.eq(exchange) & channel.eq(exchange) & _valid(rows)
            invalid = ~dates.eq(expected) | ~(hk | selected)
            invalid |= selected & rows.symbol.duplicated(keep=False)
            checks["invalid_rows"] += int(invalid.sum())
            if selected.any():
                parts.append(rows.loc[selected, list(_FIELDS.values())].assign(date=expected.date()))
    checks["queries"] = {k: dict(v) for k, v in checks["queries"].items()}
    frame = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=list(_FIELDS.values()))
    if checks["invalid_rows"] or frame.duplicated(["symbol", "date"]).any():
        checks["reason"] = "invalid_northbound_response"
        frame = frame.iloc[:0].copy()
    elif frame.empty:
        checks["reason"] = "no_usable_northbound_records"
    else:
        for field in ("holding_shares", "holding_ratio"):
            frame[field] = pd.to_numeric(frame[field], errors="raise").astype(float)
        markets = _markets(frame.symbol)
        if markets.groupby(frame.date).nunique().lt(2).any():
            checks["reason"] = "partial_northbound_markets"
    checks["accepted_rows"] = len(frame)
    frame.attrs["connect_checks"] = checks
    return frame, "hk_hold"


def report_connect(frame, report):
    """Attach aggregate-only evidence. Old HK rows cannot turn an empty fetch green."""
    checks = frame.attrs["connect_checks"]
    report["connect_checks"] = checks
    reason = checks.get("reason")
    if reason and report.get("state") not in {"failed", "conflict"}:
        report["state"] = "partial" if reason == "partial_northbound_markets" else "unverified"
        report["error"] = reason
    return report
