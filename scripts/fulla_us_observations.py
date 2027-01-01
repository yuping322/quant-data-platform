"""Private SPY/VIX revision evidence, outside the market lake and its CURRENT pointer.

Use the issuer's official SPY close or two corroborated unadjusted daily
quotes when the issuer is one session behind. Require Cboe's VIX close.
Trade dates identify US sessions only. A revision becomes visible after all responses have
arrived and passed validation. Preopen reads are offline and never rewrite
files or backdate a newly discovered historical correction.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import io
import json
import os
import re
from datetime import date, datetime, time, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

from qdata.time_utils import SHANGHAI_TZ, shanghai_now

NEW_YORK = ZoneInfo("America/New_York")
SOURCE = "ssga.spy.primary_close+cboe.vix.close.v1"
CORROBORATED = "tencent.spy.raw_day+sina.spy.daily+ssga.spy.prior_close+cboe.vix.close.v1"
SPY = "https://www.ssga.com/us/en/intermediary/etfs/state-street-spdr-sp-500-etf-trust-spy"
VIX = "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv"
TENCENT = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=usSPY.AM,day,,,5,"
SINA = "https://stock.finance.sina.com.cn/usstock/api/json_v2.php/US_MinKService.getDailyK?symbol=SPY"
# NYSE cash-equity holidays, including the national day of mourning in January 2025.
# https://ir.theice.com/press/news-details/2025/NYSE-Group-Announces-2026-2027-and-2028-Holiday-and-Early-Closings-Calendar/default.aspx
# https://www.nyse.com/trade/hours-calendars
CLOSED = {
    2025: {"0101", "0109", "0120", "0217", "0418", "0526", "0619", "0704", "0901", "1127", "1225"},
    2026: {"0101", "0119", "0216", "0403", "0525", "0619", "0703", "0907", "1126", "1225"},
    2027: {"0101", "0118", "0215", "0326", "0531", "0618", "0705", "0906", "1125", "1224"},
    2028: {"0117", "0221", "0414", "0529", "0619", "0704", "0904", "1123", "1225"},
    2029: {"0101", "0115", "0219", "0330", "0528", "0619", "0704", "0903", "1122", "1225"},
}
# Later than NYSE Arca closing auction and end of VIX dissemination, including
# early-close days. This guard is NOT the publication or observation time.
# https://www.nyse.com/trade/hours-calendars
# https://cdn.cboe.com/resources/indices/governance/Volatility_Index_Methodology_Cboe_Volatility_Index.pdf
AFTER_CLOSE = time(17, 0)
# NYSE Arca regular session closing auctions on shortened days.
EARLY_CLOSE = {
    2025: {"0703", "1128", "1224"},
    2026: {"1127", "1224"},
    2027: {"1126"},
    2028: {"0703", "1124"},
    2029: {"0703", "1123", "1224"},
}


def _last_close(at: datetime) -> date:
    if at.tzinfo is None:
        raise ValueError("Timezone required")
    local = at.astimezone(NEW_YORK)
    day = local.date() - timedelta(days=int(local.time() <= AFTER_CLOSE))
    while day.year in CLOSED:
        if day.weekday() < 5 and day.strftime("%m%d") not in CLOSED[day.year]:
            return day
        day -= timedelta(days=1)
    raise ValueError("NYSE calendar requires verified extension")


def _fetch(url):
    response = requests.get(url, timeout=(10, 30))
    response.raise_for_status()
    return response.content


def _previous_session(day):
    return _last_close(datetime.combine(day, time(12), NEW_YORK))


def _sha(payload):
    return hashlib.sha256(payload).hexdigest()


def _spy(payload):
    # State Street publishes NAV and bid/ask midpoint alongside the actual
    # exchange closing price. Refuse to infer the latter from either field.
    document = payload.decode("utf-8")
    text = html.unescape(re.sub(r"<[^>]+>", " ", document))
    text = " ".join(text.replace("\ufeff", " ").split())
    if not re.search(r"\bSPY\b", text) or "SPDR" not in text:
        raise ValueError("Unexpected SPY identity")
    matches = re.findall(
        r"Fund Market Price as of ([A-Z][a-z]{2} \d{1,2},? \d{4})"
        r"(?:(?!Fund Market Price as of).){0,600}?"
        r"Closing Price (?:Closing Price )?Represents the ETF[\u2019']s official closing price "
        r"as reported by the Primary Listing Exchange\. \$([0-9,]+\.\d+)(?: |$)",
        text,
    )
    if len(matches) != 1:
        raise ValueError("Missing or ambiguous official SPY close")
    day, close = matches[0]
    return datetime.strptime(day.replace(",", ""), "%b %d %Y").date(), float(close.replace(",", ""))


def _vix(payload):
    data = pd.read_csv(io.BytesIO(payload))
    if list(data) != ["DATE", "OPEN", "HIGH", "LOW", "CLOSE"] or data.empty:
        raise ValueError("Unexpected Cboe VIX response")
    days = pd.to_datetime(data.DATE, format="%m/%d/%Y", errors="raise")
    if days.hasnans or not days.is_monotonic_increasing or not days.is_unique:
        raise ValueError("Ambiguous Cboe VIX dates")
    return days.iloc[-1].date(), float(data.CLOSE.iloc[-1])


def _bar(values):
    if len(values) != 5 or any(isinstance(x, bool) for x in values):
        raise ValueError("Invalid SPY daily fields")
    op, close, high, low, volume = map(float, values)
    if not np.isfinite([op, close, high, low, volume]).all() or not (
        volume > 0 and 0 < low <= min(op, close) <= max(op, close) <= high
    ):
        raise ValueError("Invalid SPY daily bar")
    return op, close, high, low


def _corroborate(day, prior, prior_close, tencent, sina):
    """Refuse adjusted histories, extended hours, a missing anchor or a disputed daily bar."""
    primary = json.loads(tencent)
    history = json.loads(sina)
    if primary.get("code") != 0:
        raise ValueError("Missing Tencent SPY quote")
    security = primary["data"]["usSPY.AM"]
    quotes = security.get("day", [])
    snapshot = security["qt"]["usSPY.AM"]
    if (
        not isinstance(history, list)
        or len(history) < 2
        or len(quotes) < 2
        or len(snapshot) < 36
        or snapshot[2] != "SPY.AM"
        or snapshot[35] != "USD"
    ):
        raise ValueError("Invalid SPY instrument or currency")
    # The snapshot is a regular-session cross-check only. Never read its
    # after-hours fields or treat the vendor timestamp as a receipt time.
    market_time = datetime.strptime(snapshot[30], "%Y-%m-%d %H:%M:%S").replace(tzinfo=NEW_YORK)
    hour = 13 if day.strftime("%m%d") in EARLY_CLOSE[day.year] else 16
    if market_time.date() != day or (market_time.hour, market_time.minute) != (hour, 0):
        raise ValueError("Unexpected SPY closing auction timestamp")
    expected = [prior.isoformat(), day.isoformat()]
    for dates in ([r[0] for r in quotes], [r["d"] for r in history]):
        if dates[-2:] != expected or any(dates.count(d) != 1 for d in expected):
            raise ValueError("Missing or ambiguous SPY trading dates")
    bars = [_bar(r[1:]) for r in quotes[-2:]]
    other = [_bar([r[k] for k in ("o", "c", "h", "l", "v")]) for r in history[-2:]]
    if bars != other or bars[0][1] != prior_close or float(snapshot[4]) != prior_close:
        raise ValueError("SPY history or prior issuer close disagrees")
    if bars[1] != _bar([snapshot[i] for i in (5, 3, 33, 34, 6)]):
        raise ValueError("SPY closing quote disagrees with daily bar")
    return bars[1][1]


class AwaitingVix(ValueError):
    """Only a one-session lag can be deferred by an early scheduled attempt."""


def _validate(data):
    required = {
        "trade_date",
        "SPY",
        "VIX",
        "requested_at",
        "observed_at",
        "source",
        "spy_sha256",
        "vix_sha256",
    }
    if len(data) != 1 or "source" not in data or data.isna().any().any():
        raise ValueError("Invalid US observation schema or keys")
    hashes = {"spy_sha256", "vix_sha256"}
    if data.source.item() == CORROBORATED:
        hashes.update({"spy_sina_sha256", "spy_ssga_sha256"})
        required.update(hashes | {"issuer_date", "issuer_close"})
    elif data.source.item() != SOURCE:
        raise ValueError("Unexpected observation source")
    if set(data) != required:
        raise ValueError("Invalid US observation schema")
    if not all(data[k].str.fullmatch(r"[a-f0-9]{64}").all() for k in hashes):
        raise ValueError("Missing quote evidence")
    for key in ("requested_at", "observed_at"):
        if data[key].nunique() != 1 or str(data[key].dt.tz) != "Asia/Shanghai":
            raise ValueError("Invalid observation time")
    requested = data.requested_at.iloc[0]
    observed = data.observed_at.iloc[0]
    day = data.trade_date.item()
    if requested > observed or day != _last_close(requested) or day != _last_close(observed):
        raise ValueError("Invalid US close chronology")
    values = data[["SPY", "VIX"]].to_numpy(float)
    if data.source.item() == CORROBORATED:
        if data.issuer_date.item() != _previous_session(day):
            raise ValueError("Invalid issuer reference date")
        values = data[["SPY", "VIX", "issuer_close"]].to_numpy(float)
    if not np.isfinite(values).all() or not (values > 0).all():
        raise ValueError("Invalid closing values")


def collect(archive: Path):
    requested = shanghai_now()
    us_day = _last_close(requested)
    spy_response = _fetch(SPY)
    issuer_day, spy = _spy(spy_response)
    vix_response = _fetch(VIX)
    vix_day, vix = _vix(vix_response)
    if not np.isfinite([spy, vix]).all() or min(spy, vix) <= 0:
        raise ValueError("Invalid US closing values")
    if issuer_day != us_day and issuer_day != _previous_session(us_day):
        raise ValueError(f"Missing SPY session: expected={us_day} issuer={issuer_day}")
    if vix_day != us_day:
        details = f"expected={us_day} issuer={issuer_day} cboe={vix_day}"
        if vix_day == _previous_session(us_day):
            raise AwaitingVix(details)
        raise ValueError(f"Missing Cboe session: {details}")
    evidence = {"source": SOURCE, "spy_sha256": _sha(spy_response)}
    if issuer_day != us_day:
        tencent = _fetch(TENCENT)
        sina = _fetch(SINA)
        evidence = {
            "source": CORROBORATED,
            "spy_sha256": _sha(tencent),
            "spy_sina_sha256": _sha(sina),
            "spy_ssga_sha256": _sha(spy_response),
            "issuer_date": issuer_day,
            "issuer_close": spy,
        }
        spy = _corroborate(us_day, issuer_day, spy, tencent, sina)
    observed = shanghai_now()
    data = pd.DataFrame(
        [
            {
                "trade_date": us_day,
                "SPY": spy,
                "VIX": vix,
                "requested_at": requested,
                "observed_at": observed,
                **evidence,
                "vix_sha256": _sha(vix_response),
            }
        ]
    )
    _validate(data)
    archive.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory(dir=archive) as temporary:
        staged = Path(temporary) / "data.parquet"
        data.to_parquet(staged, index=False, compression="zstd")
        saved = pd.read_parquet(staged)
        _validate(saved)
        pd.testing.assert_frame_equal(data, saved, check_dtype=False)
        digest = hashlib.sha256(staged.read_bytes()).hexdigest()
        target = archive / f"us_v1_{observed:%Y%m%dT%H%M%S%f}_{digest}.parquet"
        try:
            os.link(staged, target)
        except FileExistsError:
            if target.read_bytes() != staged.read_bytes():
                raise ValueError("Observation collision") from None
    return {
        "status": "recorded",
        "file": target.name,
        "rows": len(data),
        "last_us_session": str(us_day),
        "observed_at": observed.isoformat(),
        "source": evidence["source"],
        "issuer_date": str(issuer_day),
        "before_shanghai_open": observed.time() < time(9, 30),
        "sha256": digest,
    }


def preopen(archive: Path, trading_day: date) -> pd.DataFrame:
    """Return the latest observed revision per US session strictly before Shanghai 09:30."""
    cutoff = datetime.combine(trading_day, time(9, 30), SHANGHAI_TZ)
    frames = []
    for path in sorted(archive.glob("us_v1_*.parquet")):
        payload = path.read_bytes()
        if hashlib.sha256(payload).hexdigest() != path.stem.rsplit("_", 1)[-1]:
            raise ValueError("US observation digest mismatch")
        data = pd.read_parquet(io.BytesIO(payload))
        _validate(data)
        if data.observed_at.iloc[0] < cutoff:
            frames.append(data)
    if not frames:
        raise ValueError("No pre-open observation")
    all_rows = pd.concat(frames, ignore_index=True).drop_duplicates()
    if all_rows.duplicated(["trade_date", "observed_at"]).any():
        raise ValueError("Conflicting simultaneous US observations")
    result = all_rows.sort_values("observed_at").drop_duplicates("trade_date", keep="last")
    if result.trade_date.max() != _last_close(cutoff):
        raise ValueError("Previous US trading day not yet observed")
    return result.sort_values("trade_date", ignore_index=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    methods = parser.add_subparsers(dest="mode", required=True)
    for name in ("collect", "preopen"):
        sub = methods.add_parser(name)
        sub.add_argument("archive", type=Path)
        if name == "collect":
            sub.add_argument("--defer-vix", action="store_true", help="Report a one-session Cboe delay")
        else:
            sub.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)
    if args.mode == "collect":
        try:
            report = collect(args.archive)
        except AwaitingVix as exc:
            if not args.defer_vix:
                raise
            report = {"status": "pending_vix", "rows": 0, "reason": str(exc)}
    else:
        data = preopen(args.archive, args.date)
        report = {
            "rows": len(data),
            "last_us_session": str(data.trade_date.max()),
            "latest_observed_at": data.observed_at.max().isoformat(),
        }
    print(json.dumps(report, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
