"""Private SPY/VIX revision evidence, outside the market lake and its CURRENT pointer.

Use the issuer's official exchange close for SPY and Cboe's VIX daily close. Trade dates identify US
sessions only. An observation becomes visible after both responses have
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
SPY = "https://www.ssga.com/us/en/intermediary/etfs/state-street-spdr-sp-500-etf-trust-spy"
VIX = "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv"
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
    if set(data) != required or data.empty or data.isna().any().any() or data.trade_date.duplicated().any():
        raise ValueError("Invalid US observation schema or keys")
    if not data.source.eq(SOURCE).all():
        raise ValueError("Unexpected observation source")
    if not all(data[k].str.fullmatch(r"[a-f0-9]{64}").all() for k in ("spy_sha256", "vix_sha256")):
        raise ValueError("Missing quote evidence")
    for key in ("requested_at", "observed_at"):
        if data[key].nunique() != 1 or str(data[key].dt.tz) != "Asia/Shanghai":
            raise ValueError("Invalid observation time")
    requested = data.requested_at.iloc[0]
    if requested > data.observed_at.iloc[0] or any(d != _last_close(requested) for d in data.trade_date):
        raise ValueError("Invalid US close chronology")
    values = data[["SPY", "VIX"]].to_numpy(float)
    if not np.isfinite(values).all() or not (values > 0).all():
        raise ValueError("Invalid closing values")


def collect(archive: Path):
    requested = shanghai_now()
    spy_response = _fetch(SPY)
    us_day, spy = _spy(spy_response)
    vix_response = _fetch(VIX)
    vix_day, vix = _vix(vix_response)
    if us_day != vix_day or us_day != _last_close(requested):
        raise ValueError("Missing or mismatched last completed US session")
    observed = shanghai_now()
    data = pd.DataFrame(
        [
            {
                "trade_date": us_day,
                "SPY": spy,
                "VIX": vix,
                "requested_at": requested,
                "observed_at": observed,
                "source": SOURCE,
                "spy_sha256": hashlib.sha256(spy_response).hexdigest(),
                "vix_sha256": hashlib.sha256(vix_response).hexdigest(),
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
        "file": target.name,
        "rows": len(data),
        "last_us_session": str(us_day),
        "observed_at": observed.isoformat(),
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
        if name == "preopen":
            sub.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)
    if args.mode == "collect":
        report = collect(args.archive)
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
