"""Check closed-session availability before spending time downloading FullA.

Only counts and exception classes cross the runner boundary. A positive sample
never replaces the actual writer's full-universe and snapshot checks.
"""

from __future__ import annotations

import argparse
import math
import os
from collections import Counter
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from scripts.fulla_sessions import APIS, MIN_ROWS, EmptyBatch, batch


def _diagnose(pro, code, stamp, close, counts):
    params = {"ts_code": code}
    for api in ("adj_factor", "adj_factor_vip", "stk_factor_pro", "stk_factor", "stock_basic"):
        try:
            if api == "stock_basic":
                frame = pro.stock_basic(**params, fields="ts_code,list_date")
            else:
                frame = getattr(pro, api)(**params, start_date=stamp, end_date=stamp)
            if frame is None or frame.empty:
                state = "empty"
            elif len(frame) != 1 or frame.ts_code.item() != code:
                state = "ambiguous"
            elif api == "stock_basic":
                state = "new_listing" if str(frame.list_date.item()) == stamp else "other_listing"
            elif str(frame.trade_date.item()).replace("-", "") != stamp:
                state = "wrong_day"
            elif "adj_factor" not in frame:
                state = "missing_field"
            else:
                factor = float(frame.adj_factor.item())
                state = "valid" if math.isfinite(factor) and factor > 0 else "invalid"
                if state == "valid" and api not in {"adj_factor", "adj_factor_vip"}:
                    key = "close_bfq" if "close_bfq" in frame else "close"
                    if key not in frame or not math.isclose(float(frame[key].item()), close, abs_tol=1e-7):
                        state = "close_mismatch"
        except Exception as exc:
            state = type(exc).__name__
        counts[f"{api}.{state}"] += 1


def check_adjustments(pro, day, bars, factors):
    """Reconcile actual instruments, even when both cross sections exceed their floors."""
    if not {"ts_code", "close"} <= set(bars) or not {"ts_code", "adj_factor"} <= set(factors):
        return "invalid_schema"
    for frame in (bars, factors):
        if frame.ts_code.isna().any() or frame.ts_code.duplicated().any():
            return "invalid_keys"
    values = pd.to_numeric(factors.adj_factor, errors="coerce").astype(float)
    valid = values.gt(0) & values.lt(float("inf"))
    missing = bars.loc[~bars.ts_code.isin(factors.loc[valid, "ts_code"])]
    counts = Counter(missing.ts_code.astype(str).str[-2:])
    for _, row in missing.head(12).iterrows():
        _diagnose(pro, row.ts_code, day.strftime("%Y%m%d"), float(row.close), counts)
    print(
        "Adjustment evidence",
        day,
        "missing",
        len(missing),
        "invalid",
        int((~valid).sum()),
        "diagnostic sample",
        min(12, len(missing)),
        dict(sorted(counts.items())),
        flush=True,
    )
    if not missing.empty or not valid.all():
        return "unverified_adjustment"
    return "received"


def probe(pro, day, now):
    cutoff = now.date() - timedelta(days=int(now.hour < 16))
    if day > cutoff:
        raise ValueError("Session has not closed")
    stamp = day.strftime("%Y%m%d")
    try:
        cal = pro.trade_cal(exchange="SSE", start_date=stamp, end_date=stamp)
    except Exception as exc:
        raise ValueError(f"Calendar unavailable: {type(exc).__name__}") from None
    if len(cal) != 1 or str(cal.cal_date.item()) != stamp or str(cal.is_open.item()) != "1":
        raise ValueError("Expected one confirmed open session")
    previous = datetime.strptime(str(cal.pretrade_date.item()), "%Y%m%d").date()
    if previous >= day:
        raise ValueError("Invalid previous session")
    results = {}
    bars = None
    for name, api in APIS.items():
        target = previous if name == "margin_trading" else day
        params = {"ts_code": "000300.SH"} if name == "index_daily" else {}
        minimum = 1 if params else MIN_ROWS.get(name, 1)
        try:
            frame = batch(pro, api, target.isoformat(), **params)
            if params and (len(frame) != 1 or frame.ts_code.item() != params["ts_code"]):
                raise ValueError("Unexpected benchmark")
            status = "sample" if params else "received"
            if len(frame) < minimum:
                status = "short"
            elif name == "stock_daily":
                bars = frame
            elif name == "adj_factor" and bars is not None:
                status = check_adjustments(pro, day, bars, frame)
            results[name] = (status, len(frame))
        except EmptyBatch:
            results[name] = ("no_connect_record" if name == "north_money" else "empty", 0)
        except Exception as exc:
            results[name] = (type(exc).__name__, 0)
        print("Probe", name, api, target, *results[name], flush=True)
    return results


if __name__ == "__main__":
    import tushare as ts

    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    args = parser.parse_args()
    provider = ts.pro_api(os.environ["TUSHARE_TOKEN"], timeout=15)
    provider._DataApi__http_url = "https://api.waditu.com/dataapi"
    counts = probe(provider, args.day, datetime.now(ZoneInfo("Asia/Shanghai")))
    failed = [
        k for k, (state, _) in counts.items() if state not in {"sample", "received", "no_connect_record"}
    ]
    if failed:
        raise SystemExit("Not ready: " + ", ".join(failed))
