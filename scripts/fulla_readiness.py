"""Check closed-session availability before spending time downloading FullA.

Only counts and exception classes cross the runner boundary. A positive sample
never replaces the actual writer's full-universe and snapshot checks.
"""

from __future__ import annotations

import argparse
import os
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from scripts.fulla_sessions import APIS, MIN_ROWS, EmptyBatch, batch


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
