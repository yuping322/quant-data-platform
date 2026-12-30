"""Inspect historical coverage and provider availability without printing records."""

import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from scripts.fulla_sessions import APIS


def inspect(source: Path) -> None:
    for file in sorted(source.rglob("*.parquet")):
        rel = file.relative_to(source)
        name = rel.parts[1].removesuffix(".parquet")
        if name in APIS or any(p.startswith((".", "_")) for p in rel.parts):
            continue
        frame = pd.read_parquet(file)
        dates = {
            c: str(frame[c].dropna().astype(str).max())[:10]
            for c in frame
            if c.endswith("date") or c in ("period", "month", "quarter")
        }
        print("Archive", rel, len(frame), dates, ",".join(frame.columns)[:300])
        if name == "index_weight":
            print("Indices", frame.groupby("index_code").date.max().astype(str).to_dict())


def probe(day: date) -> None:
    import os
    import time

    import tushare as ts

    pro = ts.pro_api(os.environ["TUSHARE_TOKEN"], timeout=12)
    pro._DataApi__http_url = "https://api.waditu.com/dataapi"
    stamp = day.strftime("%Y%m%d")
    window = {"start_date": (day - timedelta(days=30)).strftime("%Y%m%d"), "end_date": stamp}
    quarter = date(day.year, 3 * ((day.month - 1) // 3) + 1, 1) - timedelta(days=1)
    checks = {
        **{
            api: {"trade_date": stamp}
            for api in (
                "fund_share",
                "suspend_d",
                "stock_st",
                "stk_auction_o",
                "opt_daily",
                "cb_yield",
                "stk_limit",
                "etf_share_size",
                "fx_daily",
            )
        },
        "fund_nav": {"nav_date": stamp, "market": "E"},
        "fund_basic": {"market": "E"},
        "etf_basic": {},
        "cb_basic": {},
        "concept": {},
        "stk_holdernumber": {"ann_date": stamp},
        "dividend": {"ex_date": stamp},
        "express_vip": {"ann_date": stamp},
        "forecast_vip": {"ann_date": stamp},
        "repurchase": window,
        "share_float": window,
        "namechange": window,
        "shibor": window,
        "us_tycr": window,
        "yc_cb": {"ts_code": "1001.CB", "curve_type": "0", "trade_date": stamp},
        "cn_ppi": {},
        "cn_cpi": {},
        "cn_m": {},
        "cn_pmi": {},
        "cn_gdp": {},
        "sf_month": {},
        "disclosure_date": {"end_date": quarter.strftime("%Y%m%d")},
        "index_member_all": {"is_new": "Y"},
    }
    for api, params in checks.items():
        try:
            frame = getattr(pro, api)(**params)
            print("Endpoint", api, len(frame), ",".join(frame.columns)[:330], flush=True)
        except Exception as exc:
            print("Unavailable", api, type(exc).__name__, flush=True)
        time.sleep(0.4)


if __name__ == "__main__":
    inspect(Path(sys.argv[1]))
    probe(date.fromisoformat(sys.argv[2]))
