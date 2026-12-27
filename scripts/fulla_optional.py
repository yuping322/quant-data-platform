"""Optional feeds that can have separate Tushare entitlements."""

import hashlib

import pandas as pd

from qdata.providers import ProviderRequest
from qdata.providers.tushare_etf import TushareETFProvider
from scripts.fulla_coverage import read

OPTIONAL = (
    "ah_premium",
    "index_minute",
    "stock_minute",
    "theme_meta",
    "concept_member",
    "theme_stock",
    "etf_option_iv_surface",
    "stock_hot_rank",
    "news_raw",
    "news_sources",
    "audit_opinion",
    "eco_calendar",
    "gold_price",
    "revenue_composition",
    "top_shareholders",
    "top10_float_shareholders",
    "fund_portfolio",
    "equity_pledge",
    "stock_pledge_detail",
)


def option_surface(refresh):
    class Client:
        def query(self, api_name, params):
            if api_name == "opt_basic":
                return refresh.pages(api_name, **params).copy()
            return refresh.call(api_name, **params).copy()

    response = TushareETFProvider(client=Client()).fetch(
        ProviderRequest(dataset="etf_option_iv_surface", start=refresh.start, end=refresh.end)
    )
    if response.error:
        raise ValueError("options unavailable")
    return response.data, "tushare.opt_daily"


def optional(refresh, name):
    if name == "ah_premium":
        raw = refresh.batches("stk_ah_comparison")
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "trade_date": "date",
                "close": "a_price",
                "hk_close": "h_price",
                "ah_premium": "premium_rate",
            }
        ), "stk_ah_comparison"
    if name in ("stock_minute", "index_minute"):
        stocks = name == "stock_minute"
        api = "stk_mins" if stocks else "idx_mins"
        field = "symbol" if stocks else "index_code"
        weights = read(refresh.source, "index_weight", ["date", "index_code", "symbol"])
        if stocks:
            weights = weights[weights.index_code == "000016.SH"]
            weights = weights[weights.date == weights.date.max()]
        records = []
        for code in sorted(weights[field].unique()):
            raw = refresh.call(
                api,
                ts_code=code,
                freq="1min",
                start_date=f"{refresh.start} 09:00:00",
                end_date=f"{refresh.end} 15:01:00",
            )
            if raw.empty:
                continue
            if len(raw) >= 8000 or not raw.ts_code.eq(code).all():
                raise ValueError("incomplete minute sample")
            stamps = pd.to_datetime(raw.trade_time)
            records.append(
                raw.rename(columns={"ts_code": field, "vol": "volume"}).assign(
                    date=stamps.dt.date, time=stamps.dt.strftime("%H:%M:%S"), freq="1min"
                )
            )
        return (pd.concat(records, ignore_index=True) if records else pd.DataFrame()), api
    if name == "etf_option_iv_surface":
        return option_surface(refresh)
    if name in ("concept_member", "theme_meta", "theme_stock"):
        concepts = read(refresh.source, "concept_list")
        if concepts.empty:
            return pd.DataFrame(), "ths_index"
        concepts = concepts.loc[concepts.fetch_date.astype(str) == refresh.observed.isoformat()]
        if name == "theme_meta":
            return concepts.rename(columns={"concept_name": "name"}).assign(source="ths_index"), "ths_index"
        if name == "theme_stock":
            members = read(refresh.source, "concept_member")
            if members.empty:
                return members, "ths_member"
            members = members.loc[members.fetch_date.astype(str) == refresh.observed.isoformat()]
            return members.merge(
                concepts[["concept_code", "concept_name"]], on="concept_code", validate="m:1"
            ).rename(columns={"concept_name": "theme_name"}), "ths_member"
        # Rotate a bounded page of boards each week without exhausting daily quotas.
        codes = sorted(concepts.concept_code.unique())
        if not codes:
            return pd.DataFrame(), "ths_member"
        start = (refresh.observed.toordinal() // 7 * 40) % len(codes)
        frames = []
        for code in (codes + codes)[start : start + min(40, len(codes))]:
            raw = refresh.call("ths_member", ts_code=code)
            if not raw.empty and len(raw) < 5000:
                frames.append(
                    raw.rename(
                        columns={"ts_code": "concept_code", "con_code": "symbol", "in_date": "include_date"}
                    ).assign(fetch_date=refresh.observed)
                )
        return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()), "ths_member"
    if name == "stock_hot_rank":
        raw = refresh.call("ths_hot", trade_date=refresh.window["end_date"], market="热股", is_new="Y")
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "ts_name": "stock_name",
                "trade_date": "date",
                "rank": "hot_rank",
                "pct_change": "change_pct",
                "current_price": "price",
            }
        ), "ths_hot"
    if name in ("news_raw", "news_sources"):
        src = "sina"
        raw = refresh.pages(
            "news", src=src, start_date=f"{refresh.end} 00:00:00", end_date=f"{refresh.end} 23:59:59"
        )
        if raw.empty:
            return raw, "news"
        if name == "news_sources":
            return pd.DataFrame([{"source_id": src, "name": src, "fetch_date": refresh.observed}]), "news"
        raw = raw.dropna(subset=["content", "datetime"]).copy()
        raw["pub_ts"] = pd.to_datetime(raw.datetime)
        raw["date"] = raw.pub_ts.dt.date
        raw["first_seen_at"] = pd.Timestamp.now(tz="Asia/Shanghai").tz_localize(None)
        raw["content_hash"] = raw.content.map(lambda x: hashlib.sha256(x.encode()).hexdigest())
        return raw.assign(source_id=src, source=src), "news"
    if name == "eco_calendar":
        return refresh.pages("eco_cal", **refresh.window), "eco_cal"
    if name == "gold_price":
        raw = refresh.call("sge_daily", ts_code="Au99.99", **refresh.window)
        return raw.rename(columns={"trade_date": "date", "close": "gold_price_cny"}), "sge_daily"
    if name in ("top_shareholders", "top10_float_shareholders"):
        api = "top10_holders" if name == "top_shareholders" else "top10_floatholders"
        raw = refresh.pages(api, **refresh.window)
        if raw.empty:
            return raw, api
        if raw.duplicated(["ts_code", "end_date", "holder_name"]).any():
            raise ValueError("ambiguous shareholder ranks")
        raw["rank"] = raw.groupby(["ts_code", "end_date"]).hold_amount.rank(method="min", ascending=False)
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "holder_name": "shareholder_name",
                "hold_amount": "holding_shares",
                "hold_ratio": "holding_ratio",
                "hold_change": "change",
                "holder_type": "shareholder_type",
            }
        ), api
    if name == "audit_opinion":
        raw = refresh.pages("fina_audit", **refresh.window)
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "audit_result": "opinion_type",
                "audit_agency": "auditor",
            }
        ), "fina_audit"
    if name == "revenue_composition":
        raw = refresh.pages("fina_mainbz_vip", type="P", **refresh.window)
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "bz_item": "segment_name",
                "bz_sales": "revenue",
                "bz_cost": "cost",
                "bz_profit": "profit",
            }
        ).assign(segment_type="P"), "fina_mainbz_vip"
    if name == "fund_portfolio":
        raw = refresh.pages("fund_portfolio", **refresh.window)
        return raw.rename(
            columns={
                "ts_code": "fund_code",
                "end_date": "date",
                "amount": "shares",
                "mkv": "market_value",
                "stk_mkv_ratio": "weight",
            }
        ), "fund_portfolio"
    if name in ("equity_pledge", "stock_pledge_detail"):
        raw = refresh.pages("pledge_detail", **refresh.window)
        if not raw.empty:
            raw["pledge_shares"] = raw.pledge_amount * 10000
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "ann_date": "announce_date",
                "holder_name": "pledgor",
                "pledgor": "pledgee",
            }
        ), "pledge_detail"
    raise KeyError(name)


def euro_cross_rates(start, end):
    """ECB euro reference quotes converted to CNY per one unit of foreign currency."""
    import xml.etree.ElementTree as ET

    import requests

    response = requests.get("https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist-90d.xml", timeout=12)
    response.raise_for_status()
    return convert_euros(ET.fromstring(response.content), start, end)


def convert_euros(tree, start, end):
    rows = []
    for day in tree.iter():
        if not start.isoformat() <= day.get("time", "") <= end.isoformat():
            continue
        quotes = {r.get("currency"): float(r.get("rate")) for r in day if r.get("currency")}
        if not {"CNY", "USD", "GBP", "HKD", "JPY"} <= quotes.keys() or min(quotes.values()) <= 0:
            raise ValueError("invalid ECB cross")
        rows.append(
            {
                "date": day.get("time"),
                "eur_cny": quotes["CNY"],
                **{
                    code.lower() + "_cny": quotes["CNY"] / quotes[code]
                    for code in ("USD", "GBP", "JPY", "HKD")
                },
            }
        )
    return pd.DataFrame(rows)
