"""Optional feeds that can have separate Tushare entitlements."""

import hashlib

import pandas as pd

from scripts.fulla_coverage import read
from scripts.fulla_intraday import complete_minutes, minute_coverage, minute_sessions, universe
from scripts.fulla_news import SINA_NAME

OPTIONAL = (
    "ah_premium",
    "index_minute",
    "stock_minute",
    "theme_meta",
    "concept_member",
    "theme_stock",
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


def reported(refresh, audit):
    """Cycle through a bounded subset of actual active codes. Keep announcement dates."""
    name, key, api = (
        ("stock_info", "symbol", "fina_audit") if audit else ("fund_list", "fund_code", "fund_portfolio")
    )
    data = getattr(refresh, "active_listings", None) if audit else None
    if data is None:
        data = read(refresh.source, name)
    if data.empty:
        return pd.DataFrame()
    if audit:
        if "delist_date" in data:
            data = data[data.delist_date.isna()]
        pattern = r"\d{6}\.(?:SH|SZ|BJ)"
    else:
        if "fund_type" in data:
            data = data[data.fund_type.str.contains("股票|混合", na=False)]
        pattern = r"\d{6}\.OF"
    codes = sorted(data.loc[data[key].astype("string").str.fullmatch(pattern, na=False), key].unique())
    if not codes:
        return pd.DataFrame()
    n = min(40 if audit else 20, len(codes))
    stride = 1 if audit else 7
    offset = (refresh.observed.toordinal() // stride * n) % len(codes)
    start = (pd.Timestamp(refresh.end) - pd.Timedelta(days=540 if audit else 215)).strftime("%Y%m%d")
    stop = refresh.window["end_date"]
    parts = []
    sample = (codes + codes)[offset : offset + n]
    for code in sample:
        rows = refresh.pages(api, ts_code=code, start_date=start, end_date=stop)
        if rows.empty:
            continue
        if not rows.ts_code.eq(code).all():
            raise ValueError("ignored code")
        ann = pd.to_datetime(rows.ann_date.astype("string"), format="%Y%m%d", errors="coerce")
        period = pd.to_datetime(rows.end_date.astype("string"), format="%Y%m%d", errors="coerce")
        parts.append(rows.loc[ann.le(pd.Timestamp(stop)) & ann.ge(period) & period.ge(pd.Timestamp(start))])
    result = (
        pd.concat(parts, ignore_index=True).assign(fetch_date=refresh.observed) if parts else pd.DataFrame()
    )
    result.attrs["sample"] = {
        "eligible": len(codes),
        "requested": sample,
        "reported": sorted(result.ts_code.unique().tolist()) if not result.empty else [],
    }
    return result


def calendar_values(data):
    """Retain original units. Only unambiguous numeric and percent-point quotes get numbers."""
    raw = data.copy()
    for key in ("value", "pre_value", "fore_value"):
        if key not in raw:
            continue
        text = raw[key].astype("string").str.strip().replace(["", "--", "-", "N/A"], pd.NA)
        raw[key + "_raw"] = text
        numeric = text.str.extract(r"^([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+))[%\uFF05]?$", expand=False)
        raw[key] = pd.to_numeric(numeric, errors="coerce")
    return raw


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
        codes = universe(refresh, stocks)
        sessions = minute_sessions(refresh)
        requested = sorted(set(refresh.days).union(sessions))
        first = pd.Timestamp(requested[0]).date()
        records = []
        for code in codes:
            raw = refresh.call(
                api,
                ts_code=code,
                freq="1min",
                start_date=f"{first} 09:00:00",
                end_date=f"{refresh.end} 15:01:00",
            )
            if raw.empty:
                if not stocks:
                    raise ValueError("missing index minute sample")
                continue
            if len(raw) >= 8000 or not raw.ts_code.eq(code).all():
                raise ValueError("incomplete minute sample")
            stamps = pd.to_datetime(raw.trade_time)
            bars = raw.rename(columns={"vol": "volume"}).assign(
                date=stamps.dt.date, time=stamps.dt.strftime("%H:%M:%S")
            )
            records.append(complete_minutes(bars, code, field, requested))
        if not records:
            raise ValueError("minutes unavailable")
        frame = pd.concat(records, ignore_index=True)
        minute_coverage(refresh, frame, codes, field, sessions)
        if frame.empty or frame.attrs["coverage"]["missing_by_day"]:
            raise ValueError("incomplete minute coverage")
        return frame, api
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
            return pd.DataFrame(
                [{"source_id": src, "name": SINA_NAME, "fetch_date": refresh.observed}]
            ), "news"
        raw = raw.dropna(subset=["content", "datetime"]).copy()
        raw["pub_ts"] = pd.to_datetime(raw.datetime)
        raw["date"] = raw.pub_ts.dt.date
        raw["first_seen_at"] = pd.Timestamp.now(tz="Asia/Shanghai").tz_localize(None)
        raw["content_hash"] = raw.content.map(lambda x: hashlib.sha256(x.encode()).hexdigest())
        return raw.assign(source_id=src, source=src), "news"
    if name == "eco_calendar":
        return calendar_values(refresh.pages("eco_cal", **refresh.window)), "eco_cal"
    if name == "gold_price":
        raw = refresh.call("sge_daily", ts_code="Au99.99", **refresh.window)
        return raw.rename(columns={"trade_date": "date", "close": "gold_price_cny"}), "sge_daily"
    if name in ("top_shareholders", "top10_float_shareholders"):
        api = "top10_holders" if name == "top_shareholders" else "top10_floatholders"
        window = dict(refresh.window)
        if "start_date" in window or "end_date" in window:
            # For these two endpoints ranges describe report periods. Disclosure
            # scans require each calendar day, including weekend announcements.
            from scripts.fulla_filing_resolution import holder_announcements

            raw = holder_announcements(refresh, api, **window)
        else:
            # A per-company witness is requested by stock and report period.
            raw = refresh.pages(api, **window)
        if raw.empty:
            return raw, api
        # An amended filing may repeat every holder. Rank each actual filing separately.
        filing = ["ts_code", "end_date", "ann_date"]
        if raw.duplicated([*filing, "holder_name"]).any() and not getattr(
            refresh, "screen_holder_filings", False
        ):
            raise ValueError("ambiguous shareholder ranks")
        raw = raw.assign(hold_amount=pd.to_numeric(raw.hold_amount, errors="raise"))
        raw = raw.assign(rank=raw.groupby(filing).hold_amount.rank(method="min", ascending=False))
        # Ties receive the same rank. append() quarantines conflicting identities
        # instead of using row order to invent a business key.
        return raw.rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "ann_date": "pub_date",
                "holder_name": "shareholder_name",
                "hold_amount": "holding_shares",
                "hold_ratio": "holding_ratio",
                "hold_change": "change",
                "holder_type": "shareholder_type",
            }
        ), api
    if name == "audit_opinion":
        raw = reported(refresh, audit=True)
        out = raw.rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "audit_result": "opinion_type",
                "audit_agency": "auditor",
            }
        )
        if "ann_date" in out.columns and "announce_date" not in out.columns:
            out["announce_date"] = out["ann_date"]
        return out, "fina_audit"
    if name == "revenue_composition":
        # Product breakdowns are commonly available in half-year and annual reports.
        # Select a period after the filing window, not the last few calendar days.
        end = refresh.end
        year = end.year if end.month >= 9 else end.year - 1
        period = f"{year}1231" if 5 <= end.month <= 8 else f"{year}0630"
        raw = refresh.pages("fina_mainbz_vip", type="P", period=period)
        if not raw.empty:
            if not raw.end_date.astype(str).eq(period).all():
                raise ValueError("ignored date")
            if "curr_type" in raw:
                raw = raw.loc[raw.curr_type.eq("CNY")]
            raw = raw.assign(fetch_date=refresh.observed)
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
        raw = reported(refresh, audit=False)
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
        return normalize_pledge(raw), "pledge_detail"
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


def normalize_pledge(raw):
    """End of the planned term and an actual release can both be provided."""
    if raw.empty:
        return raw.copy()
    if raw.columns.duplicated().any():
        raise ValueError("duplicated pledge columns")
    frame = raw.copy()
    for src, dest, scale in (
        ("pledge_amount", "pledge_shares", 10000),
        ("pledged_amount", "total_shares_pledged", 10000),
        ("p_total_ratio", "pledge_ratio", 0.01),
        # Tushare pledge_detail (doc 111) reports the holder's stake
        # here. It does not publish the issuer's aggregate pledge ratio.
        ("h_total_ratio", "holding_ratio", 0.01),
        ("holding_amount", "holding_shares", 10000),
    ):
        if src in frame:
            frame[dest] = pd.to_numeric(frame[src], errors="raise") * scale
    if "holder_name" in frame:
        if "pledgor" in frame and "pledgee" not in frame:
            frame["pledgee"] = frame.pledgor
        frame["pledgor"] = frame.holder_name
    return frame.rename(columns={"ts_code": "symbol", "ann_date": "announce_date"})
