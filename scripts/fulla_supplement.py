"""Bounded, independent supplement refreshes using the same append-only publication gate."""

from __future__ import annotations

import time
from datetime import date, timedelta
from functools import cache, lru_cache
from typing import Any

import pandas as pd

from qdata.providers import TushareProvider
from qdata.time_utils import parse_date_series, shanghai_now
from scripts.fulla_coverage import APIS, LEGACY, META, append, files_for, max_day, read
from scripts.fulla_derived import derive, recent
from scripts.fulla_index_resolution import BenchmarkError, index_observations
from scripts.fulla_intraday import fallback
from scripts.fulla_macro import fetch_macro
from scripts.fulla_optional import OPTIONAL, euro_cross_rates, optional
from scripts.fulla_share_history import SHARE_MAX_PAGES, SHARE_PAGE_LIMIT, exchange_shares
from scripts.fulla_views import OTHER, STATEMENTS, derive_more, institutional_funds

VIEWS = (
    "index_components",
    "index_valuation",
    "index_weekly",
    "index_monthly",
    "stock_weekly",
    "stock_monthly",
    "market_spot",
    "index_spot",
    "limit_stats",
    "limit_down_pool",
    "limit_up_pool",
    "macro_indicator",
    "macro_series",
)
NEWS = ("news_raw", "news_sources", "news_flash", "stock_news")
NEWS_VIEWS = ("news_sentiment_daily", "industry_news_sentiment", "concept_sentiment")
DAILY = (
    "trading_calendar",
    "stock_info",
    "name_history",
    "etf_list",
    "industry",
    "index_weight",
    "index_components",
    "option_list",
    "option_daily",
    "option_stats",
    "etf_option_iv_surface",
    "block_deal_summary",
    "share_structure",
    "shareholder",
    "repurchase",
    "top10_float_shareholders",
    "top_shareholders",
    "performance_express",
    "equity_pledge",
    "stock_pledge_detail",
    "audit_opinion",
    "shareholder_changes",
    "performance_forecast",
    "dragon_tiger_detail",
    "shibor_rate",
    "stock_suspend",
    "st_history",
    "etf_share_flow",
    "etf_nav_premium",
    "fund_nav",
    "daily_basic",
    "index_valuation",
    "limit_down_pool",
    "limit_up_pool",
    "limit_stats",
    "market_spot",
    "index_spot",
    "currency_exchange_rate",
    "bond_yield",
    "crude_oil",
    "stock_announcement",
    "stock_hot_rank",
    "call_auction",
    "index_minute",
    "stock_minute",
    *NEWS,
    *NEWS_VIEWS,
)
EXTRA = (
    "industry",
    "lof_list",
    "disclosure_date",
    "dividend_detail",
    "option_list",
    "option_daily",
    "chip_distribution",
    "broker_recommend",
    "institutional_research",
    "shareholder_changes",
    "commodity_futures_daily",
    "dragon_tiger_detail",
    "north_holdings",
    "analyst_report",
    "insider_trade",
    "major_contract",
    "analyst_forecast",
    "foreign_trade",
)
SCOPE = {
    "institution_holdings": "仅已公告的基金持仓样本",
    "analyst_forecast": "采集日当年 EPS 预测",
    "crude_oil": "WTI Cushing USD/bbl",
    "foreign_trade": "中国月度商品进出口 / 千美元",
    "stock_news": "新浪快讯明确标记的 A 股",
    "news_sentiment_daily": "新浪标记个股 / 词典法",
    "concept_sentiment": "新浪快讯与已观测概念",
    "industry_news_sentiment": "申万一级 / 按已报道股票等权",
    "audit_opinion": "每日轮换最多40只股票 / 非全市场",
    "fund_portfolio": "每周轮换最多20只股票或混合基金",
    "revenue_composition": "最近披露期结束的半年报或年报按产品统计",
    "bond_yield": "US Treasury",
    "etf_share_flow": "保留公告日 / 未披露公告日的份额自首次实际采集次日可用",
    "stock_announcement": "东财 A 股公告 / 最多近 3 日",
    "fund_nav": "交易所与场外开放式基金",
    "stock_minute": "latest SSE 50",
    "index_minute": "tracked indices",
    "option_daily": "SSE and SZSE",
    "concept_member": "rotating 40 boards",
    "theme_stock": "rotating 40 boards",
}
PERIODS = {
    "cpi_data": ("cn_cpi", {"nt_yoy": "cpi_yoy", "nt_mom": "cpi_mom", "nt_val": "cpi_level"}),
    "ppi_data": ("cn_ppi", {"ppi_yoy": "ppi_yoy", "ppi_mom": "ppi_mom"}),
    "m2_supply": ("cn_m", {}),
    "pmi_index": (
        "cn_pmi",
        {
            "pmi010000": "pmi_manufacturing",
            "pmi020100": "pmi_non_manufacturing",
            "pmi030000": "pmi_composite",
        },
    ),
    "social_financing": ("sf_month", {"inc_month": "total_amount"}),
    "gdp_data": ("cn_gdp", {}),
}


def normalized(raw, mapping):
    frame = raw.rename(columns=mapping).copy()
    if "ts_code" in frame and "symbol" not in frame:
        frame = frame.rename(columns={"ts_code": "symbol"})
    if "trade_date" in frame and "date" not in frame:
        frame = frame.rename(columns={"trade_date": "date"})
    return frame


def normalize_daily_basic(raw):
    """Common FullA units for supplements and historical fills. Market values stay in 万元."""
    frame = normalized(raw, {"float_share": "circulating_shares_10k"})
    for col in ("turnover_rate", "turnover_rate_f"):
        if col in frame:
            frame[col] = pd.to_numeric(frame[col], errors="raise") / 100
    return frame


def normalize_current_industry(raw, observed):
    """One current SW observation per A share, with effective dates kept separately."""
    data = normalized(raw, {"l1_name": "industry_l1", "l2_name": "industry_l2", "l3_name": "industry_l3"})
    data = data.loc[data.symbol.astype("string").str.fullmatch(r"[0-9]{6}\.(?:SH|SZ|BJ)", na=False)].copy()
    if "is_new" in data and not data.is_new.eq("Y").fillna(False).all():
        raise ValueError("unexpected retired industry membership")
    missing = data.industry_l1.astype("string").fillna("").str.strip().eq("")
    if len(data) < 4000 or data.symbol.duplicated().any() or missing.any():
        raise ValueError("incomplete or ambiguous industry universe")
    for col in ("in_date", "out_date"):
        if col in data:
            dates = data[col].replace(r"^\s*$", pd.NA, regex=True)
            data[col] = parse_date_series(dates, errors="raise")
    if "in_date" not in data or data.in_date.notna().mean() <= 0.95:
        raise ValueError("industry in_date coverage too low")
    if data.in_date.gt(pd.Timestamp(observed)).any() or (
        "out_date" in data and data.out_date.lt(pd.Timestamp(observed)).any()
    ):
        raise ValueError("inactive industry membership")
    return data.assign(source="SW", is_new="Y", fetch_date=observed)


def concat(parts):
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


class Refresh:
    screen_holder_filings = True

    def __init__(self, source, end, observed, days, call):
        self.source = source
        self.active_listings = None
        self.news = None
        self.news_failed = False
        self.news_days = 3
        self.fallbacks = {}
        self.end = end
        self.observed = observed
        self.share_clock = None
        self.excluded_off_exchange = 0
        self.trial_seat_witness = False
        self.period = days
        self.start = end - timedelta(days=days)
        self.call = lru_cache(maxsize=96)(call)
        self.calendar = read(source, "trading_calendar", ["date", "is_trading_day"])
        self.open = pd.DatetimeIndex(
            pd.to_datetime(
                self.calendar.loc[
                    self.calendar.is_trading_day.astype(str).str.lower().isin(["1", "true", "1.0"]), "date"
                ]
            ).unique()
        ).sort_values()
        self.days = [d.strftime("%Y%m%d") for d in self.open if self.start <= d.date() <= end]
        self.window = {"start_date": self.start.strftime("%Y%m%d"), "end_date": end.strftime("%Y%m%d")}

    def _matches_express(self, frame, day):
        """Require the exact dated key set and matching metrics for the positive control."""
        old = read(self.source, "performance_express")
        old = old.loc[parse_date_series(old.announce_date).dt.date.eq(day)]
        keys = ["symbol", "period"]
        fields = ["operating_revenue", "net_profit", "eps", "roe"]

        def comparable(data):
            subset = data.reindex(columns=keys + fields).copy()
            subset["period"] = parse_date_series(subset.period, errors="raise").dt.strftime("%Y-%m-%d")
            # A Parquet StringDtype and the SDK's object dtype otherwise compare
            # unequal inside a pandas 2.x MultiIndex even for identical text.
            subset[keys] = subset[keys].astype("string")
            return subset.set_index(keys).sort_index().apply(pd.to_numeric, errors="raise").astype(float)

        actual, prior = comparable(frame), comparable(old)
        return (
            not actual.empty
            and actual.index.is_unique
            and not actual.index.to_frame().isna().any().any()
            and actual.notna().any(axis=1).all()
            and actual.equals(prior)
        )

    def pages(self, api, **kwargs):
        parts = []
        seen = set()
        size = (
            5000
            if api in ("fund_basic", "stock_basic", "share_float", "disclosure_date", "opt_basic")
            else 1000
        )
        if api == "eco_cal":
            size = 100
        if api == "stk_surv":
            size = 400
        if api == "fund_share":
            size = SHARE_PAGE_LIMIT
        for i in range(SHARE_MAX_PAGES if api == "fund_share" else 60):
            raw = self.call(api, limit=size, offset=i * size, **kwargs)
            if raw.empty:
                break
            stamp = tuple(raw.iloc[0].astype(str))
            if stamp in seen or len(raw) > size:
                raise ValueError("pagination ignored")
            seen.add(stamp)
            parts.append(raw)
            if len(raw) < size:
                break
        else:
            raise ValueError("page budget")
        return concat(parts)

    def batches(self, api, field="trade_date", **kwargs):
        frames = []
        for day in self.days:
            part = self.call(api, **{field: day}, **kwargs)
            if part.empty:
                continue
            if field in part and not part[field].astype(str).str.replace("-", "").eq(day).all():
                raise ValueError("ignored date")
            # Some intermediaries truncate at 1,000. Request the complete
            # day from offset zero before assigning any seat ranks.
            if (
                (api == "fund_share" and len(part) >= SHARE_PAGE_LIMIT)
                or (api == "top_inst" and len(part) >= 1000)
                or (len(part) >= 5000 and len(part) % 1000 == 0)
            ):
                head = part
                part = self.pages(api, **{field: day}, **kwargs)
                if api == "fund_share" and (
                    "ts_code" not in part or part.ts_code.isna().any() or part.ts_code.duplicated().any()
                    or not set(head.ts_code).issubset(part.ts_code)
                ):
                    raise ValueError("inconsistent fund_share pages")
                if api == "top_inst":
                    fields = ["trade_date", "ts_code", "exalter", "side", "reason", "buy", "sell", "net_buy"]
                    if (
                        not set(fields) <= set(part).intersection(head)
                        or part.duplicated(fields).any()
                        or head.duplicated(fields).any()
                        or not pd.MultiIndex.from_frame(head[fields]).isin(
                            pd.MultiIndex.from_frame(part[fields])
                        ).all()
                    ):
                        raise ValueError("inconsistent top_inst pages")
                if field not in part or not part[field].astype(str).str.replace("-", "").eq(day).all():
                    raise ValueError("ignored date")
            frames.append(part)
        return concat(frames)

    def inputs(self, name):
        if name in NEWS:
            from scripts.fulla_news import fetch_news, news_lookback
            from scripts.fulla_news_resolution import reconcile_news

            if self.news is None and not self.news_failed:
                try:
                    self.news_days = news_lookback(self.source, self.observed)
                    batch = fetch_news(self.observed, days=self.news_days)
                except Exception:
                    self.news_failed = True
                else:
                    self.news = reconcile_news(self.source, batch)
            if self.news_failed:
                if name in ("news_raw", "news_sources"):
                    self.fallbacks[name] = "sina_unavailable"
                    return optional(self, name)
                raise RuntimeError("news unavailable")
            return self.news[name], "sina.7x24"
        if name in NEWS_VIEWS:
            from scripts.fulla_news_views import news_view

            return news_view(self.source, name, self.observed, days=self.news_days), "fulla.sina.rules.v1"
        if name == "institution_holdings":
            return institutional_funds(self.source, self.end), "fulla.fund_portfolio"
        if name in ("crude_oil", "foreign_trade"):
            span = 500 if name == "foreign_trade" else 31
            return fetch_macro(name, self.end - timedelta(days=span), self.end)
        if name in ("insider_trade", "major_contract", "analyst_forecast", "stock_announcement"):
            from scripts.fulla_events import fetch_event

            if name != "stock_announcement":
                return fetch_event(name, self.start, self.end, self.observed)
            try:
                frame, origin = fetch_event(name, self.start, self.end, self.observed)
                if not frame.empty:
                    return frame, origin
                self.fallbacks[name] = "empty"
            except Exception as exc:
                self.fallbacks[name] = error_kind(exc)
            return self.cross_section(name)
        if name in ("index_minute", "stock_minute", "call_auction"):
            # These feeds are the supported universe for this deployment.
            # Keep the paid alternative for outages, with scope and source
            # recorded even when it succeeds.
            try:
                frame, origin = fallback(self, name)
                if not frame.empty and (
                    name != "call_auction" or parse_date_series(frame.date).max().date() == self.end
                ):
                    return frame, origin
                self.fallbacks[name] = "empty" if frame.empty else "stale"
            except Exception as exc:
                self.fallbacks[name] = error_kind(exc)
            frame, origin = self.cross_section(name) if name == "call_auction" else optional(self, name)
            if (
                name == "call_auction"
                and not frame.empty
                and parse_date_series(frame.date).max().date() != self.end
            ):
                raise ValueError("stale opening match")
            return frame, origin

        if name == "currency_exchange_rate":
            return euro_cross_rates(self.start, self.end), "ecb.reference"
        if name in STATEMENTS or name in OTHER:
            return derive_more(self.source, name, self.start, self.end), "fulla.view"
        if name in ("top_shareholders", "top10_float_shareholders"):
            from scripts.fulla_filing_resolution import verify_holder_dates

            data, api = optional(self, name)
            return verify_holder_dates(self.source, name, api, data, self.pages, self.start, self.end), api
        if name in OPTIONAL:
            return optional(self, name)
        if name in VIEWS:
            span = 100 if name.endswith(("monthly", "weekly")) else self.period
            return derive(
                self.source, name, self.end - timedelta(days=span), self.end, self.open
            ), "fulla.view"
        if name == "trading_calendar":
            last = max_day(self.source, name, "date")
            if last is None:
                raise ValueError("missing calendar")
            if (last - self.observed).days > 100:
                return pd.DataFrame(), "calendar_not_due"
            raw = self.call(
                "trade_cal",
                exchange="SSE",
                start_date=(last + timedelta(days=1)).strftime("%Y%m%d"),
                end_date=f"{self.observed.year + 1}1231",
            )
            if raw.empty:
                raise ValueError("calendar extension unavailable")
            f = normalized(raw, {"cal_date": "date", "is_open": "is_trading_day"})
            if not set(f.is_trading_day.astype(str)) <= {"0", "1"}:
                raise ValueError("invalid session")
            f["is_trading_day"] = f.is_trading_day.astype(int).astype(bool)
            if not set(pd.to_datetime(f.date)) == set(
                pd.date_range(last + timedelta(days=1), pd.to_datetime(f.date).max())
            ):
                raise ValueError("incomplete calendar")
            return f.assign(fetch_date=self.observed), "tushare.trade_cal"
        if name == "index_weight":
            start = self.end - timedelta(days=max(62, self.period))
            return index_observations(self, start, routine=True), "tushare.index_weight"
        if name in PERIODS:
            api, mapping = PERIODS[name]
            raw = self.call(api)
            if raw.empty:
                return raw, api
            d = normalized(raw, mapping)
            if "quarter" in d:
                d["date"] = pd.PeriodIndex(d.quarter, freq="Q").end_time.normalize()
            else:
                d["date"] = pd.to_datetime(d.month.astype(str), format="%Y%m") + pd.offsets.MonthEnd(0)
            return d[d.date.dt.date.between(self.end - timedelta(days=500), self.end)], api
        return self.other(name)

    def other(self, name):
        if name == "shibor_rate":
            raw = self.call(
                "shibor",
                start_date=(self.end - timedelta(days=90)).strftime("%Y%m%d"),
                end_date=self.window["end_date"],
            )
            return raw.rename(
                columns={
                    x: "shibor_" + ("overnight" if x == "on" else x)
                    for x in ["on", "1w", "2w", "1m", "3m", "6m", "9m", "1y"]
                }
            ), "shibor"
        if name == "industry":
            data = self.pages("index_member_all", is_new="Y")
            return normalize_current_industry(data, self.observed), "index_member_all"
        if name == "stock_info":
            # The default projection also has an unqualified symbol and may
            # omit delist_date. The security directory needs both exchanges
            # and explicit listing status for disclosure pagination.
            listings = []
            outside = []
            for status in ("L", "D", "P"):
                part = self.pages(
                    "stock_basic",
                    list_status=status,
                    fields="ts_code,symbol,name,industry,list_date,delist_date,list_status",
                )
                if status == "L" and len(part) < 4000:
                    raise ValueError("partial listing")
                if not part.empty:
                    codes = part.ts_code.astype("string").str.strip()
                    invalid = ~codes.str.fullmatch(r"[0-9]{6}\.(?:SH|SZ|BJ)", na=False)
                    if invalid.any():
                        # Retired listings can include legacy identifiers outside
                        # the mainland equity contract. Never coerce them to six digits.
                        print(
                            f"Directory exception status={status} outside={int(invalid.sum())} "
                            f"missing={int(codes.fillna('').eq('').sum())} total={len(part)}",
                            flush=True,
                        )
                        if (
                            status != "D" or invalid.all()
                            or "list_status" not in part
                            or not part.list_status.eq(status).fillna(False).all()
                            or codes.fillna("").eq("").any()
                            or codes.duplicated().any()
                        ):
                            raise ValueError("invalid stock code")
                        outside.append(part.loc[invalid].copy())
                        part = part.loc[~invalid].copy()
                        codes = codes.loc[~invalid]
                    part = part.assign(ts_code=codes)
                    if (
                        "symbol" in part
                        and not part.symbol.astype("string").eq(codes.str[:6]).fillna(False).all()
                    ):
                        raise ValueError("inconsistent stock code")
                    if "list_status" in part and not part.list_status.eq(status).fillna(False).all():
                        raise ValueError("ignored listing status")
                listings.append(part)
            data = concat(listings)
            if data.ts_code.duplicated().any():
                raise ValueError("duplicate stock listing")
            self.active_listings = listings[0][["ts_code"]].rename(columns={"ts_code": "symbol"})
            data = data.drop(columns="symbol", errors="ignore").rename(columns={"ts_code": "symbol"})
            data = data.assign(fetch_date=self.observed)
            if outside:
                from scripts.fulla_coverage import _quarantine
                from scripts.fulla_event_resolution import confirm_retired_exclusions

                held = concat(outside)
                data.attrs["directory_exceptions"] = {
                    "delisted_outside_contract": len(held),
                    "confirmed_retired": confirm_retired_exclusions(self.pages, held, self.observed),
                    "evidence": _quarantine(self.source, name, "listing_codes", held),
                }
            return data, "stock_basic"
        if name in ("fund_list", "etf_list", "lof_list"):
            market = ["O"] if name == "fund_list" else ["E"]
            funds = concat([self.pages("fund_basic", market=m) for m in market])
            if name == "lof_list":
                kind = name.split("_")[0].upper()
                funds = funds[funds.name.str.contains(kind, case=False, na=False)]
            code = name.split("_")[0] + "_code"
            return normalized(funds, {"ts_code": code, "list_date": "listing_date"}).assign(
                fetch_date=self.observed
            ), "fund_basic"
        if name == "convert_bond_list":
            data = self.pages("cb_basic")
            return normalized(
                data,
                {
                    "ts_code": "bond_code",
                    "bond_short_name": "bond_name",
                    "stk_code": "stock_code",
                    "stk_short_name": "stock_name",
                    "list_date": "listing_date",
                },
            ).assign(fetch_date=self.observed), "cb_basic"
        if name == "concept_list":
            data = self.pages("ths_index")
            return normalized(
                data, {"ts_code": "concept_code", "name": "concept_name", "count": "stock_count"}
            ).assign(fetch_date=self.observed, source="ths_index"), "ths_index"
        if name in ("dividend", "dividend_detail"):
            data = self.batches("dividend", "ex_date")
            return normalized(
                data,
                {"cash_div_tax": "cash_dividend", "stk_div": "stock_dividend"}
                if name == "dividend"
                else {
                    "stk_div": "stock_div",
                    "stk_bo_rate": "bonus_distribution",
                    "stk_co_rate": "transfer_div",
                },
            ), "dividend"
        if name == "shareholder":
            from scripts.fulla_filing_resolution import verify_holder_dates
            from scripts.fulla_holder_resolution import verify_holder_counts

            api = "stk_holdernumber"
            data = normalized(
                self.pages(api, **self.window),
                {"end_date": "report_date", "ann_date": "pub_date", "holder_num": "num_shareholders"},
            )
            data = verify_holder_dates(self.source, name, api, data, self.pages, self.start, self.end)
            return verify_holder_counts(self, data), api
        if name == "restricted_release":
            data = normalized(self.pages("share_float", **self.window), {"float_date": "release_date"})
            if data.empty:
                return data, "share_float"
            # share_float reports individual shares and percentage points (Tushare
            # doc 160). The similarly named daily_basic.float_share uses 万股.
            keys = ["symbol", "release_date"]
            if data[keys].isna().any().any():
                raise ValueError("missing release key")
            from scripts.fulla_release_units import share_count

            shares = pd.to_numeric(data.float_share, errors="coerce").map(share_count)
            ratio = pd.to_numeric(data.float_ratio, errors="coerce")
            invalid = {
                "missing_shares": shares.isna(),
                "nonpositive_shares": shares.le(0),
                "unsafe_integer": shares.ge(2**53),
                "fractional_shares": shares.gt(0) & shares.mod(1).ne(0),
                "invalid_ratio": data.float_ratio.notna() & ~ratio.between(0, 100),
                "duplicate_holders": data.duplicated(keep=False),
            }
            rejected = pd.DataFrame(invalid).fillna(False)
            bad = rejected.any(axis=1).groupby([data[c] for c in keys]).transform("any")
            checks = {}
            if bad.any():
                from scripts.fulla_coverage import _quarantine

                checks = {
                    "rejected_components": rejected.sum().astype(int).to_dict(),
                    "held_groups": len(data.loc[bad, keys].drop_duplicates()),
                    "held_rows": int(bad.sum()),
                    "file": _quarantine(self.source, name, "invalid_release", data.loc[bad]),
                }
            grouped = data.assign(release_shares=shares, release_ratio=ratio).loc[~bad].groupby(keys)
            totals = grouped[["release_shares", "release_ratio"]].sum(min_count=1)
            # A partial sum of known percentages is not a company-wide percentage.
            totals.loc[grouped.release_ratio.count().ne(grouped.size()), "release_ratio"] = None
            data = totals.reset_index()
            if checks:
                data.attrs["release_checks"] = checks
            return data, "share_float"
        if name in ("performance_forecast", "performance_express"):
            api = "forecast_vip" if name == "performance_forecast" else "express_vip"
            raw = self.pages(api, **self.window)
            anchor = None
            if api == "express_vip" and raw.empty:
                # A sparse event feed can legitimately have a quiet fortnight.
                # Re-query the full interval including a known earlier filing.
                latest = max_day(self.source, name, "announce_date", through=self.end)
                if latest and self.end - timedelta(days=120) <= latest < self.start:
                    anchor = latest
                    raw = self.pages(
                        api, start_date=anchor.strftime("%Y%m%d"), end_date=self.window["end_date"]
                    )
            f = normalized(
                raw,
                {
                    "ann_date": "announce_date",
                    "end_date": "period",
                    "type": "forecast_type",
                    "revenue": "operating_revenue",
                    "n_income": "net_profit",
                    "diluted_eps": "eps",
                    "diluted_roe": "roe",
                    "p_change_min": "change_ratio_lower",
                    "p_change_max": "change_ratio_upper",
                },
            )
            if not f.empty and api == "forecast_vip":
                f["net_profit_lower"] = f.net_profit_min * 10000
                f["net_profit_upper"] = f.net_profit_max * 10000
            if "period" in f:
                f["period"] = parse_date_series(f.period, errors="raise").dt.strftime("%Y-%m-%d")
            if anchor and not f.empty:
                dates = parse_date_series(f.announce_date, errors="raise").dt.date
                if not dates.between(anchor, self.end).all():
                    raise ValueError("out-of-window performance disclosure")
                current = f.loc[dates >= self.start].copy()
                if current.empty and dates.eq(anchor).all() and self._matches_express(f, anchor):
                    current.attrs["verified_prior"] = str(anchor)
                return current, api
            return f, api
        if name == "disclosure_date":
            period = (pd.Timestamp(self.end).to_period("Q") - 1).end_time
            raw = self.pages("disclosure_date", end_date=period.strftime("%Y%m%d"))
            return normalized(
                raw, {"end_date": "report_date", "pre_date": "disclosure_date"}
            ), "disclosure_date"
        if name == "repurchase":
            return normalized(
                self.pages("repurchase", **self.window),
                {
                    "ann_date": "announce_date",
                    "vol": "repurchase_shares",
                    "amount": "repurchase_amount",
                    "low_limit": "price_low",
                    "high_limit": "price_high",
                    "proc": "status",
                },
            ), "repurchase"
        if name == "name_history":
            frame = normalized(
                self.pages("namechange", **self.window), {"start_date": "effective_date", "name": "new_name"}
            )
            return through_session(name, frame, self.end), "namechange"
        if name in ("etf_nav_premium", "etf_share_flow", "fund_nav"):
            return self.etf(name)
        if name == "option_list":
            parts = []
            for exchange in ("SSE", "SZSE"):
                contracts = self.pages("opt_basic", exchange=exchange)
                if contracts.empty or not contracts.exchange.eq(exchange).all():
                    raise ValueError("missing option exchange")
                parts.append(contracts)
            data = concat(parts)
            return data.rename(columns={"opt_code": "underlying"}).assign(
                fetch_date=self.observed
            ), "opt_basic"
        if name == "broker_recommend":
            raw = self.call("broker_recommend", month=self.end.strftime("%Y%m"))
            return normalized(raw, {}).assign(date=self.observed), "broker_recommend"
        return self.cross_section(name)

    def etf(self, name):
        from scripts.fulla_cross_market import etf_publication

        if name == "etf_share_flow":
            frame = normalized(self.batches("fund_share"), {"ts_code": "etf_code"})
            frame, self.excluded_off_exchange = exchange_shares(frame)
            if frame.empty:
                return frame, "fund_share"
            # Real acquisitions can cross midnight. Use the completion of the
            # last page as a conservative receipt for all rows in this group.
            stamp = self.share_clock() if self.share_clock is not None else None
            return etf_publication(frame, self.observed, shares=True, receipt=stamp), "fund_share"
        else:
            markets = ("E", "O") if name == "fund_nav" else ("E",)
            frame = normalized(
                concat([self.batches("fund_nav", "nav_date", market=market) for market in markets]),
                {"nav_date": "date", "ts_code": "etf_code"},
            )
            if frame.empty:
                return frame, "fund_nav"
            frame = etf_publication(frame, self.observed)
            if name == "fund_nav":
                return frame.rename(
                    columns={"etf_code": "fund_code", "unit_nav": "nav", "accum_nav": "acc_nav"}
                ), "fund_nav"
        close = recent(self.source, "etf_hist", self.start, self.end)[["etf_code", "date", "close"]]
        close["date"] = pd.to_datetime(close.date)
        frame["date"] = pd.to_datetime(frame.date)
        data = frame.merge(close, on=["etf_code", "date"], validate="m:1")
        data = data[data.unit_nav > 0].copy()
        data["premium_rate"] = data.close / data.unit_nav - 1
        return data, "fund_nav"

    def daily_basic(self):
        """Validate the published stock denominator before fetching only uncovered sessions."""
        from scripts.fulla_daily_basic import _METRICS, _covered

        last = max_day(self.source, "daily_basic", "date")
        start = min(self.start, last) if last else self.start
        prices = recent(self.source, "stock_daily", start, self.end)
        if prices.empty or prices.duplicated(["date", "symbol"]).any():
            raise ValueError("invalid stock reference")
        previous = {}
        if last:
            history = recent(self.source, "daily_basic", start, self.end)
            previous = {
                d: f.set_index("symbol").reindex(columns=_METRICS)
                for d, f in history.groupby(pd.to_datetime(history.date).dt.date)
            }
        missing = {}
        covered = []
        parts = []
        for day, bars in prices.groupby(pd.to_datetime(prices.date).dt.date):
            expected = set(bars.symbol)
            old = previous.get(day)
            if _covered(old, expected):
                covered.append(str(day))
                continue
            stamp = day.strftime("%Y%m%d")
            raw = self.pages("daily_basic", trade_date=stamp)
            if raw.empty or not raw.trade_date.astype(str).eq(stamp).all() or raw.ts_code.duplicated().any():
                missing[str(day)] = len(expected)
                continue
            frame = normalize_daily_basic(raw)
            current = frame.set_index("symbol").reindex(columns=_METRICS)
            if old is not None:
                current = pd.concat([old, current.loc[~current.index.isin(old.index)]])
            if not _covered(current, expected):
                missing[str(day)] = len(expected - set(current.index))
                continue
            parts.append(frame)
        data = concat(parts)
        data.attrs["covered"] = covered
        data.attrs["coverage"] = {"missing_codes": [], "missing_by_day": missing}
        return data

    def cross_section(self, name):
        if name == "north_holdings":
            from scripts.fulla_connect_direction import north_holdings

            return north_holdings(self)
        endpoints = {
            "daily_basic": ("daily_basic", {}),
            "call_auction": ("stk_auction_o", {"vol": "volume", "close": "price"}),
            "st_history": ("stock_st", {"type": "st_type"}),
            "stock_suspend": ("suspend_d", {}),
            "chip_distribution": ("cyq_perf", {}),
            "option_daily": ("opt_daily", {"vol": "volume", "oi": "open_interest"}),
            "commodity_futures_daily": ("fut_daily", {"vol": "volume", "oi": "open_interest"}),
            "dragon_tiger_detail": (
                "top_inst",
                {
                    "exalter": "broker",
                    "side": "type",
                    "buy": "buy_amount",
                    "sell": "sell_amount",
                    "net_buy": "net_amount",
                },
            ),
        }
        if name == "institutional_research":
            # Survey dates include non-trading days. A single range page can
            # contain records only for the last day of a month.
            visits = []
            for day in pd.date_range(self.start, self.end):
                raw = self.pages("stk_surv", trade_date=day.strftime("%Y%m%d"))
                if raw.empty:
                    continue
                if not parse_date_series(raw.surv_date, errors="raise").eq(day).all():
                    raise ValueError("Unexpected institutional survey date")
                visits.append(raw)
            data = concat(visits)
            if data.empty:
                return data, "stk_surv"
            # Visitors can be personal names. Use only reported organizations.
            frame = normalized(data, {"surv_date": "survey_date", "rece_org": "institution"})
            valid = frame.institution.astype("string").str.strip().fillna("").ne("")
            result = frame.loc[valid].copy()
            if (~valid).any():
                from scripts.fulla_coverage import _quarantine

                held = frame.loc[~valid, ["symbol", "survey_date"]].assign(reason="missing_rece_org")
                result.attrs["missing_org_file"] = _quarantine(
                    self.source, name, "missing_organization", held
                )
                result.attrs["missing_org_rows"] = len(held)
            return result, "stk_surv.rece_org"
        ranges = {
            "shareholder_changes": (
                "stk_holdertrade",
                {
                    "ann_date": "announce_date",
                    "holder_name": "shareholder",
                    "change_vol": "change_shares",
                    "after_share": "after_shares",
                },
            ),
            "analyst_report": (
                "report_rc",
                {"report_date": "pub_date", "org_name": "broker", "report_title": "title"},
            ),
            "stock_announcement": ("anns_d", {"ann_date": "announce_date"}),
            "bond_yield": (
                "us_tycr",
                {"y2": "yield_us_2y", "y5": "yield_us_5y", "y10": "yield_us_10y", "y30": "yield_us_30y"},
            ),
        }
        if name in ranges:
            api, mapping = ranges[name]
            raw = self.pages(api, **self.window)
            frame = normalized(raw, mapping)
            if name == "bond_yield":
                try:
                    from scripts.fulla_cross_market import domestic_yields

                    cn = domestic_yields(self.start, self.end)
                    if frame.empty:
                        return cn, "eastmoney.cn"
                    frame["date"] = pd.to_datetime(frame.date)
                    frame = frame.merge(cn, on="date", how="outer", validate="1:1")
                    return frame, "us_tycr+eastmoney.cn"
                except Exception as exc:
                    self.fallbacks[name] = "cn_" + error_kind(exc)
            if name == "shareholder_changes" and not frame.empty and "in_de" in frame.columns:
                direction = frame["in_de"].astype("string").str.strip().str.upper()
                frame["direction"] = direction
                if "change_shares" in frame.columns:
                    raw_shares = pd.to_numeric(frame["change_shares"], errors="coerce")
                    is_de = direction.eq("DE").fillna(False)
                    is_in = direction.eq("IN").fillna(False)
                    signed = raw_shares.where(~is_de, -raw_shares.abs())
                    signed = signed.where(~is_in, raw_shares.abs())
                    frame["change_shares"] = signed
            return frame, api
        api, mapping = endpoints[name]
        if name == "option_daily":
            parts = []
            for ex in ("SSE", "SZSE"):
                part = self.batches(api, exchange=ex)
                if "exchange" in part and not part.exchange.dropna().eq(ex).all():
                    raise ValueError("mismatched option exchange")
                parts.append(part.assign(exchange=ex))
            if any(p.empty or set(p.trade_date.astype(str)) != set(self.days) for p in parts):
                raise ValueError("missing option exchange session")
            raw = concat(parts)
        else:
            raw = self.batches(api)
        if raw.empty:
            return raw, api
        if name == "daily_basic":
            return normalize_daily_basic(raw), api
        f = normalized(raw, mapping)
        if name == "option_daily":
            f = f.rename(columns={"symbol": "ts_code"})
        if name == "call_auction":
            # stk_auction_o reports the completed opening auction, not intraday trades.
            f["time"] = "09:25:00"
            if f.duplicated(["symbol", "date"]).any() or not f.price.gt(0).all():
                raise ValueError("invalid opening match")
        if name == "st_history":
            f["is_st"] = True
        if name == "commodity_futures_daily" and "close" in f.columns:
            quotes = [c for c in ("open", "high", "low") if c in f.columns]
            close_pos = pd.to_numeric(f["close"], errors="coerce").gt(0)
            for col in quotes:
                bad_col = close_pos & pd.to_numeric(f[col], errors="coerce").le(0)
                if bad_col.any():
                    f.loc[bad_col, col] = float("nan")
        return f, api


def error_kind(exc):
    kind = type(exc).__name__
    if any(term in str(exc) for term in ("没有访问", "权限", "无权")):
        kind = "permission"
    elif "频率" in str(exc) or "每分钟" in str(exc):
        kind = "rate_limit"
    elif type(exc) is ValueError and str(exc) in (
        "missing key columns",
        "missing observation",
        "null key",
        "shareholder disclosure predates report",
        "ambiguous shareholder ranks",
        "pagination ignored",
        "page budget",
        "ignored date",
        "partial weights",
        "missing index",
        "partial listing",
    ):
        kind = str(exc)
    return kind


def planned(mode):
    requested = list(DAILY)
    if mode != "daily":
        requested.extend(
            [*sorted(LEGACY), *VIEWS, *STATEMENTS, *EXTRA, *OTHER, *OPTIONAL, "institution_holdings"]
        )
    return [n for n in _ordered(requested) if n not in APIS and n not in STATEMENTS.values()]


# Trials, regular runs and retries all use this dependency graph.
# Primary feeds and statement parents are archived inputs in this pass.
TRIAL_PARENTS = {
    **{view: (source,) for view, source in STATEMENTS.items()},
    "index_components": ("index_weight",),
    "index_valuation": ("index_daily_basic",),
    **{f"index_{freq}": ("index_daily",) for freq in ("spot", "weekly", "monthly")},
    **{f"stock_{freq}": ("stock_daily",) for freq in ("weekly", "monthly")},
    "market_spot": ("stock_daily", "stock_valuation"),
    **dict.fromkeys(("limit_stats", "limit_down_pool", "limit_up_pool"), ("limit_data",)),
    **dict.fromkeys(("macro_series", "macro_indicator"), (*PERIODS, "shibor_rate")),
    "etf_nav_premium": ("etf_hist",),
    "etf_option_iv_surface": ("option_list", "option_daily"),
    "share_structure": ("stock_valuation",),
    "block_deal_summary": ("block_trade", "stock_daily"),
    "option_stats": ("option_list", "option_daily"),
    "institution_holdings": ("fund_portfolio",),
    "fund_portfolio": ("fund_list",),
    "audit_opinion": ("stock_info",),
    "theme_meta": ("concept_list",),
    "theme_stock": ("concept_member",),
    "concept_member": ("concept_list",),
    "news_sentiment_daily": ("stock_news",),
    "industry_news_sentiment": ("stock_news", "industry"),
    "concept_sentiment": ("stock_news", "news_flash", "news_raw", "concept_member"),
    "stock_minute": ("index_weight", "stock_suspend"),
    "index_minute": ("index_weight",),
    "call_auction": ("index_weight", "stock_suspend", "stock_daily"),
}


def trial_plan(datasets):
    """Resolve a nonempty list of supplements, including archived inputs, parents first."""
    if not isinstance(datasets, (tuple, list)) or not datasets or not all(datasets):
        raise ValueError("Expected nonempty FullA supplement names")
    unsupported = set(datasets) - set(planned("weekly"))
    if unsupported:
        raise ValueError(f"Unknown or unsupported FullA supplements: {sorted(unsupported)}")
    return _ordered(datasets)


def _ordered(datasets):
    from graphlib import TopologicalSorter

    graph = {}
    queue = list(reversed(datasets))
    while queue:
        name = queue.pop()
        if name not in graph:
            graph[name] = TRIAL_PARENTS.get(name, ())
            queue.extend(reversed(graph[name]))
    return list(TopologicalSorter(graph).static_order())


def affected_views(names):
    """Transitive dependents in refresh order, without opening a provider."""
    selected = set(names)
    affected = []
    for name in _ordered(list(TRIAL_PARENTS)):
        if selected.intersection(TRIAL_PARENTS.get(name, ())):
            affected.append(name)
            selected.add(name)
    return affected


LOOKBACK = {"weekly": 10, "monthly": 31, "daily": 3}


def refresh_plan(
    mode, end, *, priority=(), datasets=None, retry_windows=None, retry_only=False, disclosures=None
):
    """Only failed branches inherit the original lookback, including their dependencies."""
    if datasets is not None and (mode not in {"weekly", "monthly"} or priority or retry_windows):
        raise ValueError("Scoped trials require weekly or monthly mode without retry priority")
    scope = planned("weekly")
    names = planned(mode) if datasets is None else trial_plan(datasets)
    if retry_only:
        names = []
    if datasets is None:
        names.extend(n for n, src in STATEMENTS.items() if (disclosures or {}).get(src, {}).get("appended"))
    windows = {n: LOOKBACK[mode] for n in names if n in scope}
    first = []
    for name, start in (retry_windows or {}).items():
        for parent in trial_plan([name]):
            if parent in scope:
                days = (end - date.fromisoformat(start)).days
                windows[parent] = max(windows.get(parent, LOOKBACK["daily"]), days)
                first.append(parent)
    first.extend(n for n in priority if n in windows)
    order = dict.fromkeys([*(_ordered(first) if first else []), *names])
    return {n: windows[n] for n in order if n in windows}


def through_session(name, frame, end, *, observed=None):
    """Cap the business observation, without rewriting disclosure/fetch
    dates or treating future maturity dates and schedules as observations.
    """
    if name == "trading_calendar" or frame.empty:
        return frame
    fields = (
        "date",
        "trade_date",
        "effective_date",
        "survey_date",
        "ex_date",
        "pub_date",
        "announce_date",
        "report_date",
        "release_date",
    )
    field = next((c for c in fields if c in frame), None)
    if field is None or name in META:
        return frame
    # A pledged asset may have a scheduled release after announcement.
    days = parse_date_series(frame[field], errors="raise")
    # These feeds record when the snapshot was fetched, not the last market session.
    cutoff = observed if observed and name in {"analyst_forecast", "broker_recommend"} else end
    future = days.gt(pd.Timestamp(cutoff))
    if not future.any():
        return frame
    retained = frame.loc[~future].copy()
    retained.attrs["future_excluded"] = int(future.sum())
    return retained


def update(
    source,
    end,
    mode,
    observed,
    call=None,
    budget=None,
    priority=(),
    *,
    datasets=None,
    retry_windows=None,
    retry_only=False,
    disclosures=None,
    cached_coverage=None,
    trial_seat_witness=False,
):
    from scripts.fulla_market_revisions import MARKET_WITNESSES, verify_market_changes
    from scripts.fulla_requirements import projections

    windows = refresh_plan(
        mode,
        end,
        priority=priority,
        datasets=datasets,
        retry_windows=retry_windows,
        retry_only=retry_only,
        disclosures=disclosures,
    )
    if not windows:
        return {}
    _, demand = projections()
    if budget is None:
        # The weekly and monthly plans cover all tables, including rotating
        # boards and minute bars. Keep the separate daily retry bound and
        # reserve 55 of the 145 build minutes for non-supplement work in all mode.
        budget = {"daily": 1200, "weekly": 1800, "monthly": 2400}[mode]
    live = call is None
    if call is None:
        call = TushareProvider(timeout=12, min_interval_sec=0.34, max_retries=2)._call
    start = time.monotonic()

    def bounded(*args, **kwargs):
        if time.monotonic() - start > budget:
            raise TimeoutError("supplement budget")
        return call(*args, **kwargs)

    result: dict[str, dict[str, Any]] = {}
    shared = lru_cache(maxsize=96)(bounded)

    @cache
    def window(days):
        refresh = Refresh(source, end, observed, days, shared)
        if live:
            refresh.share_clock = shanghai_now
            refresh.trial_seat_witness = trial_seat_witness
        return refresh

    @cache
    def available(parent):
        if parent in windows:
            state = result[parent]["state"]
            return state in {"ok", "not_due", "cached"} or (state == "empty" and parent == "stock_suspend")
        if parent in APIS:
            return max_day(source, parent, "date") == end
        if (disclosures or {}).get(parent, {}).get("warning"):
            return False
        latest = max_day(source, parent, "pub_date", through=end)
        return latest is not None and end - timedelta(days=120) <= latest <= end

    for name, days in windows.items():
        if time.monotonic() - start > budget:
            result[name] = {"state": "deferred"}
            print(f"::warning::{name} outside time budget")
            continue
        fetch = window(days)
        try:
            missing = [parent for parent in TRIAL_PARENTS.get(name, ()) if not available(parent)]
            if name == "audit_opinion" and "stock_info" in windows:
                # Retry windows can differ. Always use the validated listing
                # page from this run, never an old union of L/D/P snapshots.
                fetch.active_listings = window(windows["stock_info"]).active_listings
            if name == "audit_opinion" and missing == ["stock_info"]:
                # Sampling uses the independently checked active-code list only.
                # Keep name/industry revisions in review; never use disputed listing identities.
                info = result["stock_info"]
                if (
                    (
                        (info["state"] == "conflict" and info.get("changed_fields"))
                        or (info["state"] == "unverified" and info.get("directory_exceptions"))
                    )
                    and not info.get("held")
                    and set(info.get("changed_fields", {})) <= {"name", "industry"}
                    and fetch.active_listings is not None
                ):
                    missing = []
            if missing:
                result[name] = {"state": "blocked", "blocked_by": missing}
                print(f"::warning::{name} blocked by {missing}")
                continue
            # Skip same-day metadata already written by the primary run. The concept
            # feed rotates weekly, so daily sentiment can reuse a recent observation.
            needs_active = name == "stock_info" and "audit_opinion" in windows
            if mode == "daily" and name in META and name not in (retry_windows or {}) and not needs_active:
                latest = max_day(source, name, "fetch_date")
                reusable = (
                    name in {"concept_list", "concept_member"}
                    and not {"theme_stock", "theme_meta", "concept_member"}.intersection(retry_windows or {})
                    and max_day(source, "concept_member", "fetch_date") is not None
                    and max_day(source, "concept_member", "fetch_date") >= observed - timedelta(days=6)
                )
                cached = (cached_coverage or {}).get(name, {})
                same_session = cached.get("state") in {"ok", "cached"} and cached.get("latest") == str(latest)
                if latest and (
                    same_session or (reusable and observed - timedelta(days=6) <= latest <= observed)
                ):
                    result[name] = {"state": "cached", "source": "archive", "added": 0}
                    continue
            if name == "daily_basic" and datasets is None and files_for(source, "stock_daily"):
                frame, origin = fetch.daily_basic(), "daily_basic"
            else:
                frame, origin = fetch.inputs(name)
            frame = through_session(name, frame, end, observed=observed)
            holder_checks = {}
            if name in ("shareholder", "top_shareholders", "top10_float_shareholders"):
                from scripts.fulla_holder_resolution import prepare_holder_batch

                frame, holder_checks = prepare_holder_batch(
                    source, name, frame, fetch=fetch if live else None
                )
                witness = holder_checks.get("public_holder_checks", {}).get("witness")
                if witness:
                    origin = f"{origin}+eastmoney.{witness}"
            report = append(source, name, frame, origin)
            if name == "north_holdings":
                from scripts.fulla_connect_direction import report_connect

                report_connect(frame, report)
            if name in ("dragon_tiger_detail", "repurchase") and report.get("existing_key_changes"):
                from scripts.fulla_event_disclosures import verify_event_disclosures

                report = verify_event_disclosures(fetch, name, frame, report)
            if name == "restricted_release" and "release_checks" in frame.attrs:
                checks = frame.attrs["release_checks"]
                report.update(
                    state="conflict", release_checks=checks, held=report.get("held", 0) + checks["held_rows"]
                )
            if name == "shareholder" and "holder_count_checks" in frame.attrs:
                report["holder_count_checks"] = frame.attrs["holder_count_checks"]
            if holder_checks:
                report.update(holder_checks)
                if holder_checks.get("holder_held_rows"):
                    held = report.get("held", 0) + holder_checks["holder_held_rows"]
                    report.update(state="conflict", held=held)
            if (
                name in MARKET_WITNESSES
                and origin == MARKET_WITNESSES[name]
                and report.get("existing_key_changes")
            ):
                from scripts.fulla_confirmed_observations import accept_observation_version

                report = verify_market_changes(fetch, source, name, frame, report)
                accept_observation_version(source, name, report)
            if name in ("fund_nav", "etf_nav_premium") and report.get("existing_key_changes"):
                from scripts.fulla_confirmed_observations import accept_observation_version
                from scripts.fulla_nav_resolution import verify_nav_changes

                report = verify_nav_changes(fetch, source, name, frame, report)
                accept_observation_version(source, name, report)
            if (
                name == "stock_announcement"
                and origin == "eastmoney.ann"
                and report.get("existing_key_changes")
            ):
                from scripts.fulla_notice_resolution import verify_notice_categories

                report = verify_notice_categories(source, frame, observed, report)
            if name in NEWS and frame.attrs.get("news_evidence"):
                report["news_evidence"] = frame.attrs["news_evidence"]
                if frame.empty and not frame.attrs.get("future_excluded") and files_for(source, name):
                    report.update(state="cached", scope="已核实原稿及独立留存的后续观测")
            if name == "performance_express" and frame.empty and frame.attrs.get("verified_prior"):
                report.update(state="checked", verified_prior=frame.attrs["verified_prior"], window_rows=0)
            if name == "etf_option_iv_surface" and frame.attrs.get("evidence_sha256"):
                report["evidence_sha256"] = frame.attrs["evidence_sha256"]
            if frame.attrs.get("sealed_rows"):
                report["sealed_rows"] = int(frame.attrs["sealed_rows"])
                if report["state"] == "empty":
                    report["state"] = "cached"
            if name == "etf_share_flow":
                report["excluded_off_exchange"] = fetch.excluded_off_exchange
            if name == "etf_share_flow" and not frame.empty and frame.ann_date.isna().any():
                report.update(
                    observation_only=int(frame.ann_date.isna().sum()),
                    observation_day=str(frame["_share_receipt_time"].iloc[0])[:10]
                    if "_share_receipt_time" in frame else str(observed),
                )
            if name == "stock_info" and frame.attrs.get("directory_exceptions"):
                exceptions = frame.attrs["directory_exceptions"]
                report["directory_exceptions"] = exceptions
                if report["state"] == "ok" and (
                    exceptions.get("confirmed_retired", 0) != exceptions["delisted_outside_contract"]
                ):
                    report["state"] = "unverified"
            if frame.attrs.get("missing_org_rows"):
                report["missing_org_rows"] = int(frame.attrs["missing_org_rows"])
                report["state"] = "unverified"
            if frame.attrs.get("future_excluded"):
                report["future_excluded"] = frame.attrs["future_excluded"]
            if name == "daily_basic" and frame.attrs.get("covered"):
                report.update(covered_sessions=frame.attrs["covered"])
                if report["state"] == "empty":
                    report["state"] = "ok"
            if "benchmarks" in frame.attrs:
                report["benchmarks"] = frame.attrs["benchmarks"]
                if frame.empty:
                    report["state"] = "cached"
                    origin = "archive"
            if name == "index_components" and "benchmarks" in result.get("index_weight", {}):
                report["benchmarks"] = result["index_weight"]["benchmarks"]
            if "benchmarks" in report:
                report["benchmark_lag"] = [
                    code for code, item in report["benchmarks"].items() if item["state"] == "lagging"
                ]
            if "sample" in frame.attrs:
                report["sample"] = frame.attrs["sample"]
            if name in demand and not frame.empty:
                # Count only the actual provider response, before historical rows can mask a regression.
                fields = demand[name]["fields"]
                report["sample_fields"] = {
                    "rows": len(frame),
                    "absent": sorted(set(fields) - set(frame)),
                    "non_null": {f: int(frame[f].count()) for f in fields if f in frame},
                }
            if "coverage" in frame.attrs:
                report.update(frame.attrs["coverage"])
                if report["missing_codes"] or report.get("missing_by_day"):
                    report["state"] = "partial"
            if name in SCOPE:
                report["scope"] = SCOPE[name]
            if name == "bond_yield" and origin != "us_tycr":
                report["scope"] = origin
            if name == "call_auction":
                report["scope"] = (
                    "上证50开盘撮合 逐笔09:25或分时09:30快照"
                    if origin == "tencent.opening_print"
                    else "Tushare opening"
                )
            if name == "stock_announcement" and origin == "anns_d":
                report["scope"] = "Tushare announcements"
            if origin == "calendar_not_due":
                report["state"] = "not_due"
            result[name] = {**report, "source": origin}
            print("Supplement", name, result[name], flush=True)
        except Exception as exc:
            # Never include SDK exception text: upstream error messages may contain credentials.
            kind = error_kind(exc)
            result[name] = {"state": "failed", "error": kind}
            if isinstance(exc, BenchmarkError):
                result[name]["benchmarks"] = exc.benchmarks
                result[name]["missing_codes"] = exc.missing
            import traceback

            trace = traceback.extract_tb(exc.__traceback__)
            line = next(
                (f"{x.name}@{x.lineno}" for x in reversed(trace) if "/fulla_" in x.filename), "adapter"
            )
            print(f"::warning::{name} refresh failed ({kind}, {line}), kept history", flush=True)
        if name in fetch.fallbacks:
            result[name]["primary_error"] = fetch.fallbacks[name]
    return result
