"""Pure-HTTP Tushare Pro provider for ETF orthogonal, macro, and daily datasets.

Zero ``tushare`` SDK dependency: talks directly to ``https://api.waditu.com/dataapi`` via
JSON POST so the read path and light environments remain SDK-free.

Serves:
- ``etf_share_flow`` (authoritative, priority=10): ``fund_share``
- ``etf_nav_premium`` (authoritative, priority=10): ``fund_nav`` (+ optional ``fund_daily`` close)
- ``etf_option_iv_surface`` (authoritative, priority=10): ``opt_basic`` + ``opt_daily`` + BS IV
- ``etf_hist`` (supplement, priority=20): ``fund_daily``
- ``bond_yield`` (supplement, priority=20): ``us_tycr`` + ``shibor``
- ``currency_exchange_rate`` (supplement, priority=20): ``fx_daily``
- ``index_valuation`` (supplement, priority=20): ``index_dailybasic``
"""

from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

import numpy as np
import pandas as pd
import requests  # type: ignore[import-untyped]

from qdata.time_utils import parse_date_series, shanghai_today

from ._free_utils import DEFAULT_USER_AGENT, normalize_cn_symbol, resolve_instruments
from ._paging import collect_pages
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse
from .tushare import DEFAULT_HTTP_URL, _resolve_token

TUSHARE_API_URL = DEFAULT_HTTP_URL

TUSHARE_ETF_SHARE_FLOW_BINDING = ProviderBinding(
    source_id="tushare.fund_share.etf_share_flow",
    provider_family="tushare",
    upstream="tushare",
    endpoint="fund_share",
    dataset="etf_share_flow",
    role="authoritative",
    priority=10,
    supported_markets=("CN",),
)

TUSHARE_ETF_NAV_PREMIUM_BINDING = ProviderBinding(
    source_id="tushare.fund_nav.etf_nav_premium",
    provider_family="tushare",
    upstream="tushare",
    endpoint="fund_nav",
    dataset="etf_nav_premium",
    role="authoritative",
    priority=10,
    supported_markets=("CN",),
)

TUSHARE_ETF_OPTION_IV_BINDING = ProviderBinding(
    source_id="tushare.opt_daily.etf_option_iv_surface",
    provider_family="tushare",
    upstream="tushare",
    endpoint="opt_daily",
    dataset="etf_option_iv_surface",
    role="authoritative",
    priority=10,
    supported_markets=("CN",),
)

TUSHARE_ETF_HIST_BINDING = ProviderBinding(
    source_id="tushare.fund_daily.etf_hist",
    provider_family="tushare",
    upstream="tushare",
    endpoint="fund_daily",
    dataset="etf_hist",
    role="supplement",
    priority=20,
    supported_markets=("CN",),
)

TUSHARE_BOND_YIELD_BINDING = ProviderBinding(
    source_id="tushare.us_tycr.bond_yield",
    provider_family="tushare",
    upstream="tushare",
    endpoint="us_tycr",
    dataset="bond_yield",
    role="supplement",
    priority=20,
    supported_markets=("CN", "US"),
)

TUSHARE_FX_BINDING = ProviderBinding(
    source_id="tushare.fx_daily.currency_exchange_rate",
    provider_family="tushare",
    upstream="tushare",
    endpoint="fx_daily",
    dataset="currency_exchange_rate",
    role="supplement",
    priority=20,
    supported_markets=("CN", "FX"),
)

TUSHARE_INDEX_VALUATION_BINDING = ProviderBinding(
    source_id="tushare.index_dailybasic.index_valuation",
    provider_family="tushare",
    upstream="tushare",
    endpoint="index_dailybasic",
    dataset="index_valuation",
    role="supplement",
    priority=20,
    supported_markets=("CN",),
)

_OPTION_UNDERLYING_MAP: tuple[tuple[str, str], ...] = (
    ("50ETF", "510050.SH"),
    ("300ETF", "510300.SH"),
    ("500ETF", "510500.SH"),
    ("创业板ETF", "159915.SZ"),
    ("深证100", "159901.SZ"),
)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _bs_price(s: float, k: float, t: float, r: float, sigma: float, is_call: bool) -> float:
    if t <= 0.0 or sigma <= 0.0 or s <= 0.0 or k <= 0.0:
        return max(s - k, 0.0) if is_call else max(k - s, 0.0)
    sqrt_t = math.sqrt(t)
    d1 = (math.log(s / k) + (r + 0.5 * sigma * sigma) * t) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    if is_call:
        return s * _norm_cdf(d1) - k * math.exp(-r * t) * _norm_cdf(d2)
    return k * math.exp(-r * t) * _norm_cdf(-d2) - s * _norm_cdf(-d1)


def solve_bs_iv(
    price: float,
    s: float,
    k: float,
    t: float,
    r: float,
    is_call: bool,
    *,
    lo: float = 1e-4,
    hi: float = 5.0,
    max_iter: int = 60,
    tol: float = 1e-6,
) -> float | None:
    """Solve Black-Scholes implied volatility via bisection."""
    if not all(math.isfinite(v) and v > 0.0 for v in (price, s, k, t)):
        return None
    intrinsic = max(s - k * math.exp(-r * t), 0.0) if is_call else max(k * math.exp(-r * t) - s, 0.0)
    if price <= intrinsic:
        return None
    p_lo = _bs_price(s, k, t, r, lo, is_call)
    p_hi = _bs_price(s, k, t, r, hi, is_call)
    if price < p_lo or price > p_hi:
        return None
    a, b = lo, hi
    for _ in range(max_iter):
        mid = 0.5 * (a + b)
        val = _bs_price(s, k, t, r, mid, is_call)
        if abs(val - price) <= tol:
            return mid
        if val < price:
            a = mid
        else:
            b = mid
    return 0.5 * (a + b)


def match_option_underlying(opt_name: str, exchange: str = "", opt_code: Any = None) -> str | None:
    """Map Chinese ETF option contract name/exchange to canonical ETF code."""
    text = str(opt_name or "")
    exch = str(exchange or "").upper()
    suffix = {"SSE": "SH", "SZSE": "SZ", "SH": "SH", "SZ": "SZ"}.get(exch)
    match = re.fullmatch(r"(?:OP)?([15]\d{5})(?:\.(SH|SZ))?", str(opt_code).strip())
    if match and suffix:
        expected = "SH" if match[1].startswith("5") else "SZ"
        if suffix != expected or (match[2] and match[2] != suffix):
            return None
        return f"{match[1]}.{suffix}"
    # Multiple STAR 50 ETFs share this abbreviation, and it also contains 50ETF.
    if "科创" in text:
        return None
    if "300ETF" in text and exch in ("SZSE", "SZ"):
        return "159919.SZ"
    if "500ETF" in text and exch in ("SZSE", "SZ"):
        return "159922.SZ"
    for kw, code in _OPTION_UNDERLYING_MAP:
        if kw in text:
            return code
    return None


class TushareHTTPClient:
    """Lightweight JSON-POST Tushare Pro client with retry & zero SDK dependency."""

    def __init__(
        self,
        token: str | None = None,
        *,
        api_url: str = TUSHARE_API_URL,
        timeout: float = 30.0,
        pause: float = 0.25,
        max_retries: int = 3,
        http_post: Callable[[str, dict[str, Any]], tuple[int, bytes]] | None = None,
    ) -> None:
        self.token = _resolve_token(token)
        self.api_url = api_url
        self.timeout = timeout
        self.pause = pause
        self.max_retries = max(1, int(max_retries))
        self._http_post = http_post

    def query(
        self,
        api_name: str,
        params: dict[str, Any] | None = None,
        fields: str = "",
    ) -> pd.DataFrame:
        if not self.token and self._http_post is None:
            raise ValueError("TUSHARE_TOKEN is required for TushareHTTPClient")
        payload: dict[str, Any] = {
            "api_name": api_name,
            "token": self.token,
            "params": params or {},
            "fields": fields,
        }
        body = self._post_with_retry(payload)
        code = body.get("code", 0)
        if code != 0:
            message = str(body.get("msg"))
            if self.token:
                message = message.replace(self.token, "***")
            raise RuntimeError(f"Tushare API error ({api_name}): code={code} msg={message}")
        data = body.get("data") or {}
        cols = data.get("fields") or []
        items = data.get("items") or []
        return pd.DataFrame(items, columns=cols)

    def _post_with_retry(self, payload: dict[str, Any]) -> dict[str, Any]:
        last_exc: Exception | None = None
        for attempt in range(self.max_retries):
            try:
                if self._http_post is not None:
                    status, content = self._http_post(self.api_url, payload)
                    if status >= 400:
                        if status in (429, 500, 502, 503, 504) and attempt + 1 < self.max_retries:
                            time.sleep(max(self.pause, 0.25) * (attempt + 1))
                            continue
                        raise RuntimeError(f"Tushare HTTP status {status}")
                    body: dict[str, Any] = json.loads(content.decode("utf-8"))
                else:
                    resp = requests.post(
                        self.api_url,
                        json=payload,
                        headers={"User-Agent": DEFAULT_USER_AGENT},
                        timeout=self.timeout,
                    )
                    if resp.status_code in (429, 500, 502, 503, 504) and attempt + 1 < self.max_retries:
                        time.sleep(max(self.pause, 0.25) * (attempt + 1))
                        continue
                    resp.raise_for_status()
                    body = resp.json()
                msg = str(body.get("msg", "")).lower()
                limited = str(body.get("code")) in {"429", "-2001"} or (
                    body.get("code") and any(
                        hint in msg for hint in ("每分钟", "每小时", "频率", "限流", "rate limit", "too many")
                    )
                )
                if limited and attempt + 1 < self.max_retries:
                    time.sleep(max(self.pause, 1.0) * (2**attempt))
                    continue
                if self.pause > 0:
                    time.sleep(self.pause)
                return body
            except requests.RequestException as exc:
                if (
                    isinstance(exc, requests.HTTPError)
                    and exc.response is not None
                    and exc.response.status_code not in (429, 500, 502, 503, 504)
                ):
                    raise
                last_exc = exc
                if attempt + 1 >= self.max_retries:
                    raise
                time.sleep(max(self.pause, 0.25) * (attempt + 1))
        assert last_exc is not None  # pragma: no cover
        raise last_exc  # pragma: no cover


def _fmt_ts_date(val: date | Any | None) -> str:
    if val is None:
        return ""
    if hasattr(val, "strftime"):
        return val.strftime("%Y%m%d")
    return str(val).replace("-", "")[:8]


def _fund_days(
    raw: pd.DataFrame, ts_code: str, column: str, start: str, end: str
) -> pd.Series:
    """Validate a single-fund reply before projecting the request code onto its rows."""
    if "ts_code" in raw:
        codes = raw.ts_code.astype("string").str.strip().str.upper()
        if not codes.eq(ts_code).fillna(False).all():
            raise ValueError("Fund request ignored instrument")
    days = parse_date_series(raw[column], errors="raise")
    if (
        days.isna().any()
        or (start and days.lt(pd.Timestamp(start)).any())
        or (end and days.gt(pd.Timestamp(end)).any())
    ):
        raise ValueError("Fund request ignored date range")
    return days.dt.date


def _unique_fund_observations(frame: pd.DataFrame) -> pd.DataFrame:
    """Do not use response order as a revision timestamp for shares or NAV."""
    rows = frame.drop_duplicates()
    if rows.duplicated(["etf_code", "date"]).any():
        raise ValueError("Conflicting fund observations")
    return rows.sort_values(["date", "etf_code"]).reset_index(drop=True)


class MissingDatedTerms(ValueError):
    """At least one quoted option lacks an eligible as-of master observation."""


class TushareETFProvider(Provider):
    """Tushare Pro pure-HTTP provider for ETF orthogonal & macro datasets."""

    def __init__(
        self,
        token: str | None = None,
        *,
        client: TushareHTTPClient | None = None,
    ) -> None:
        self._client = client or TushareHTTPClient(token=token)

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (
            TUSHARE_ETF_SHARE_FLOW_BINDING,
            TUSHARE_ETF_NAV_PREMIUM_BINDING,
            TUSHARE_ETF_OPTION_IV_BINDING,
            TUSHARE_ETF_HIST_BINDING,
            TUSHARE_BOND_YIELD_BINDING,
            TUSHARE_FX_BINDING,
            TUSHARE_INDEX_VALUATION_BINDING,
        )

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        instruments = resolve_instruments(request.instruments, request.parameters, ())
        start_s = _fmt_ts_date(request.start)
        end_s = _fmt_ts_date(request.end)
        try:
            if request.dataset == "etf_share_flow":
                df = self._fetch_etf_share_flow(instruments, start_s, end_s)
            elif request.dataset == "etf_nav_premium":
                df = self._fetch_etf_nav_premium(
                    instruments,
                    start_s,
                    end_s,
                    existing_prices=request.parameters.get("existing_prices"),
                )
            elif request.dataset == "etf_option_iv_surface":
                df = self._fetch_etf_option_iv_surface(
                    start_s,
                    end_s,
                    risk_free_rate=float(request.parameters.get("risk_free_rate", 0.02)),
                    max_trade_dates=int(request.parameters.get("max_trade_dates", 0)),
                )
            elif request.dataset == "etf_hist":
                df = self._fetch_etf_hist(
                    instruments,
                    start_s,
                    end_s,
                    reject_conflicting_prices=request.parameters.get("reject_conflicting_prices", False),
                )
            elif request.dataset == "bond_yield":
                df = self._fetch_bond_yield(start_s, end_s)
            elif request.dataset == "currency_exchange_rate":
                df = self._fetch_fx(start_s, end_s)
            elif request.dataset == "index_valuation":
                df = self._fetch_index_valuation(instruments, start_s, end_s)
            else:
                return ProviderResponse(
                    error=f"Unsupported dataset for TushareETFProvider: {request.dataset}"
                )
            return ProviderResponse(data=df, status_code=200, metadata={"count": len(df)})
        except Exception as exc:
            return ProviderResponse(error=f"TushareETFProvider({request.dataset}) failed: {exc}")

    def _pages(self, api_name: str, params: dict[str, Any]) -> pd.DataFrame:
        return collect_pages(
            lambda limit, offset: self._client.query(
                api_name, params=dict(params, limit=limit, offset=offset)
            )
        )

    def _fetch_etf_share_flow(self, instruments: tuple[str, ...], start_s: str, end_s: str) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        for sym in instruments:
            _, ts_code, _ = normalize_cn_symbol(sym)
            raw = self._pages(
                "fund_share",
                params={"ts_code": ts_code, "start_date": start_s, "end_date": end_s},
            )
            if raw.empty:
                continue
            df = pd.DataFrame(
                {
                    "etf_code": ts_code,
                    "date": _fund_days(raw, ts_code, "trade_date", start_s, end_s),
                    "fd_share": pd.to_numeric(raw["fd_share"], errors="coerce"),
                    "ann_date": parse_date_series(raw.reindex(columns=["ann_date"]).ann_date).dt.date,
                    "_source": TUSHARE_ETF_SHARE_FLOW_BINDING.source_id,
                }
            ).dropna(subset=["date", "fd_share"])
            # fund_share usually lacks an announcement. Do not backdate historical observations.
            observed = pd.Timestamp(shanghai_today())
            announced, days = parse_date_series(df.ann_date), parse_date_series(df.date)
            if (days > observed).any() or (announced < days).any():
                raise ValueError("Invalid share observation or disclosure date")
            visibility = announced.fillna(observed + timedelta(days=1))
            df["available_at"] = visibility.where(visibility.gt(days), days + timedelta(days=1)).dt.date
            frames.append(df[announced.isna() | announced.le(observed)])
        if not frames:
            return pd.DataFrame(columns=["etf_code", "date", "fd_share", "ann_date", "_source"])
        return _unique_fund_observations(pd.concat(frames, ignore_index=True))

    def _fetch_etf_nav_premium(
        self,
        instruments: tuple[str, ...],
        start_s: str,
        end_s: str,
        *,
        existing_prices: pd.DataFrame | None = None,
    ) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        for sym in instruments:
            _, ts_code, _ = normalize_cn_symbol(sym)
            raw = self._pages(
                "fund_nav",
                params={"ts_code": ts_code, "start_date": start_s, "end_date": end_s},
            )
            if raw.empty:
                continue
            date_col = "nav_date" if "nav_date" in raw.columns else "end_date"
            df = pd.DataFrame(
                {
                    "etf_code": ts_code,
                    "date": _fund_days(raw, ts_code, date_col, start_s, end_s),
                    "unit_nav": pd.to_numeric(raw.get("unit_nav"), errors="coerce"),
                    "accum_nav": pd.to_numeric(raw.get("accum_nav"), errors="coerce"),
                    "ann_date": parse_date_series(raw.reindex(columns=["ann_date"]).ann_date).dt.date,
                }
            ).dropna(subset=["date", "unit_nav"])
            if df.ann_date.isna().any() or (df.ann_date < df.date).any():
                raise ValueError("Missing or invalid fund NAV disclosure date")
            frames.append(df)
        if not frames:
            return pd.DataFrame(
                columns=[
                    "etf_code",
                    "date",
                    "unit_nav",
                    "accum_nav",
                    "close",
                    "premium_rate",
                    "ann_date",
                    "_source",
                ]
            )
        out = _unique_fund_observations(pd.concat(frames, ignore_index=True))
        out["close"] = np.nan
        if existing_prices is not None and not existing_prices.empty:
            px = existing_prices.copy()
            c_col = "security_code" if "security_code" in px.columns else "etf_code"
            d_col = "trade_date" if "trade_date" in px.columns else "date"
            px = px[[c_col, d_col, "close"]].rename(
                columns={c_col: "etf_code", d_col: "date", "close": "_px_close"}
            )
            px["date"] = parse_date_series(px["date"]).dt.date
            # Only conflicting prices for a requested NAV key affect this calculation.
            out = _unique_fund_observations(
                out.merge(px.drop_duplicates(), on=["etf_code", "date"], how="left")
            )
            out["close"] = out["_px_close"]
            out = out.drop(columns=["_px_close"])
        nav_vals = pd.to_numeric(out["unit_nav"], errors="coerce").to_numpy(dtype=float)
        close_vals = pd.to_numeric(out["close"], errors="coerce").to_numpy(dtype=float)
        valid_prem = np.isfinite(nav_vals) & np.isfinite(close_vals) & (nav_vals > 0)
        prem_arr = np.full(len(out), np.nan, dtype=float)
        prem_arr[valid_prem] = close_vals[valid_prem] / nav_vals[valid_prem] - 1.0
        out["premium_rate"] = prem_arr
        out["_source"] = TUSHARE_ETF_NAV_PREMIUM_BINDING.source_id
        return (
            out[["etf_code", "date", "unit_nav", "accum_nav", "close", "premium_rate", "ann_date", "_source"]]
            .sort_values(["date", "etf_code"])
            .reset_index(drop=True)
        )

    def _fetch_etf_option_iv_surface(
        self,
        start_s: str,
        end_s: str,
        *,
        risk_free_rate: float = 0.02,
        max_trade_dates: int = 0,
    ) -> pd.DataFrame:
        basics_frames: list[pd.DataFrame] = []
        for exch in ("SSE", "SZSE"):
            b = self._pages("opt_basic", params={"exchange": exch})
            if not b.empty:
                if "exchange" in b and not b.exchange.eq(exch).fillna(False).all():
                    raise ValueError("Option master ignored exchange")
                b["exchange"] = exch
                b["fetch_date"] = shanghai_today()
                basics_frames.append(b)
        if not basics_frames:
            return pd.DataFrame()
        basics = pd.concat(basics_frames, ignore_index=True)
        # Query opt_daily per trading date (via trade_cal) to avoid Tushare 2000-row cap
        cal = self._pages(
            "trade_cal",
            params={"exchange": "SSE", "start_date": start_s, "end_date": end_s, "is_open": "1"},
        )
        trade_dates: list[str] = []
        if not cal.empty and "cal_date" in cal.columns:
            trade_dates = sorted(str(x) for x in cal["cal_date"].dropna().unique())
            if max_trade_dates > 0 and len(trade_dates) > max_trade_dates:
                trade_dates = trade_dates[-max_trade_dates:]

        daily_frames: list[pd.DataFrame] = []
        if trade_dates:
            for td in trade_dates:
                for exch in ("SSE", "SZSE"):
                    d = self._pages("opt_daily", params={"exchange": exch, "trade_date": td})
                    if not d.empty:
                        daily_frames.append(d)
        else:
            for exch in ("SSE", "SZSE"):
                d = self._pages(
                    "opt_daily",
                    params={"exchange": exch, "start_date": start_s, "end_date": end_s},
                )
                if not d.empty:
                    daily_frames.append(d)
        if not daily_frames:
            return pd.DataFrame()
        daily = pd.concat(daily_frames, ignore_index=True)
        sessions = parse_date_series(daily.trade_date, errors="raise").dt.strftime("%Y%m%d")
        if (
            sessions.isna().any()
            or (start_s and sessions.min() < start_s)
            or (end_s and sessions.max() > end_s)
            or (trade_dates and set(sessions) != set(trade_dates))
        ):
            raise ValueError("Option session coverage mismatch")
        try:
            return self.option_surface_from_bars(
                basics, daily, risk_free_rate=risk_free_rate, max_trade_dates=max_trade_dates
            )
        except MissingDatedTerms:
            # The current opt_basic master may be newer than *every* quote.
            # Require contract-by-contract evidence dated to each session.
            from ._historical_iv import historical_inputs

            terms, quotes, evidence = historical_inputs(basics, daily, shanghai_today())
            surface = self.option_surface_from_bars(
                terms, quotes, risk_free_rate=risk_free_rate, max_trade_dates=max_trade_dates
            )
            expected = {
                (row.exchange_trade_date, match_option_underlying(row.name, row.exchange, row.opt_code))
                for row in terms.itertuples(index=False)
            }
            if (
                surface.empty
                or surface.duplicated(["date", "underlying_code"]).any()
                or not np.isfinite(surface.atm_iv).all()
                or not surface.atm_iv.gt(0).all()
                or {(str(r.date), r.underlying_code) for r in surface.itertuples(index=False)} != expected
            ):
                raise ValueError("Incomplete historical IV coverage") from None
            surface.attrs["contract_evidence_sha256"] = evidence
            surface.attrs["exchange_terms"] = len(terms)
            return surface

    @staticmethod
    def option_surface_from_bars(
        basics: pd.DataFrame, daily: pd.DataFrame, *, risk_free_rate: float = 0.02, max_trade_dates: int = 0
    ) -> pd.DataFrame:
        """Use a single contract definition per quote, even across repeated master snapshots."""
        basics = basics.loc[basics.ts_code.isin(daily.ts_code)].copy()
        terms = basics.reindex(columns=["name", "exchange", "opt_code"]).astype("string").fillna("")
        basics["underlying_code"] = [
            match_option_underlying(n, e, c) for n, e, c in terms.itertuples(index=False, name=None)
        ]
        fields = ["ts_code", "underlying_code", "call_put", "exercise_price", "maturity_date"]
        if daily.duplicated(["ts_code", "trade_date"]).any():
            raise ValueError("Ambiguous option settlement")
        # A single late snapshot is just as unsafe as the latest of several
        # revisions. A dated exchange bulletin is evidence for that day only.
        bulletin = "exchange_trade_date" in basics
        stamp = "exchange_trade_date" if bulletin else "fetch_date"
        if stamp not in basics:
            raise ValueError("Undated option adjustments")
        dated = basics[fields].copy()
        dated["_asof"] = parse_date_series(basics[stamp], errors="raise").astype("datetime64[ns]")
        dated = dated.dropna(subset=["_asof"]).drop_duplicates()
        if dated.duplicated(["ts_code", "_asof"]).any():
            raise ValueError("Conflicting option terms on one observation day")
        quotes = daily.copy()
        quotes["_asof"] = parse_date_series(quotes.trade_date, errors="raise").astype("datetime64[ns]")
        for side in (quotes, dated):
            side["ts_code"] = side.ts_code.astype("string[python]")
        dated["_matched_terms"] = True
        merged = pd.merge_asof(
            quotes.sort_values("_asof"), dated.sort_values("_asof"), by="ts_code", on="_asof",
            direction="backward", tolerance=pd.Timedelta(0) if bulletin else None,
        )
        matched = merged["_matched_terms"].notna()
        if (matched & (~merged.call_put.isin(["C", "P"]) | merged.underlying_code.isna())).any():
            raise ValueError("Unresolved option contract")
        if not matched.all():
            raise MissingDatedTerms("Unresolved option contract without dated terms")
        merged["trade_dt"] = parse_date_series(merged["trade_date"])
        merged["mat_dt"] = parse_date_series(merged["maturity_date"])
        merged["ttm"] = (merged["mat_dt"] - merged["trade_dt"]).dt.days / 365.0
        merged["strike"] = pd.to_numeric(merged["exercise_price"], errors="coerce")
        merged["close"] = pd.to_numeric(merged["close"], errors="coerce")
        for column in ("oi", "vol"):
            merged[column] = pd.to_numeric(merged[column], errors="raise")
        # Untraded options need not have an observed close. Do not synthesize
        # a price from settlement, or discard a traded quote with no close.
        merged = merged.loc[~(merged.close.isna() & merged.vol.eq(0))].copy()
        required = ["strike", "close", "oi", "vol", "ttm"]
        if not np.isfinite(merged[required].to_numpy(float, na_value=np.nan)).all() or (
            merged[["oi", "vol"]] < 0
        ).any().any():
            raise ValueError("Incomplete or negative option inputs")
        merged = merged[(merged["ttm"] > 5.0 / 365.0) & (merged["close"] > 0) & (merged["strike"] > 0)]
        # Choose the nearest maturity and then the contract code for equal ATM distances.
        merged = merged.sort_values(["trade_dt", "underlying_code", "ttm", "ts_code"])

        # Limit dates if requested
        unique_dates = sorted(merged["trade_dt"].dropna().unique())
        if max_trade_dates > 0 and len(unique_dates) > max_trade_dates:
            keep = set(unique_dates[-max_trade_dates:])
            merged = merged[merged["trade_dt"].isin(keep)]

        rows: list[dict[str, Any]] = []
        for (tdt, ucode), grp in merged.groupby(["trade_dt", "underlying_code"]):
            calls = grp[grp["call_put"].astype(str).str.upper() == "C"]
            puts = grp[grp["call_put"].astype(str).str.upper() == "P"]
            if calls.empty or puts.empty:
                continue
            # Put-call parity proxy for underlying spot S
            paired = calls[["strike", "ttm", "close"]].merge(
                puts[["strike", "ttm", "close"]],
                on=["strike", "ttm"],
                suffixes=("_c", "_p"),
            )
            if paired.empty:
                continue
            paired["implied_s"] = (
                paired["close_c"]
                - paired["close_p"]
                + paired["strike"] * np.exp(-risk_free_rate * paired["ttm"])
            )
            spot = float(paired["implied_s"].median())
            if not math.isfinite(spot) or spot <= 0:
                continue

            call_ivs: list[tuple[float, float]] = []
            put_ivs: list[tuple[float, float]] = []
            for row in grp.itertuples(index=False):
                is_call = str(row.call_put).upper() == "C"
                iv = solve_bs_iv(
                    float(row.close), spot, float(row.strike), float(row.ttm), risk_free_rate, is_call
                )
                if iv is None:
                    continue
                moneyness = float(row.strike) / spot
                if is_call:
                    call_ivs.append((moneyness, iv))
                else:
                    put_ivs.append((moneyness, iv))

            if not call_ivs or not put_ivs:
                continue
            atm_c = min(call_ivs, key=lambda x: abs(x[0] - 1.0))[1]
            atm_p = min(put_ivs, key=lambda x: abs(x[0] - 1.0))[1]
            atm_iv = 0.5 * (atm_c + atm_p)
            otm_puts = [iv for m, iv in put_ivs if 0.85 <= m <= 0.97]
            otm_calls = [iv for m, iv in call_ivs if 1.03 <= m <= 1.15]
            put_skew = (float(np.mean(otm_puts)) - atm_iv) if otm_puts else np.nan
            rr_25d = (
                (float(np.mean(otm_calls)) - float(np.mean(otm_puts))) if (otm_calls and otm_puts) else np.nan
            )
            c_oi, p_oi = float(calls["oi"].sum()), float(puts["oi"].sum())
            c_vol, p_vol = float(calls["vol"].sum()), float(puts["vol"].sum())
            rows.append(
                {
                    "underlying_code": str(ucode),
                    "date": pd.Timestamp(tdt).date(),
                    "atm_iv": atm_iv,
                    "atm_call_iv": atm_c,
                    "atm_put_iv": atm_p,
                    "rr_25d": rr_25d,
                    "put_skew": put_skew,
                    "pcr_oi": p_oi / c_oi if c_oi > 0 else np.nan,
                    "pcr_vol": p_vol / c_vol if c_vol > 0 else np.nan,
                    "total_oi": c_oi + p_oi,
                    "total_vol": c_vol + p_vol,
                    "n_contracts": len(grp),
                    "_source": TUSHARE_ETF_OPTION_IV_BINDING.source_id,
                }
            )
        if not rows:
            return pd.DataFrame()
        return pd.DataFrame(rows).sort_values(["date", "underlying_code"]).reset_index(drop=True)

    def _fetch_etf_hist(
        self,
        instruments: tuple[str, ...],
        start_s: str,
        end_s: str,
        *,
        reject_conflicting_prices: bool = False,
    ) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        for sym in instruments:
            _, ts_code, _ = normalize_cn_symbol(sym)
            raw = self._pages(
                "fund_daily",
                params={"ts_code": ts_code, "start_date": start_s, "end_date": end_s},
            )
            if raw.empty:
                continue
            df = pd.DataFrame(
                {
                    "etf_code": ts_code,
                    "date": _fund_days(raw, ts_code, "trade_date", start_s, end_s),
                    "open": pd.to_numeric(raw["open"], errors="coerce"),
                    "high": pd.to_numeric(raw["high"], errors="coerce"),
                    "low": pd.to_numeric(raw["low"], errors="coerce"),
                    "close": pd.to_numeric(raw["close"], errors="coerce"),
                    # Tushare fund_daily: vol in lots (x100 shares), amount in kCNY (x1000 yuan)
                    "volume": pd.to_numeric(raw["vol"], errors="coerce") * 100.0,
                    "amount": pd.to_numeric(raw["amount"], errors="coerce") * 1000.0,
                    "adj_factor": np.nan,
                    "_source": TUSHARE_ETF_HIST_BINDING.source_id,
                }
            ).dropna(subset=["date", "close"])
            factors = self._pages(
                "fund_adj", params={"ts_code": ts_code, "start_date": start_s, "end_date": end_s},
            )
            if not factors.empty:
                days = _fund_days(factors, ts_code, "trade_date", start_s, end_s)
                values = pd.to_numeric(factors.adj_factor, errors="raise")
                if days.duplicated().any() or (values <= 0).any() or not np.isfinite(values).all():
                    raise ValueError("Invalid fund adjustment series")
                df["adj_factor"] = df.date.map(values.set_axis(days))
            if "pre_close" in raw:
                df["pre_close"] = pd.to_numeric(raw["pre_close"], errors="coerce")
            frames.append(df)
        if not frames:
            return pd.DataFrame()
        bars = pd.concat(frames, ignore_index=True)
        # Routine callers retain the documented last-quote policy. Audits and
        # NAV comparisons require a single unambiguous price for each key.
        if reject_conflicting_prices:
            return _unique_fund_observations(bars)
        return (
            bars.drop_duplicates(subset=["etf_code", "date"], keep="last")
            .sort_values(["date", "etf_code"])
            .reset_index(drop=True)
        )

    def _fetch_bond_yield(self, start_s: str, end_s: str) -> pd.DataFrame:
        us = self._pages("us_tycr", params={"start_date": start_s, "end_date": end_s})
        if us.empty:
            return pd.DataFrame()
        out = pd.DataFrame(
            {
                "date": pd.to_datetime(us["date"], errors="coerce").dt.date,
                "yield_us_2y": pd.to_numeric(us.get("y2"), errors="coerce"),
                "yield_us_5y": pd.to_numeric(us.get("y5"), errors="coerce"),
                "yield_us_10y": pd.to_numeric(us.get("y10"), errors="coerce"),
                "yield_us_30y": pd.to_numeric(us.get("y30"), errors="coerce"),
                "_source": TUSHARE_BOND_YIELD_BINDING.source_id,
            }
        ).dropna(subset=["date"])
        return out.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)

    def _fetch_fx(self, start_s: str, end_s: str) -> pd.DataFrame:
        # FXCM publishes offshore RMB here. It must not fill a gap in onshore USD/CNY.
        raw = self._pages(
            "fx_daily",
            params={"ts_code": "USDCNH.FXCM", "start_date": start_s, "end_date": end_s},
        )
        if raw.empty:
            return pd.DataFrame()
        out = pd.DataFrame(
            {
                "date": parse_date_series(raw["trade_date"]).dt.date,
                "usd_cnh": pd.to_numeric(raw.get("bid_close", raw.get("close")), errors="coerce"),
                "_source": TUSHARE_FX_BINDING.source_id,
            }
        ).dropna(subset=["date", "usd_cnh"])
        return out.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)

    def _fetch_index_valuation(self, instruments: tuple[str, ...], start_s: str, end_s: str) -> pd.DataFrame:
        codes = instruments or ("000300.SH",)
        frames: list[pd.DataFrame] = []
        for sym in codes:
            _, ts_code, _ = normalize_cn_symbol(sym)
            raw = self._pages(
                "index_dailybasic",
                params={"ts_code": ts_code, "start_date": start_s, "end_date": end_s},
            )
            if raw.empty:
                continue
            df = pd.DataFrame(
                {
                    "index_code": ts_code,
                    "date": parse_date_series(raw["trade_date"]).dt.date,
                    "pe": pd.to_numeric(raw.get("pe"), errors="coerce"),
                    "pe_ttm": pd.to_numeric(raw.get("pe_ttm"), errors="coerce"),
                    "pb": pd.to_numeric(raw.get("pb"), errors="coerce"),
                    "pb_mrq": pd.to_numeric(raw.get("pb"), errors="coerce"),
                    "dividend_yield": np.nan,
                    "_source": TUSHARE_INDEX_VALUATION_BINDING.source_id,
                }
            ).dropna(subset=["date"])
            frames.append(df)
        if not frames:
            return pd.DataFrame()
        return (
            pd.concat(frames, ignore_index=True)
            .drop_duplicates(subset=["index_code", "date"], keep="last")
            .sort_values(["date", "index_code"])
            .reset_index(drop=True)
        )


__all__ = [
    "TUSHARE_API_URL",
    "TUSHARE_BOND_YIELD_BINDING",
    "TUSHARE_ETF_HIST_BINDING",
    "TUSHARE_ETF_NAV_PREMIUM_BINDING",
    "TUSHARE_ETF_OPTION_IV_BINDING",
    "TUSHARE_ETF_SHARE_FLOW_BINDING",
    "TUSHARE_FX_BINDING",
    "TUSHARE_INDEX_VALUATION_BINDING",
    "TushareETFProvider",
    "TushareHTTPClient",
    "match_option_underlying",
    "solve_bs_iv",
]
