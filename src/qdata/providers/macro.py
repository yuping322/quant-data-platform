"""Zero-SDK-on-import macro, FX, and index valuation provider (AkShare + FRED).

Provides:
- ``bond_yield`` (authoritative, priority=15): CN/US 2Y/5Y/10Y/30Y sovereign yields via
  AkShare ``bond_zh_us_rate``.
- ``index_valuation`` (authoritative, priority=15): index PE-TTM / PB via AkShare
  ``stock_index_pe_lg``, plus optional monthly-to-daily expansion helper.
- ``currency_exchange_rate`` (authoritative SAFE + supplement FRED ``DEXCHUS``):
  dual-source USD/CNY with per-100-USD normalization, ``[4.0, 12.0]`` sanity bounds,
  and automatic SAFE -> FRED zero-dependency CSV failover.

All third-party SDK imports (``akshare``) happen strictly lazily inside fetch methods
so importing this module preserves the read-path zero-SDK invariant.
"""

from __future__ import annotations

import io
import math
from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

import numpy as np
import pandas as pd
import requests  # type: ignore[import-untyped]

from qdata.time_utils import SHANGHAI_TZ

from ._free_utils import resolve_instruments
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

FRED_DEXCHUS_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=DEXCHUS"

AKSHARE_BOND_YIELD_BINDING = ProviderBinding(
    source_id="akshare.chinabond.bond_yield",
    provider_family="akshare",
    upstream="chinabond",
    endpoint="bond_zh_us_rate",
    dataset="bond_yield",
    role="authoritative",
    priority=15,
    supported_markets=("CN", "US"),
)

AKSHARE_INDEX_VALUATION_BINDING = ProviderBinding(
    source_id="akshare.legulegu.index_valuation",
    provider_family="akshare",
    upstream="legulegu",
    endpoint="stock_index_pe_lg",
    dataset="index_valuation",
    role="authoritative",
    priority=15,
    supported_markets=("CN",),
)

AKSHARE_FX_BINDING = ProviderBinding(
    source_id="akshare.safe.currency_exchange_rate",
    provider_family="akshare",
    upstream="safe",
    endpoint="currency_boc_safe",
    dataset="currency_exchange_rate",
    role="authoritative",
    priority=15,
    supported_markets=("CN", "FX"),
)

FRED_FX_BINDING = ProviderBinding(
    source_id="fred.csv.currency_exchange_rate",
    provider_family="fred",
    upstream="fred",
    endpoint="DEXCHUS",
    dataset="currency_exchange_rate",
    role="supplement",
    priority=25,
    supported_markets=("US", "FX"),
)


def select_pe_ttm_column(columns: Sequence[object]) -> str:
    """Pick the most appropriate PE-TTM column from a legulegu/AkShare valuation frame."""
    names = [str(c) for c in columns]
    preferred = (
        "滚动市盈率",
        "市盈率TTM",
        "pe_ttm",
        "PE_TTM",
        "静态市盈率",
        "市盈率",
        "pe",
        "PE",
    )
    for target in preferred:
        for col in names:
            if col == target:
                return col
    for col in names:
        low = col.lower()
        if "滚动" in col or "ttm" in low:
            return col
    for col in names:
        low = col.lower()
        if "市盈率" in col or low == "pe" or low.startswith("pe_"):
            return col
    raise ValueError(f"Could not locate PE-TTM column in columns={names}")


def normalize_usdcny_frame(
    raw_df: pd.DataFrame,
    *,
    start: date | None = None,
    end: date | None = None,
    source_label: str = "fred.csv.currency_exchange_rate",
) -> pd.DataFrame:
    """Normalize a raw USD/CNY frame (date, value) with per-100 scaling & [4, 12] bounds."""
    if raw_df is None or raw_df.empty:
        return pd.DataFrame(columns=["date", "usd_cny", "_source"])

    df = raw_df.copy()
    date_col = None
    for cand in ("date", "trade_date", "日期", "observation_date", "DATE"):
        if cand in df.columns:
            date_col = cand
            break
    if date_col is None:
        date_col = str(df.columns[0])

    val_col = None
    for cand in ("usd_cny", "usdcny", "DEXCHUS", "美元", "中间价", "value", "close"):
        if cand in df.columns:
            val_col = cand
            break
    if val_col is None:
        val_col = str(df.columns[1]) if len(df.columns) > 1 else str(df.columns[0])

    out = pd.DataFrame(
        {
            "date": pd.to_datetime(df[date_col], errors="coerce").dt.date,
            "usd_cny": pd.to_numeric(df[val_col], errors="coerce"),
        }
    ).dropna(subset=["date", "usd_cny"])

    if out.empty:
        return pd.DataFrame(columns=["date", "usd_cny", "_source"])

    # SAFE central parity is quoted per 100 USD (~700.0 -> ~7.0).
    median_val = float(out["usd_cny"].median())
    if median_val > 50.0:
        out["usd_cny"] = out["usd_cny"] / 100.0

    out = out[(out["usd_cny"] >= 4.0) & (out["usd_cny"] <= 12.0)]
    if start is not None:
        out = out[out["date"] >= start]
    if end is not None:
        out = out[out["date"] <= end]
    out = out.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)
    out["_source"] = source_label
    return out[["date", "usd_cny", "_source"]]


def parse_fred_dexchus_csv(
    csv_text: str,
    *,
    start: date | None = None,
    end: date | None = None,
) -> pd.DataFrame:
    """Parse FRED DEXCHUS CSV bytes/text into canonical ``currency_exchange_rate`` rows."""
    raw = pd.read_csv(io.StringIO(csv_text))
    return normalize_usdcny_frame(raw, start=start, end=end, source_label=FRED_FX_BINDING.source_id)


def parse_bond_zh_us_rate(
    raw_df: pd.DataFrame,
    *,
    start: date | None = None,
    end: date | None = None,
) -> pd.DataFrame:
    """Normalize AkShare ``bond_zh_us_rate`` frame into canonical ``bond_yield`` schema."""
    if raw_df is None or raw_df.empty:
        return pd.DataFrame()
    col_map = {
        "日期": "date",
        "中国国债收益率2年": "yield_cn_2y",
        "中国国债收益率5年": "yield_cn_5y",
        "中国国债收益率10年": "yield_cn_10y",
        "中国国债收益率30年": "yield_cn_30y",
        "中国国债收益率10年-2年": "yield_cn_spread_10_2",
        "中国GDP年增率": "cn_gdp_yoy",
        "美国国债收益率2年": "yield_us_2y",
        "美国国债收益率5年": "yield_us_5y",
        "美国国债收益率10年": "yield_us_10y",
        "美国国债收益率30年": "yield_us_30y",
        "美国国债收益率10年-2年": "yield_us_spread_10_2",
        "美国GDP年增率": "us_gdp_yoy",
    }
    renamed = raw_df.rename(columns={k: v for k, v in col_map.items() if k in raw_df.columns}).copy()
    if "date" not in renamed.columns:
        return pd.DataFrame()
    renamed["date"] = pd.to_datetime(renamed["date"], errors="coerce").dt.date
    renamed = renamed.dropna(subset=["date"])
    for col in renamed.columns:
        if col != "date":
            renamed[col] = pd.to_numeric(renamed[col], errors="coerce")
    if start is not None:
        renamed = renamed[renamed["date"] >= start]
    if end is not None:
        renamed = renamed[renamed["date"] <= end]
    renamed = renamed.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)
    renamed["_source"] = AKSHARE_BOND_YIELD_BINDING.source_id
    return renamed


def expand_monthly_valuation_to_daily(
    val_df: pd.DataFrame,
    price_df: pd.DataFrame,
    *,
    proxy_code: str = "510300.SH",
    index_code: str = "000300.SH",
) -> pd.DataFrame:
    """Expand sparse/monthly index PE-TTM observations to daily frequency via proxy ETF prices.

    Uses causal forward-fill of implied EPS = proxy_close(t0) / pe_ttm(t0) so daily PE(t) =
    proxy_close(t) / eps(t0) without look-ahead bias.
    """
    if val_df.empty or price_df.empty:
        return val_df.copy()
    date_col = "trade_date" if "trade_date" in val_df.columns else "date"
    pe_col = "pe_ttm" if "pe_ttm" in val_df.columns else "pe"
    px_date_col = "trade_date" if "trade_date" in price_df.columns else "date"
    px_code_col = "security_code" if "security_code" in price_df.columns else "etf_code"

    sub_val = val_df.copy()
    if "index_code" in sub_val.columns:
        sub_val = sub_val[sub_val["index_code"] == index_code]
    sub_val[date_col] = pd.to_datetime(sub_val[date_col], errors="coerce")
    sub_val[pe_col] = pd.to_numeric(sub_val[pe_col], errors="coerce")
    sub_val = sub_val.dropna(subset=[date_col, pe_col]).sort_values(date_col)
    if sub_val.empty:
        return val_df.copy()

    sub_px = price_df[price_df[px_code_col] == proxy_code].copy()
    if sub_px.empty:
        return val_df.copy()
    sub_px[px_date_col] = pd.to_datetime(sub_px[px_date_col], errors="coerce")
    sub_px["close"] = pd.to_numeric(sub_px["close"], errors="coerce")
    sub_px = sub_px.dropna(subset=[px_date_col, "close"]).sort_values(px_date_col)
    sub_px = sub_px.drop_duplicates(subset=[px_date_col], keep="last")

    # Determine if valuation is already dense (median gap <= 7 days)
    if len(sub_val) >= 5:
        median_gap = float(sub_val[date_col].diff().dt.days.dropna().median())
        if math.isfinite(median_gap) and median_gap <= 7.0:
            return val_df.copy()

    merged = pd.merge_asof(
        sub_px[[px_date_col, "close"]].rename(columns={px_date_col: date_col}),
        sub_val[[date_col, pe_col]].rename(columns={date_col: "obs_date", pe_col: "obs_pe"}),
        left_on=date_col,
        right_on="obs_date",
        direction="backward",
    ).dropna(subset=["obs_date", "obs_pe"])

    if merged.empty:
        return val_df.copy()

    px_at_obs = pd.merge_asof(
        sub_val[[date_col, pe_col]].rename(columns={date_col: "obs_date"}),
        sub_px[[px_date_col, "close"]].rename(columns={px_date_col: "obs_date", "close": "obs_close"}),
        on="obs_date",
        direction="backward",
    ).dropna(subset=["obs_close"])
    pe_vals = px_at_obs[pe_col].to_numpy(dtype=float)
    close_vals = px_at_obs["obs_close"].to_numpy(dtype=float)
    valid_pe = np.isfinite(pe_vals) & np.isfinite(close_vals) & (pe_vals > 0) & (close_vals > 0)
    implied_eps = np.full(len(px_at_obs), np.nan, dtype=float)
    implied_eps[valid_pe] = close_vals[valid_pe] / pe_vals[valid_pe]
    px_at_obs["implied_eps"] = implied_eps
    merged = merged.merge(px_at_obs[["obs_date", "implied_eps"]], on="obs_date", how="left")
    merged = merged.dropna(subset=["implied_eps"])
    eps_arr = merged["implied_eps"].to_numpy(dtype=float)
    merged = merged[np.isfinite(eps_arr) & (eps_arr > 0)]
    if merged.empty:
        return val_df.copy()

    out = pd.DataFrame(
        {
            date_col: merged[date_col],
            "index_code": index_code,
            pe_col: merged["close"] / merged["implied_eps"],
        }
    )
    if pe_col == "pe_ttm" and "pe" in val_df.columns:
        out["pe"] = out["pe_ttm"]
    return out.drop_duplicates(subset=[date_col], keep="last").sort_values(date_col).reset_index(drop=True)


class MacroFreeProvider(Provider):
    """Macro/FX/Index valuation provider with zero-SDK FRED fallback."""

    def __init__(
        self,
        *,
        timeout: float = 20.0,
        fx_source: str = "auto",
        http_get: Callable[[str, dict[str, Any] | None], tuple[int, bytes]] | None = None,
    ) -> None:
        self._fx_source = fx_source
        self._timeout = timeout
        self._http_get = http_get

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (
            AKSHARE_BOND_YIELD_BINDING,
            AKSHARE_INDEX_VALUATION_BINDING,
            AKSHARE_FX_BINDING,
            FRED_FX_BINDING,
        )

    def _get(self, url: str, params: dict[str, Any] | None = None) -> tuple[int, bytes]:
        if self._http_get is not None:
            return self._http_get(url, params)
        resp = requests.get(
            url,
            params=params,
            timeout=self._timeout,
        )
        resp.raise_for_status()
        return resp.status_code, resp.content

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        def day(value: object) -> date | None:
            if value is None:
                return None
            stamp = pd.Timestamp(str(value))
            if pd.isna(stamp):
                raise ValueError("Invalid date")
            return (stamp.tz_convert(SHANGHAI_TZ) if stamp.tzinfo else stamp).date()

        try:
            start_d, end_d = day(request.start), day(request.end)
        except (ValueError, TypeError, OverflowError):
            return ProviderResponse(error="Invalid macro date window")

        if request.dataset == "bond_yield":
            return self._fetch_bond_yield(start_d, end_d)
        if request.dataset == "index_valuation":
            return self._fetch_index_valuation(request, start_d, end_d)
        if request.dataset == "currency_exchange_rate":
            return self._fetch_fx(request, start_d, end_d)
        return ProviderResponse(error=f"Unsupported dataset for MacroFreeProvider: {request.dataset}")

    def _fetch_bond_yield(self, start: date | None, end: date | None) -> ProviderResponse:
        try:
            import akshare as ak  # lazy import to preserve read-path zero-SDK invariant
        except ImportError as exc:
            return ProviderResponse(error=f"akshare unavailable for bond_yield: {exc}")
        try:
            start_str = start.strftime("%Y%m%d") if start is not None else "20150101"
            yields = getattr(ak, "bond_zh_us_yield_em", None) or ak.bond_zh_us_rate
            raw = yields(start_date=start_str)
            df = parse_bond_zh_us_rate(raw, start=start, end=end)
            return ProviderResponse(
                data=df,
                status_code=200,
                metadata={"endpoint": "bond_zh_us_rate", "count": len(df)},
            )
        except Exception as exc:
            return ProviderResponse(error=f"akshare bond_zh_us_rate failed: {exc}")

    def _fetch_index_valuation(
        self, request: ProviderRequest, start: date | None, end: date | None
    ) -> ProviderResponse:
        try:
            import akshare as ak  # lazy import
        except ImportError as exc:
            return ProviderResponse(error=f"akshare unavailable for index_valuation: {exc}")
        symbol_name = str(request.parameters.get("symbol_name", "沪深300"))
        instruments = resolve_instruments(request.instruments, request.parameters, ())
        if len(instruments) > 1:
            return ProviderResponse(error="One index per symbol_name is required")
        index_code = instruments[0] if instruments else str(request.parameters.get("index_code", "000300.SH"))
        if index_code != "000300.SH" and "symbol_name" not in request.parameters:
            return ProviderResponse(error="Specify symbol_name for a non-CSI300 valuation")
        try:
            raw = ak.stock_index_pe_lg(symbol=symbol_name)
            if raw is None or raw.empty:
                return ProviderResponse(
                    data=pd.DataFrame(columns=["index_code", "date", "pe", "pe_ttm", "_source"]),
                    status_code=200,
                )
            date_col = "日期" if "日期" in raw.columns else str(raw.columns[0])
            pe_col = select_pe_ttm_column(raw.columns)
            df = pd.DataFrame(
                {
                    "index_code": index_code,
                    "date": pd.to_datetime(raw[date_col], errors="coerce").dt.date,
                    "pe_ttm": pd.to_numeric(raw[pe_col], errors="coerce"),
                }
            ).dropna(subset=["date", "pe_ttm"])
            df["pe"] = df["pe_ttm"]
            df["pb"] = np.nan
            df["pb_mrq"] = np.nan
            df["dividend_yield"] = np.nan
            df["_source"] = AKSHARE_INDEX_VALUATION_BINDING.source_id
            if start is not None:
                df = df[df["date"] >= start]
            if end is not None:
                df = df[df["date"] <= end]
            df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date").reset_index(drop=True)
            return ProviderResponse(
                data=df[["index_code", "date", "pe", "pe_ttm", "pb", "pb_mrq", "dividend_yield", "_source"]],
                status_code=200,
                metadata={"endpoint": "stock_index_pe_lg", "count": len(df)},
            )
        except Exception as exc:
            return ProviderResponse(error=f"akshare stock_index_pe_lg failed: {exc}")

    def _fetch_fx(self, request: ProviderRequest, start: date | None, end: date | None) -> ProviderResponse:
        fx_source = str(request.parameters.get("fx_source", self._fx_source)).lower()
        errors: list[str] = []

        if fx_source in ("auto", "akshare", "safe"):
            try:
                import akshare as ak  # lazy import

                rates = getattr(ak, "fx_central_parity_safe", None) or ak.currency_boc_safe
                raw = rates()
                df = normalize_usdcny_frame(
                    raw, start=start, end=end, source_label=AKSHARE_FX_BINDING.source_id
                )
                if not df.empty:
                    return ProviderResponse(
                        data=df,
                        status_code=200,
                        metadata={"endpoint": "currency_boc_safe", "count": len(df)},
                    )
                errors.append("akshare currency_boc_safe returned empty frame")
            except Exception as exc:
                errors.append(f"akshare currency_boc_safe failed: {exc}")
            if fx_source in ("akshare", "safe"):
                return ProviderResponse(error="; ".join(errors))

        # FRED DEXCHUS zero-dependency CSV failover (or explicit fx_source="fred")
        try:
            bounds = {k: d.isoformat() for k, d in (("cosd", start), ("coed", end)) if d}
            try:
                status, content = self._get(FRED_DEXCHUS_URL, bounds or None)
            except (requests.Timeout, requests.ConnectionError):
                status, content = self._get(FRED_DEXCHUS_URL, bounds or None)
            if status != 200:
                raise ValueError(f"HTTP {status}")
            text = content.decode("utf-8", errors="ignore")
            df = parse_fred_dexchus_csv(text, start=start, end=end)
            return ProviderResponse(
                data=df,
                raw=text,
                status_code=status,
                metadata={
                    "endpoint": "DEXCHUS",
                    "count": len(df),
                    "failover_from": errors if errors else None,
                },
            )
        except Exception as exc:
            errors.append(f"FRED DEXCHUS failed: {exc}")
            return ProviderResponse(error="; ".join(errors))


__all__ = [
    "AKSHARE_BOND_YIELD_BINDING",
    "AKSHARE_FX_BINDING",
    "AKSHARE_INDEX_VALUATION_BINDING",
    "FRED_DEXCHUS_URL",
    "FRED_FX_BINDING",
    "MacroFreeProvider",
    "expand_monthly_valuation_to_daily",
    "normalize_usdcny_frame",
    "parse_bond_zh_us_rate",
    "parse_fred_dexchus_csv",
    "select_pe_ttm_column",
]
