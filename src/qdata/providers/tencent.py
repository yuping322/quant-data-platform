"""Tencent Finance (qt.gtimg.cn / web.ifzq.gtimg.cn) free quote & daily kline provider.

Zero-SDK, no-token provider serving:
- ``stock_daily`` (supplement, priority=25): unadjusted daily OHLCV bars via ifzq kline.
- ``stock_valuation`` (supplement, priority=25): live market cap, PE/PB, shares via qt.gtimg.cn.
"""
from __future__ import annotations

import json
import math
from collections.abc import Callable, Sequence
from datetime import date
from typing import Any

import pandas as pd
import requests  # type: ignore[import-untyped]

from ._free_utils import (
    DEFAULT_USER_AGENT,
    estimate_kline_limit,
    is_valid_secucode,
    normalize_cn_symbol,
    normalize_iso_date,
    resolve_instruments,
)
from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

TENCENT_QT_URL = "https://qt.gtimg.cn/q={code}"
TENCENT_KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"

TENCENT_DAILY_BINDING = ProviderBinding(
    source_id="tencent.quote.stock_daily",
    provider_family="tencent",
    upstream="tencent",
    endpoint="ifzq_kline",
    dataset="stock_daily",
    role="supplement",
    priority=25,
    supported_markets=("CN",),
)

TENCENT_VALUATION_BINDING = ProviderBinding(
    source_id="tencent.quote.stock_valuation",
    provider_family="tencent",
    upstream="tencent",
    endpoint="qt_gtimg",
    dataset="stock_valuation",
    role="supplement",
    priority=25,
    supported_markets=("CN",),
)

TENCENT_ETF_HIST_BINDING = ProviderBinding(
    source_id="tencent.quote.etf_hist",
    provider_family="tencent",
    upstream="tencent",
    endpoint="ifzq_kline",
    dataset="etf_hist",
    role="authoritative",
    priority=15,
    supported_markets=("CN",),
)

TENCENT_INDEX_DAILY_BINDING = ProviderBinding(
    source_id="tencent.quote.index_daily",
    provider_family="tencent",
    upstream="tencent",
    endpoint="ifzq_kline",
    dataset="index_daily",
    role="supplement",
    priority=25,
    supported_markets=("CN",),
)


def to_tencent_symbol(symbol: str) -> tuple[str, str]:
    """Return ``(canonical_ts_code, tencent_code)`` using canonical ``market_prefix`` SSoT."""
    _, ts_code, prefixed = normalize_cn_symbol(symbol)
    return ts_code, prefixed


def _safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool) or val in ("", "-", "--"):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def parse_tencent_qt_payload(
    text: str, symbol: str, as_of: date | None = None
) -> dict[str, Any] | None:
    """Parse ``v_sh600546="1~山煤国际~600546~11.22~..."`` into a ``stock_valuation`` row.

    Requires an explicit quote timestamp in ``parts[30]`` (never stamps ``as_of`` onto a live
    quote to prevent look-ahead leakage into historical partitions).
    """
    del as_of  # Kept for signature compatibility; never fabricate live quote dates.
    if '"' not in text:
        return None
    parts = text.split('"')[1].split("~")
    if len(parts) < 47:
        return None
    price = _safe_float(parts[3])
    if price is None or price <= 0.0:
        return None

    raw_ts = parts[30].strip() if len(parts) > 30 else ""
    if len(raw_ts) < 8 or not raw_ts[:8].isdigit():
        return None
    try:
        obs_date = date(int(raw_ts[:4]), int(raw_ts[4:6]), int(raw_ts[6:8]))
    except ValueError:
        return None

    # Field 44 = circulating market cap (亿元), Field 45 = total market cap (亿元)
    circ_mcap_yi = _safe_float(parts[44])
    total_mcap_yi = _safe_float(parts[45])
    market_cap = round(total_mcap_yi * 1e8, 2) if total_mcap_yi and total_mcap_yi > 0 else None
    circ_market_cap = round(circ_mcap_yi * 1e8, 2) if circ_mcap_yi and circ_mcap_yi > 0 else None

    total_shares = round(market_cap / price, 2) if market_cap else None
    circ_shares = round(circ_market_cap / price, 2) if circ_market_cap else None

    pe_ttm = _safe_float(parts[39])
    pe_static = _safe_float(parts[52]) if len(parts) > 52 else None
    pb_ratio = _safe_float(parts[46])
    turnover_pct = _safe_float(parts[38])
    turnover_ratio = round(turnover_pct / 100.0, 6) if turnover_pct is not None else None

    canonical, _ = to_tencent_symbol(symbol)
    return {
        "symbol": canonical,
        "date": obs_date,
        "pub_date": obs_date,
        "pe_ratio": pe_static,
        "pe_ttm": pe_ttm,
        "pb_ratio": pb_ratio,
        "market_cap": market_cap,
        "circulating_market_cap": circ_market_cap,
        "total_shares": total_shares,
        "circulating_shares": circ_shares,
        "turnover_ratio": turnover_ratio,
        "_source": TENCENT_VALUATION_BINDING.source_id,
    }


def parse_tencent_kline_payload(
    payload: dict[str, Any],
    symbol: str,
    tc_code: str,
) -> list[dict[str, Any]]:
    """Parse ``web.ifzq.gtimg.cn`` unadjusted ``day`` kline JSON into ``stock_daily`` rows.

    Never falls back to ``qfqday`` while labeling rows ``adjust="none"``.
    """
    node = (payload.get("data") or {}).get(tc_code) if isinstance(payload, dict) else None
    if not isinstance(node, dict):
        return []
    bars = node.get("day") or []
    if not isinstance(bars, list):
        return []
    canonical, _ = to_tencent_symbol(symbol)
    rows: list[dict[str, Any]] = []
    for bar in bars:
        if not isinstance(bar, (list, tuple)) or len(bar) < 6:
            continue
        day_str = str(bar[0])[:10]
        try:
            d = date.fromisoformat(day_str)
        except ValueError:
            continue
        o = _safe_float(bar[1])
        c = _safe_float(bar[2])
        h = _safe_float(bar[3])
        lo = _safe_float(bar[4])
        vol_lots = _safe_float(bar[5])
        if None in (o, c, h, lo):
            continue
        assert o is not None and c is not None and h is not None and lo is not None
        volume_shares = round(vol_lots * 100.0, 2) if vol_lots is not None else None
        # Leave pre_close/change/change_pct/amplitude None on unadjusted bars to avoid
        # fabricating crashes on split/ex-dividend dates.
        rows.append(
            {
                "symbol": canonical,
                "date": d,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "pre_close": None,
                "change": None,
                "change_pct": None,
                "amplitude": None,
                "volume": volume_shares,
                "adjust": "none",
                "_source": TENCENT_DAILY_BINDING.source_id,
            }
        )
    return rows



def _iter_year_chunks(start_s: str, end_s: str, *, years_per_chunk: int = 2) -> list[tuple[str, str]]:
    """Split a long YYYY-MM-DD date span into multi-year chunks for Tencent ifzq kline."""
    if not start_s or not end_s:
        return [(start_s, end_s)]
    try:
        s_d = date.fromisoformat(start_s[:10])
        e_d = date.fromisoformat(end_s[:10])
    except ValueError:
        return [(start_s, end_s)]
    if s_d > e_d:
        return []
    chunks: list[tuple[str, str]] = []
    cur_y = s_d.year
    while cur_y <= e_d.year:
        c_start = s_d if cur_y == s_d.year else date(cur_y, 1, 1)
        c_end_y = min(cur_y + years_per_chunk - 1, e_d.year)
        c_end = e_d if c_end_y == e_d.year else date(c_end_y, 12, 31)
        chunks.append((c_start.isoformat(), c_end.isoformat()))
        cur_y = c_end_y + 1
    return chunks


def parse_tencent_kline_bars(
    payload: dict[str, Any],
    tc_code: str,
    *,
    adjust: str = "none",
) -> list[dict[str, Any]]:
    """Parse ``day``/``qfqday``/``hfqday`` bars from Tencent ifzq JSON."""
    node = (payload.get("data") or {}).get(tc_code) if isinstance(payload, dict) else None
    if not isinstance(node, dict):
        return []
    key = {"none": "day", "": "day", "qfq": "qfqday", "hfq": "hfqday"}.get(adjust, "day")
    bars = node.get(key)
    if not isinstance(bars, list):
        return []
    out: list[dict[str, Any]] = []
    for bar in bars:
        if not isinstance(bar, (list, tuple)) or len(bar) < 6:
            continue
        try:
            d = date.fromisoformat(str(bar[0])[:10])
        except ValueError:
            continue
        o = _safe_float(bar[1])
        c = _safe_float(bar[2])
        h = _safe_float(bar[3])
        lo = _safe_float(bar[4])
        vol_lots = _safe_float(bar[5])
        if None in (o, c, h, lo):
            continue
        assert o is not None and c is not None and h is not None and lo is not None
        vol_shares = round(vol_lots * 100.0, 2) if vol_lots is not None else None
        out.append(
            {
                "date": d,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "volume": vol_shares,
                "amount": None,  # OHLCV does not include traded turnover
            }
        )
    return out


class TencentQuoteProvider(Provider):
    """Free Tencent Finance provider for ``stock_daily`` and ``stock_valuation``."""

    def __init__(
        self,
        *,
        timeout: float = 10.0,
        user_agent: str = DEFAULT_USER_AGENT,
        default_instruments: Sequence[str] = (),
        http_get: Callable[[str, dict[str, Any] | None], tuple[int, bytes]] | None = None,
    ) -> None:
        self.timeout = timeout
        self.user_agent = user_agent
        self.default_instruments = tuple(default_instruments)
        self._http_get = http_get

    def _get(self, url: str, params: dict[str, Any] | None = None) -> tuple[int, bytes]:
        if self._http_get is not None:
            return self._http_get(url, params)
        resp = requests.get(
            url,
            params=params,
            headers={"User-Agent": self.user_agent},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.status_code, resp.content

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return (
            TENCENT_DAILY_BINDING,
            TENCENT_VALUATION_BINDING,
            TENCENT_ETF_HIST_BINDING,
            TENCENT_INDEX_DAILY_BINDING,
        )

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        instruments = resolve_instruments(
            request.instruments, request.parameters, self.default_instruments
        )
        if not instruments:
            return ProviderResponse(
                data=pd.DataFrame(),
                error="TencentQuoteProvider requires at least one instrument symbol",
            )
        if request.dataset == "stock_valuation":
            return self._fetch_valuation(request, instruments)
        if request.dataset == "stock_daily":
            return self._fetch_daily(request, instruments)
        if request.dataset == "etf_hist":
            return self._fetch_etf_or_index(request, instruments, is_index=False)
        if request.dataset == "index_daily":
            return self._fetch_etf_or_index(request, instruments, is_index=True)
        return ProviderResponse(
            error=f"Unsupported dataset for TencentQuoteProvider: {request.dataset}"
        )

    def _fetch_valuation(
        self, request: ProviderRequest, instruments: tuple[str, ...]
    ) -> ProviderResponse:
        rows: list[dict[str, Any]] = []
        raw_chunks: list[str] = []
        failed: dict[str, str] = {}
        last_status: int | None = None
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)
        for sym in instruments:
            ts_code, tc_code = to_tencent_symbol(sym)
            if not is_valid_secucode(ts_code):
                failed[sym] = f"Invalid Tencent symbol: {sym!r}"
                continue
            try:
                status, content = self._get(TENCENT_QT_URL.format(code=tc_code), None)
                last_status = status
                text = content.decode("gbk", errors="ignore")
                raw_chunks.append(text)
                row = parse_tencent_qt_payload(text, sym)
                if row is not None:
                    d_str = row["date"].isoformat()
                    if start_s and d_str < start_s:
                        continue
                    if end_s and d_str > end_s:
                        continue
                    rows.append(row)
            except Exception as exc:
                failed[sym] = str(exc)
        meta: dict[str, Any] = {"endpoint": "qt_gtimg", "count": len(rows)}
        if failed:
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"tencent qt failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=pd.DataFrame(rows),
            raw="\n".join(raw_chunks),
            status_code=last_status or 200,
            metadata=meta,
        )

    def _fetch_daily(
        self, request: ProviderRequest, instruments: tuple[str, ...]
    ) -> ProviderResponse:
        rows: list[dict[str, Any]] = []
        raw_chunks: list[bytes] = []
        failed: dict[str, str] = {}
        last_status: int | None = None
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)
        limit = estimate_kline_limit(
            request.start,
            request.end,
            request.parameters.get("limit"),
            from_today=False,
        )
        for sym in instruments:
            ts_code, tc_code = to_tencent_symbol(sym)
            if not is_valid_secucode(ts_code):
                failed[sym] = f"Invalid Tencent symbol: {sym!r}"
                continue
            # Empty 6th argument requests unadjusted bars (not "none").
            param = f"{tc_code},day,{start_s},{end_s},{limit},"
            try:
                status, content = self._get(TENCENT_KLINE_URL, {"param": param})
                last_status = status
                raw_chunks.append(content)
                payload = json.loads(content.decode("utf-8", errors="ignore"))
                parsed = parse_tencent_kline_payload(payload, sym, tc_code)
                for r in parsed:
                    d_str = r["date"].isoformat()
                    if start_s and d_str < start_s:
                        continue
                    if end_s and d_str > end_s:
                        continue
                    rows.append(r)
            except Exception as exc:
                failed[sym] = str(exc)
        meta: dict[str, Any] = {"endpoint": "ifzq_kline", "count": len(rows)}
        if failed:
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"tencent kline failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        df = pd.DataFrame(rows)
        if not df.empty:
            for col in (
                "open", "high", "low", "close", "pre_close",
                "change", "change_pct", "amplitude", "volume",
            ):
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=df,
            raw=b"\n".join(raw_chunks),
            status_code=last_status or 200,
            metadata=meta,
        )


    def _fetch_etf_or_index(
        self,
        request: ProviderRequest,
        instruments: tuple[str, ...],
        *,
        is_index: bool,
    ) -> ProviderResponse:
        rows: list[dict[str, Any]] = []
        failed: dict[str, str] = {}
        last_status: int | None = None
        start_s = normalize_iso_date(request.start)
        end_s = normalize_iso_date(request.end)
        limit = int(request.parameters.get("limit", 640))
        adjust = str(request.parameters.get("adjust", "none" if is_index else "raw_with_adj_factor")).lower()
        chunks = _iter_year_chunks(start_s, end_s, years_per_chunk=2)
        id_col = "index_code" if is_index else "etf_code"
        source_id = (
            TENCENT_INDEX_DAILY_BINDING.source_id if is_index else TENCENT_ETF_HIST_BINDING.source_id
        )

        for sym in instruments:
            canonical, tc_code = to_tencent_symbol(sym)
            if not is_valid_secucode(canonical):
                failed[sym] = f"Invalid Tencent symbol: {sym!r}"
                continue
            by_date: dict[date, dict[str, Any]] = {}
            hfq_close_by_date: dict[date, float] = {}
            for c_start, c_end in chunks:
                try:
                    raw_adj = "" if adjust in ("none", "raw_with_adj_factor") else adjust
                    param = f"{tc_code},day,{c_start},{c_end},{limit},{raw_adj}"
                    status, content = self._get(TENCENT_KLINE_URL, {"param": param})
                    last_status = status
                    payload = json.loads(content.decode("utf-8", errors="ignore"))
                    parse_mode = "none" if raw_adj == "" else raw_adj
                    for r in parse_tencent_kline_bars(payload, tc_code, adjust=parse_mode):
                        by_date[r["date"]] = r
                    if not is_index and adjust == "raw_with_adj_factor":
                        param_hfq = f"{tc_code},day,{c_start},{c_end},{limit},hfq"
                        _, hfq_content = self._get(TENCENT_KLINE_URL, {"param": param_hfq})
                        hfq_payload = json.loads(hfq_content.decode("utf-8", errors="ignore"))
                        for hr in parse_tencent_kline_bars(hfq_payload, tc_code, adjust="hfq"):
                            hfq_close_by_date[hr["date"]] = hr["close"]
                except Exception as exc:
                    failed[sym] = str(exc)
                    break

            for d in sorted(by_date):
                d_str = d.isoformat()
                if start_s and d_str < start_s:
                    continue
                if end_s and d_str > end_s:
                    continue
                rec = dict(by_date[d])
                rec[id_col] = canonical
                rec["_source"] = source_id
                if not is_index:
                    raw_c = rec["close"]
                    hfq_c = hfq_close_by_date.get(d)
                    if adjust == "raw_with_adj_factor" and hfq_c is not None and raw_c and raw_c > 0:
                        rec["adj_factor"] = round(hfq_c / raw_c, 8)
                    else:
                        rec["adj_factor"] = None
                rows.append(rec)

        meta: dict[str, Any] = {"endpoint": "ifzq_kline", "count": len(rows), "adjust": adjust}
        if failed:
            meta["failed_instruments"] = failed
            if not rows and len(failed) == len(instruments):
                first_sym, first_err = next(iter(failed.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"tencent kline failed for {first_sym}: {first_err}",
                    metadata=meta,
                )
        return ProviderResponse(
            error=f"Partial response: {len(failed)} failed instrument(s)" if failed else None,
            data=pd.DataFrame(rows),
            status_code=last_status or 200,
            metadata=meta,
        )


__all__ = [
    "TENCENT_DAILY_BINDING",
    "TENCENT_ETF_HIST_BINDING",
    "TENCENT_INDEX_DAILY_BINDING",
    "TENCENT_VALUATION_BINDING",
    "TencentQuoteProvider",
    "parse_tencent_kline_bars",
    "parse_tencent_kline_payload",
    "parse_tencent_qt_payload",
    "to_tencent_symbol",
]
