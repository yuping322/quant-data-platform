"""AKShare supplement provider for SSE ETF option daily statistics (option_stats).

Complements ``qdata.providers.macro.MacroFreeProvider`` (which already covers
``bond_yield``, ``index_valuation``, and ``currency_exchange_rate``) without
duplicating those endpoints. Lazy-imports ``akshare`` inside ``fetch()`` to
preserve the read-path zero-provider-SDK invariant.
"""

from __future__ import annotations

import logging
import time
from datetime import date, datetime
from typing import Any

import pandas as pd
import requests

from qdata.time_utils import parse_date_series, shanghai_now

from ._free_utils import normalize_cn_symbol, resolve_instruments
from ._kline import retryable
from .spi import ProviderBinding, ProviderRequest, ProviderResponse

logger = logging.getLogger(__name__)


def _ak() -> Any:
    import akshare as ak

    return ak


def _to_yyyymmdd(val: date | datetime | str | None, default: str) -> str:
    if val is None:
        return default
    if isinstance(val, (datetime, date)):
        return val.strftime("%Y%m%d")
    return str(val).replace("-", "")[:8]


def _read_sse(ak: Any, day: str) -> pd.DataFrame:
    """Retry transport failures only. Never resubmit a rate limit or a rejected request."""
    for attempt in range(3):
        try:
            return ak.option_daily_stats_sse(date=day)
        except requests.RequestException as exc:
            response = exc.response
            if (
                attempt == 2
                or not retryable(exc)
                or (
                    response is not None and (response.status_code < 500 or "Retry-After" in response.headers)
                )
            ):
                raise
            time.sleep(2**attempt)
    raise RuntimeError("SSE transport retry budget exhausted")


def _reason(exc: Exception) -> str:
    if isinstance(exc, requests.RequestException):
        if exc.response is not None:
            return f"http_{exc.response.status_code}"
        if isinstance(exc, requests.Timeout):
            return "timeout"
        if isinstance(exc, requests.ConnectionError):
            return "connection"
    if isinstance(exc, ValueError) and str(exc) in {"SSE_date", "SSE_volume", "SSE_identity"}:
        return str(exc)
    if isinstance(exc, (ValueError, KeyError, AttributeError)):
        return "format"
    return "sdk"


class AkShareOptionStatsProvider:
    """Supplement provider for SSE ETF option daily volume & PCR statistics."""

    _BINDINGS: tuple[ProviderBinding, ...] = (
        ProviderBinding(
            source_id="akshare.option.option_stats",
            provider_family="akshare",
            upstream="sse",
            endpoint="option_daily_stats_sse",
            dataset="option_stats",
            role="supplement",
            priority=20,
            supported_markets=("CN",),
            supported_fields=(
                "date",
                "underlying_code",
                "underlying_name",
                "contract_count",
                "total_amount",
                "total_volume",
                "call_volume",
                "put_volume",
                "pcr_volume",
                "open_interest",
            ),
        ),
    )

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        return self._BINDINGS

    @staticmethod
    def _normalize_day(raw: pd.DataFrame, trade_date: str) -> pd.DataFrame:
        if "交易日" in raw and not parse_date_series(raw["交易日"]).eq(pd.Timestamp(trade_date)).all():
            raise ValueError("SSE_date")
        rename_map = {
            "合约标的代码": "underlying_code",
            "合约标的名称": "underlying_name",
            "合约数量": "contract_count",
            "总成交额": "total_amount",
            "总成交量": "total_volume",
            "认购成交量": "call_volume",
            "认沽成交量": "put_volume",
            "认沽/认购": "pcr_volume",
            "未平仓合约总数": "open_interest",
        }
        cols = [c for c in rename_map if c in raw.columns]
        out = raw[cols].rename(columns=rename_map).copy()
        out["date"] = f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:8]}"
        for c in out.columns:
            if c not in {"date", "underlying_code", "underlying_name"}:
                out[c] = pd.to_numeric(out[c], errors="coerce")
        if "underlying_code" in out.columns:
            out["underlying_code"] = out["underlying_code"].map(
                lambda v: None if v is None or pd.isna(v) or not str(v).strip() else str(v).strip()
            )
        if "underlying_code" in out and out.underlying_code.duplicated().any():
            raise ValueError("SSE_identity")
        volumes = ["call_volume", "put_volume", "total_volume"]
        if set(volumes) <= set(out) and (
            not out[volumes].ge(0).all().all()
            or not out[volumes].mod(1).eq(0).all().all()
            or not (out.call_volume + out.put_volume).eq(out.total_volume).all()
        ):
            raise ValueError("SSE_volume")
        out["_source"] = "akshare.option_daily_stats_sse"
        return out.reset_index(drop=True)

    @staticmethod
    def _resolve_dates(request: ProviderRequest) -> list[str]:
        today_str = shanghai_now().strftime("%Y%m%d")
        start_s = _to_yyyymmdd(request.start, "") if request.start is not None else ""
        end_s = _to_yyyymmdd(request.end, "") if request.end is not None else ""
        if start_s and end_s and start_s < end_s:
            return [ts.strftime("%Y%m%d") for ts in pd.bdate_range(start_s, end_s)]
        return [end_s or start_s or today_str]

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        if request.dataset != "option_stats":
            return ProviderResponse(error=f"Unsupported dataset: {request.dataset}")
        trade_dates = self._resolve_dates(request)
        frames: list[pd.DataFrame] = []
        failed_dates: dict[str, str] = {}
        try:
            ak = _ak()
        except Exception as exc:
            return ProviderResponse(
                error=f"{type(exc).__name__}: {exc}",
                metadata={"dataset": "option_stats", "provider": "akshare_option_stats"},
            )
        for trade_date in trade_dates:
            try:
                raw = _read_sse(ak, trade_date)
                if raw is not None and not raw.empty:
                    if request.parameters.get("require_trade_date") and "交易日" not in raw:
                        raise ValueError("SSE_date")
                    frames.append(self._normalize_day(raw, trade_date))
            except Exception as exc:
                logger.warning("option_daily_stats_sse failed for %s: %s", trade_date, _reason(exc))
                failed_dates[trade_date] = _reason(exc)
        meta: dict[str, Any] = {
            "dataset": "option_stats",
            "provider": "akshare_option_stats",
            "dates_requested": len(trade_dates),
        }
        if failed_dates:
            meta["failed_dates"] = failed_dates
        if not frames:
            if failed_dates:
                first_date, first_err = next(iter(failed_dates.items()))
                return ProviderResponse(
                    data=pd.DataFrame(),
                    error=f"option_stats failed for {first_date}: {first_err}",
                    metadata={**meta, "rows": 0},
                )
            return ProviderResponse(data=pd.DataFrame(), metadata={**meta, "rows": 0})
        out = pd.concat(frames, ignore_index=True)
        instruments = resolve_instruments(request.instruments, request.parameters, ())
        if instruments:
            if "underlying_code" not in out:
                return ProviderResponse(error="Missing option underlying_code", metadata=meta)
            codes = {normalize_cn_symbol(sym)[1] for sym in instruments}
            actual = out.underlying_code.map(lambda sym: normalize_cn_symbol(sym)[1])
            out = out.loc[actual.isin(codes)].reset_index(drop=True)
        meta["rows"] = len(out)
        error = f"Partial option response: {len(failed_dates)} failed date(s)" if failed_dates else None
        return ProviderResponse(data=out, metadata=meta, error=error)


def register_akshare_option_stats_provider(registry: Any) -> tuple[ProviderBinding, ...]:
    """Register AkShareOptionStatsProvider on a ProviderRegistry instance."""
    prov = AkShareOptionStatsProvider()
    bindings = prov.capabilities()
    for binding in bindings:
        registry.register(binding.source_id, prov)
    return bindings


__all__ = [
    "AkShareOptionStatsProvider",
    "register_akshare_option_stats_provider",
]
