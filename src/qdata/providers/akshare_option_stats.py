"""AKShare supplement provider for SSE ETF option daily statistics (option_stats).

Complements ``qdata.providers.macro.MacroFreeProvider`` (which already covers
``bond_yield``, ``index_valuation``, and ``currency_exchange_rate``) without
duplicating those endpoints. Lazy-imports ``akshare`` inside ``fetch()`` to
preserve the read-path zero-provider-SDK invariant.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pandas as pd

from .spi import ProviderBinding, ProviderRequest, ProviderResponse


def _ak() -> Any:
    import akshare as ak

    return ak


def _to_yyyymmdd(val: date | datetime | str | None, default: str) -> str:
    if val is None:
        return default
    if isinstance(val, (datetime, date)):
        return val.strftime("%Y%m%d")
    return str(val).replace("-", "")[:8]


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

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        if request.dataset != "option_stats":
            return ProviderResponse(error=f"Unsupported dataset: {request.dataset}")
        try:
            trade_date = _to_yyyymmdd(
                request.end or request.start,
                datetime.now().strftime("%Y%m%d"),
            )
            raw = _ak().option_daily_stats_sse(date=trade_date)
            if raw is None or raw.empty:
                return ProviderResponse(
                    data=pd.DataFrame(),
                    metadata={"dataset": "option_stats", "rows": 0},
                )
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
                out["underlying_code"] = out["underlying_code"].astype(str).str.strip()
            out["_source"] = "akshare.option_daily_stats_sse"
            out = out.reset_index(drop=True)
            return ProviderResponse(
                data=out,
                metadata={
                    "dataset": "option_stats",
                    "rows": len(out),
                    "provider": "akshare_option_stats",
                },
            )
        except Exception as exc:
            return ProviderResponse(
                error=f"{type(exc).__name__}: {exc}",
                metadata={"dataset": "option_stats", "provider": "akshare_option_stats"},
            )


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
