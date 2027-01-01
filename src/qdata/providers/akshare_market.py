"""Optional AkShare market data. Import the SDK only during a fetch."""

from __future__ import annotations

import inspect
import time

import pandas as pd
import requests

from ._free_utils import normalize_cn_symbol, normalize_iso_date, resolve_instruments
from ._kline import KlineCooldown, retryable
from .spi import ProviderBinding, ProviderRequest, ProviderResponse


class AkShareMarketProvider:
    def __init__(self, *, cooldown: KlineCooldown | None = None):
        self.cooldown = cooldown or KlineCooldown()

    def capabilities(self) -> tuple[ProviderBinding, ...]:
        from .registry import default_bindings

        return tuple(
            b
            for b in default_bindings()
            if b.source_id
            in (
                "akshare.eastmoney.stock_zh_a_hist",
                "akshare.sse.tool_trade_date_hist_sina",
            )
        )

    def fetch(self, request: ProviderRequest) -> ProviderResponse:
        start = normalize_iso_date(request.start)
        end = normalize_iso_date(request.end)
        if not start or not end or start > end:
            return ProviderResponse(error="A valid date range is required")
        try:
            import akshare as ak

            if request.dataset == "trading_calendar":
                # This verification source lists open dates only.
                calendar = getattr(ak, "calendar_trade_date_hist_sina", None) or ak.tool_trade_date_hist_sina
                days = pd.to_datetime(calendar()["trade_date"]).dt.strftime("%Y-%m-%d")
                frame = pd.DataFrame(
                    {"date": days[days.between(start, end)], "is_trading_day": True, "fetch_date": end}
                )
                return ProviderResponse(data=frame)
            if request.dataset != "stock_daily":
                return ProviderResponse(error="Unsupported AkShare market dataset")
            symbols = resolve_instruments(request.instruments, request.parameters, ())
            if not symbols:
                return ProviderResponse(error="stock_zh_a_hist requires instruments")
            prices = getattr(ak, "stock_zh_a_hist_em", None) or ak.stock_zh_a_hist
            # Older SDKs have no default timeout. Newer ones own the HTTP client.
            options = {"timeout": 15.0} if "timeout" in inspect.signature(prices).parameters else {}
            frames = []
            for symbol in symbols:
                code, full, _ = normalize_cn_symbol(symbol)
                self.cooldown.acquire()
                for attempt in range(3):
                    try:
                        raw = prices(
                            **options,
                            symbol=code,
                            period="daily",
                            adjust="",
                            start_date=start.replace("-", ""),
                            end_date=end.replace("-", ""),
                        )
                        break
                    except requests.RequestException as exc:
                        if self.cooldown.rejected(exc, "sdk"):
                            if attempt < 2 and self.cooldown.wait_once():
                                self.cooldown.acquire()
                                continue
                            return ProviderResponse(
                                error="EastMoney price request rejected",
                                metadata={"rate_limited": self.cooldown.reason == "rate_limited"},
                            )
                        if not retryable(exc) or attempt == 2:
                            raise
                        time.sleep(2**attempt)
                if raw.empty:
                    continue
                if "股票代码" in raw and not raw["股票代码"].astype(str).str.zfill(6).eq(code).all():
                    raise ValueError("stock_zh_a_hist returned an unexpected security")
                frame = pd.DataFrame(
                    {
                        "date": pd.to_datetime(raw["日期"]).dt.strftime("%Y-%m-%d"),
                        "symbol": full,
                        "adjust": "none",
                    }
                )
                for source, target in (
                    ("开盘", "open"),
                    ("最高", "high"),
                    ("最低", "low"),
                    ("收盘", "close"),
                    ("成交额", "amount"),
                    ("涨跌额", "change"),
                    ("涨跌幅", "change_pct"),
                    ("振幅", "amplitude"),
                ):
                    if source in raw:
                        frame[target] = pd.to_numeric(raw[source], errors="raise")
                frame["volume"] = pd.to_numeric(raw["成交量"], errors="raise") * 100
                if "换手率" in raw:
                    frame["turnover_rate"] = pd.to_numeric(raw["换手率"], errors="raise") / 100
                frames.append(frame[frame.date.between(start, end)])
            return ProviderResponse(data=pd.concat(frames, ignore_index=True) if frames else pd.DataFrame())
        except ImportError:
            return ProviderResponse(error="Install quant-data-platform[akshare] for AkShare market data")
        except Exception as exc:
            return ProviderResponse(error=f"AkShare market data failed: {exc}")
