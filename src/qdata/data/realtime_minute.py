"""分钟线实时获取 — 纯转发，不做缓存

调用方式:
    from qdata.data.realtime_minute import MinuteFetcher
    fetcher = MinuteFetcher()
    df = fetcher.fetch("000001.SZ", date="2026-07-07", freq="5min")
    df = fetcher.fetch_em("000001.SZ", start="2026-07-01", end="2026-07-07", freq="5min")

TX 源（腾讯，默认）: 实时/近1日，不需要 start/end
EM 源（东方财富）: 历史多日，需要 start/end
"""

from __future__ import annotations

from typing import Literal

import akshare as ak
import pandas as pd

_FREQ_MAP = {"1min": "1", "5min": "5", "15min": "15", "30min": "30", "60min": "60"}


class MinuteFetcher:
    """分钟线实时获取器 — 纯转发，无缓存"""

    def fetch(
        self,
        symbol: str,
        date: str,
        freq: Literal["1min", "5min", "15min", "30min", "60min"] = "5min",
    ) -> pd.DataFrame:
        """腾讯源实时分钟线（近1日）

        Returns:
            DataFrame: DatetimeIndex, cols=[open, close, high, low, volume, amount]
        """
        from ..core.market_rules import market_prefix

        code = _normalize(symbol)
        prefix = market_prefix(symbol)
        period = _FREQ_MAP.get(freq, "5")
        try:
            df = ak.stock_zh_a_minute(
                symbol=f"{prefix}{code}", period=period, adjust=""
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "day": "date",
                "open": "open",
                "close": "close",
                "high": "high",
                "low": "low",
                "volume": "volume",
                "amount": "amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date").sort_index()
            df.index = pd.DatetimeIndex(df.index)
            if date:
                df = df[df.index.date == pd.Timestamp(date).date()]
            return df
        except Exception:
            return pd.DataFrame()

    def fetch_em(
        self,
        symbol: str,
        start: str | None = None,
        end: str | None = None,
        freq: Literal["1min", "5min", "15min", "30min", "60min"] = "5min",
    ) -> pd.DataFrame:
        """东方财富源历史多日分钟线

        Returns:
            DataFrame: DatetimeIndex, cols=[open, close, high, low, volume, amount, symbol]
        """
        code = _normalize(symbol)
        if not code.isdigit() or len(code) != 6:
            return pd.DataFrame()
        period = _FREQ_MAP.get(freq, "5")
        sd = start or "20200101"
        ed = end or "20260101"
        try:
            df = ak.stock_zh_a_hist_min_em(
                symbol=code,
                period=period,
                start_date=sd,
                end_date=ed,
                adjust="",
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "时间": "date",
                "开盘": "open",
                "收盘": "close",
                "最高": "high",
                "最低": "low",
                "成交量": "volume",
                "成交额": "amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date").sort_index()
            df.index = pd.DatetimeIndex(df.index)
            df = df.apply(pd.to_numeric, errors="coerce")
            if "volume" in df.columns:
                df["volume"] = df["volume"] * 100  # 手 → 股
            from ..core.market_rules import market_prefix

            df["symbol"] = f"{code}.{market_prefix(symbol, uppercase=True)}"
            return df
        except Exception:
            return pd.DataFrame()


def _normalize(symbol: str) -> str:
    s = str(symbol).strip()
    for suffix in (".SZ", ".SH", ".XSHE", ".XSHG", ".BJ"):
        if suffix in s:
            s = s[: s.index(suffix)]
    return s
