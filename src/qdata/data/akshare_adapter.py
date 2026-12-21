"""AKShare 数据源实现

基于 AKShare 开源库的数据源适配器，
对接东方财富、新浪、同花顺、巨潮资讯等多数据源。
"""

from __future__ import annotations

import logging
import socket
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FutureTimeoutError
from contextlib import contextmanager
from datetime import datetime

import akshare as ak

from .normalize import OutputNormalizer

# Monkey-patch: AKShare's stock_research_report_em crashes with KeyError: 'infoCode'
# for stocks without research reports (empty DataFrame has no 'infoCode' column).
_orig_stock_research_report_em = ak.stock_research_report_em


def _safe_stock_research_report_em(symbol: str = "000001") -> pd.DataFrame:
    try:
        return _orig_stock_research_report_em(symbol=symbol)
    except (KeyError, IndexError) as _e:
        if "infoCode" in str(_e) or "index" in str(_e).lower():
            return pd.DataFrame()
        raise


ak.stock_research_report_em = _safe_stock_research_report_em


import pandas as pd

from ..core.field_mapping import VOLUME_ALIASES, get_optional_columns, require_columns
from ..core.utils import normalize_chinese_date
from ._error import (
    _MUST_RERAISE,
    RETRYABLE_EXCEPTIONS,
    call_akshare_in_subprocess,
    call_with_timeout,
    log_api_error,
)
from ._registry import SourceBinding, SourceSpec
from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    ESGMixin,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)
from .router import ErrorType, classify_error
from .utils import bypass_proxy

logger = logging.getLogger(__name__)

# ── Socket-level timeout for akshare EM API calls ─────────────────────
# AKShare's stock_*_sheet_by_report_em functions call requests.get() without
# timeouts on inner paged data requests. Under concurrent load this causes
# HTTP hangs. We use a socket timeout wrapper instead of monkey-patching
# requests.get globally (which breaks other akshare APIs like stock_zh_a_spot).

_NETWORK_TIMEOUT = 30


def _normalize_hk_symbol(symbol: str | None) -> str | None:
    """归一化港股代码为 "00700.HK" 格式"""
    if symbol is None:
        return None
    s = str(symbol).strip().upper().replace(".HK", "")
    if not s.isdigit() or len(s) > 5:
        return None
    return f"{s.lstrip('0').zfill(5)}.HK"


@contextmanager
def _network_timeout(seconds: float = _NETWORK_TIMEOUT):
    old = socket.getdefaulttimeout()
    socket.setdefaulttimeout(seconds)
    try:
        yield
    finally:
        socket.setdefaulttimeout(old)


class AKShareDataSource(AbstractDataSource, ESGMixin):
    """AKShare 数据源实现

    多数据源策略：
    - 股票日线：东方财富 API（stock_zh_a_hist）
    - 分时数据：腾讯 API
    - 行业数据：同花顺
    - 股票信息：巨潮资讯
    - 行情快照：新浪 API

    数据源字段说明：
    - 东方财富API返回: volume(手), amount(元) - 完整数据
    - 腾讯API返回: "amount"列实际是volume(手)，需重映射为volume，amount通过 volume×100×close 推算

    内部备用方法通过 _BACKUP_METHODS 定义，供 router 层自动发现和尝试。
    """

    _BACKUP_METHODS = {
        "get_stock_daily": ["get_stock_daily_sina", "get_stock_daily_tx"],
        "get_market_spot": ["get_market_spot_em"],
        "get_index_daily": ["get_index_daily_tx"],
        "get_index_components": [
            "get_index_components_sina",
            "get_index_components_csindex",
        ],
        "get_industry_daily": ["get_industry_daily_em"],
        "get_industry_list": ["get_industry_list_em"],
        "get_dragon_tiger_list": ["get_dragon_tiger_list_sina"],
        "get_restricted_release": ["get_restricted_release_sina"],
        "get_etf_list": ["get_etf_list_em"],
        "get_etf_hist": ["get_etf_hist_sina"],
        "get_name_history": ["get_name_history_sina"],
        "get_concept_list": ["get_concept_list_ths"],
        "get_margin_trading": ["get_margin_trading_detail"],
        "get_top_shareholders": ["get_top_shareholders_top10"],
        "get_top10_float_shareholders": ["get_top10_float_shareholders_top10"],
        "get_stock_info": ["get_stock_info_em"],
        "get_social_financing": ["get_social_financing_shrzgm"],
    }

    def __getattr__(self, name):
        import sys

        mod = sys.modules[__name__]
        fn = getattr(mod, name, None)
        if callable(fn) and not isinstance(fn, type):
            return fn
        raise AttributeError(
            f"'{type(self).__name__}' object has no attribute '{name}'"
        )

    def __init__(self):
        """初始化适配器"""
        self._available = self._check_import()
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0

    @staticmethod
    def _check_import() -> bool:
        try:
            import akshare  # noqa: F401

            return True
        except ImportError:
            return False

    def is_available(self) -> bool:
        if not self._available:
            return False
        now = time.time()
        if (
            self._probe_ok is not None
            and (now - self._probe_last_time) < self._probe_ttl
        ):
            return self._probe_ok
        # L2 探头：尝试多个东财 API 端点
        try:
            import requests

            _urls = [
                (
                    "https://push2ex.eastmoney.com/getStockFenShi",
                    {"pagesize": "1", "page": "1", "code": "000001"},
                ),
                (
                    "https://push2.eastmoney.com/api/qt/clist/get",
                    {"pn": "1", "pz": "1", "fs": "m:0+t:6", "fields": "f2"},
                ),
            ]
            self._probe_ok = False
            for url, params in _urls:
                try:
                    r = requests.get(
                        url,
                        params=params,
                        headers={"User-Agent": "Mozilla/5.0"},
                        timeout=5,
                    )
                    if r.status_code == 200 and "data" in r.json():
                        self._probe_ok = True
                        break
                except Exception as e:
                    logger.debug("akshare probe for %s failed: %s", url, e)
                    continue
        except Exception as e:
            logger.warning("akshare probe fatal: %s", e)
            self._probe_ok = False
        self._probe_last_time = now
        return self._probe_ok

    def _require_available(self):
        """检查数据源是否可用，不可用则抛出异常"""
        if not self._available:
            raise RuntimeError(
                "akshare is not available, please install it: pip install akshare"
            )

    def _estimate_start_date(self, count: int) -> str | None:
        """用实际交易日历估算回溯起始日期，替代 BDay 估算。

        先尝试从 get_trading_calendar 获取交易日历，按 count*2 取起始日期；
        若日历不可用，回退到 pd.offsets.BDay。
        """
        end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
        try:
            cal = self.get_trading_calendar(end_date=end_date)
            if len(cal) > 0:
                target_count = count * 2
                if len(cal) >= target_count:
                    return cal[-target_count].strftime("%Y-%m-%d")
                if len(cal) > 0:
                    return cal[0].strftime("%Y-%m-%d")
        except Exception as e:
            logger.warning("_estimate_start_date: calendar check failed: %s", e)
        start_dt = pd.Timestamp(end_date) - pd.offsets.BDay(count * 2)
        return start_dt.strftime("%Y-%m-%d")

    def _warn_non_trading_day(self, date_str: str) -> None:
        """校验日期是否为交易日，非交易日则记 warning"""
        try:
            dt = pd.Timestamp(date_str)
            cal = self.get_trading_calendar(
                start_date=(dt - pd.Timedelta(days=7)).strftime("%Y-%m-%d"),
                end_date=(dt + pd.Timedelta(days=7)).strftime("%Y-%m-%d"),
            )
            if len(cal) > 0 and dt not in cal:
                # 查找最近的交易日
                nearest = (
                    min(cal, key=lambda d: abs((d - dt).days)) if len(cal) else None
                )
                nearest_str = (
                    nearest.strftime("%Y-%m-%d") if nearest is not None else "unknown"
                )
                logger.warning(
                    f"end_date={date_str} is not a trading day, "
                    f"using nearest trading day data (nearest: {nearest_str})"
                )
        except Exception as e:
            logger.debug(
                "_warn_non_trading_day: calendar check failed for %s: %s", date_str, e
            )

    # ==================== 辅助方法 ====================

    def _to_report_date(self, date) -> str:
        """将任意日期转换为最近季度末日期（如 20250331），用于季度报告类 API。
        如果日期是未来，返回上一个已完成的报告期。"""
        if date is None:
            return None
        if isinstance(date, str):
            date = datetime.strptime(date, "%Y-%m-%d")
        elif not isinstance(date, datetime):
            date = pd.Timestamp(date)

        today = pd.Timestamp.today().normalize()
        date = pd.Timestamp(date).normalize()
        date = min(date, today)

        year = date.year
        month = date.month
        # 返回上一个已完成的报告期
        # 报表截止日：Q1=4/30, Q2=8/31, Q3=10/31, 年报=次年4/30
        if month <= 3:
            return f"{year - 1}0930"
        if month <= 6:
            return f"{year}0331"
        if month <= 9:
            return f"{year}0630"
        return f"{year}0930"

    def _get_market_code(self, symbol: str) -> str:
        """获取市场代码：6/68=sh，8/43/83/87/92/.BJ=bj，其他=sz"""
        from ..core.market_rules import market_prefix

        return market_prefix(symbol)

    def _set_datetime_index(
        self, df: pd.DataFrame, date_col: str = "date"
    ) -> pd.DataFrame:
        """将指定日期列设为 DatetimeIndex"""
        if df is None or df.empty:
            return pd.DataFrame()
        df = df.copy()
        if date_col in df.columns:
            df[date_col] = normalize_chinese_date(df[date_col])
        return super()._set_datetime_index(df, date_col)

    # ==================== 腾讯 API ====================

    def _fetch_tx_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        """通过腾讯 API 获取分时数据"""
        try:
            from ..core.market_rules import market_prefix

            code = self._normalize_symbol(symbol)
            prefix = market_prefix(symbol)
            tx_symbol = f"{prefix}{code}"

            freq_map = {
                "1min": "1",
                "5min": "5",
                "15min": "15",
                "30min": "30",
                "60min": "60",
            }
            period = freq_map.get(freq, "5")

            df = call_akshare_in_subprocess(
                "stock_zh_a_minute", 20.0, symbol=tx_symbol, period=period, adjust=""
            )

            if df is None or df.empty:
                return pd.DataFrame()

            df = df.rename(
                columns={
                    "day": "date",
                    "open": "open",
                    "close": "close",
                    "high": "high",
                    "low": "low",
                    "volume": "volume",
                    "amount": "amount",
                }
            )

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )

            return df.sort_index()
        except Exception as e:
            log_api_error(f"_fetch_tx_minute for {symbol}", e)
            return pd.DataFrame()

    # ==================== 1. 行情数据 ====================

    # ── 内部备用 API 方法 ──────────────────────────────────────

    def _daily_by_em(
        self, symbol: str, start_date: str, end_date: str, adjust: str
    ) -> pd.DataFrame:
        """东方财富 stock_zh_a_hist（5s 超时，超时后快速 fallback）"""
        ak_symbol = self._normalize_symbol(symbol)
        adj = "" if adjust == "none" else adjust
        with ThreadPoolExecutor(max_workers=1) as ex:
            future = ex.submit(
                ak.stock_zh_a_hist,
                symbol=ak_symbol,
                period="daily",
                start_date=start_date or "19900101",
                end_date=end_date or "20500101",
                adjust=adj,
            )
            try:
                df = future.result(timeout=5.0)
            except FutureTimeoutError:
                logger.warning("EM API timeout for %s (>5s)", symbol)
                return pd.DataFrame()
        if df is None or df.empty:
            return pd.DataFrame()
        col_map = {
            "日期": "date",
            "开盘": "open",
            "最高": "high",
            "最低": "low",
            "收盘": "close",
            "成交量": "volume",
            "成交额": "amount",
            "换手率": "turnover_rate",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        df = self._set_datetime_index(df, "date")
        df = self._to_numeric_cols(
            df, ["open", "high", "low", "close", "volume", "amount", "turnover_rate"]
        )
        require_columns(df, "open", "high", "low", "close", "amount")
        vol_col = get_optional_columns(df, list(VOLUME_ALIASES))
        if vol_col is not None and vol_col != "volume":
            df = df.rename(columns={vol_col: "volume"})
        if "volume" in df.columns:
            df["volume"] = df["volume"] * 100
        if "turnover_rate" in df.columns:
            df["turnover_rate"] = df["turnover_rate"] / 100.0
        return df

    def _daily_by_tencent(
        self, symbol: str, start_date: str, end_date: str, adjust: str
    ) -> pd.DataFrame:
        """腾讯 stock_zh_a_hist_tx

        注意：腾讯 API 返回的 "amount" 列实际是成交量（手），不是成交额。
        修复方法：将 "amount" 重映射为 "volume"，然后通过 volume×100×close 推算真实 amount。
        """
        code = self._normalize_symbol(symbol)
        prefix = self._get_market_code(symbol)
        adj_map = {"qfq": "qfq", "hfq": "hfq", "none": ""}
        df = ak.stock_zh_a_hist_tx(
            symbol=f"{prefix}{code}".lower(),
            start_date=start_date or "19900101",
            end_date=end_date or "20500101",
            adjust=adj_map.get(adjust, ""),
        )
        if df is None or df.empty:
            return pd.DataFrame()
        # Tencent API 的 "amount" 实际是成交量（手），映射为 volume
        df = df.rename(
            columns={
                "date": "date",
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "amount": "volume",
            }
        )
        df = self._set_datetime_index(df, "date")
        df = self._to_numeric_cols(df, ["open", "high", "low", "close", "volume"])
        if "volume" in df.columns:
            df["volume"] = df["volume"] * 100
            df["amount"] = (df["volume"] * df["close"]).round(2)
        require_columns(df, "open", "high", "low", "close", "amount")
        return df

    def _daily_by_sina(
        self, symbol: str, start_date: str, end_date: str, adjust: str
    ) -> pd.DataFrame:
        """新浪 stock_zh_a_daily"""
        global _PY_MINI_RACER_BROKEN
        if _PY_MINI_RACER_BROKEN is None:
            _PY_MINI_RACER_BROKEN = _is_py_mini_racer_broken()
        if _PY_MINI_RACER_BROKEN:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        prefix = self._get_market_code(symbol)
        adj = "" if adjust == "none" else adjust
        df = ak.stock_zh_a_daily(
            symbol=f"{prefix}{code}",
            start_date=start_date or "19900101",
            end_date=end_date or "20500101",
            adjust=adj,
        )
        if df is None or df.empty:
            return pd.DataFrame()
        col_map = {
            "date": "date",
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "volume": "volume",
            "amount": "amount",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        df = self._set_datetime_index(df, "date")
        df = self._to_numeric_cols(
            df, ["open", "high", "low", "close", "volume", "amount"]
        )
        return df

    _DAILY_FALLBACKS = [_daily_by_tencent, _daily_by_sina, _daily_by_em]

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取日线行情

        内部 fallback 链（见 _DAILY_FALLBACKS）：腾讯 → 新浪 → 东方财富(_daily_by_em)。
        注意：腾讯/新浪都不返回真实成交额（腾讯用 volume×100×close 估算，
        新浪干脆没有该字段），也不返回换手率；只有东财 _daily_by_em 给的是
        真实成交额 + 换手率。腾讯/新浪排在东财前面是因为东财单次请求限时 5s，
        批量拉取时更容易超时——这是吞吐量和数据精度之间的取舍，不是 bug。
        返回: date, open, high, low, close, volume, amount
        """
        self._require_available()
        if isinstance(symbol, list):
            result = {}
            with ThreadPoolExecutor(
                max_workers=min(len(symbol), 8), thread_name_prefix="ak_stock_daily"
            ) as ex:
                fut_to_sym = {
                    ex.submit(
                        self.get_stock_daily, s, start_date, end_date, count, adjust
                    ): s
                    for s in symbol
                }
                for future in as_completed(fut_to_sym):
                    s = fut_to_sym[future]
                    try:
                        result[s] = future.result()
                    except Exception as e:
                        log_api_error(f"get_stock_daily_batch for {s}", e)
                        result[s] = pd.DataFrame()
            return result

        if count is not None and start_date is None and end_date is None:
            end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
            start_date = self._estimate_start_date(count)

        if end_date is not None:
            self._warn_non_trading_day(end_date)

        sd = self._normalize_date(start_date) if start_date else None
        ed = self._normalize_date(end_date) if end_date else None

        for fallback in self._DAILY_FALLBACKS:
            try:
                df = fallback(self, symbol, sd, ed, adjust)
                if df is not None and not df.empty:
                    if start_date:
                        df = df[df.index >= pd.Timestamp(start_date)]
                    if end_date:
                        df = df[df.index <= pd.Timestamp(end_date)]
                    if count is not None and not df.empty:
                        df = df.tail(count)
                    return df.sort_index()
            except Exception as e:
                fn = fallback.__name__
                err = classify_error(e)
                if err is ErrorType.RETRYABLE:
                    log_api_error(f"akshare {fn} for {symbol} (retryable, retrying once)", e, level="warning")
                    try:
                        df = fallback(self, symbol, sd, ed, adjust)
                        if df is not None and not df.empty:
                            if start_date:
                                df = df[df.index >= pd.Timestamp(start_date)]
                            if end_date:
                                df = df[df.index <= pd.Timestamp(end_date)]
                            if count is not None and not df.empty:
                                df = df.tail(count)
                            return df.sort_index()
                    except Exception as e2:
                        log_api_error(f"akshare {fn} retry failed for {symbol}", e2, level="warning")
                        continue
                else:
                    log_api_error(f"akshare {fn} for {symbol}", e, level="warning")
                    continue

        return pd.DataFrame()

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        """获取单只股票的分时行情数据

        使用腾讯 API。
        """
        self._require_available()
        try:
            df = self._fetch_tx_minute(symbol, date, freq)

            if df is None or df.empty:
                return pd.DataFrame()
            if date:
                date_ts = pd.Timestamp(date)
                df = df[df.index.date == date_ts.date()]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_stock_minute for {symbol} on {date}", e)
            return pd.DataFrame()

    def get_stock_hk_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        adjust: str = "qfq",
    ) -> pd.DataFrame:
        """获取港股日线行情

        symbol: 港股代码，接受 "00700" / "00700.HK" / "0700" / "0700.HK"
        adjust: "qfq" | "hfq" | "none"
        """
        self._require_available()
        hk_code = _normalize_hk_symbol(symbol)
        if hk_code is None:
            logger.warning("get_stock_hk_daily: invalid HK symbol %s", symbol)
            return pd.DataFrame()
        code = hk_code.replace(".HK", "")
        sd = self._normalize_date(start_date) if start_date else "19900101"
        ed = self._normalize_date(end_date) if end_date else "20500101"
        adj = "" if adjust == "none" else adjust
        try:
            df = ak.stock_hk_daily(
                symbol=code, period="daily", start_date=sd, end_date=ed, adjust=adj
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "日期": "date",
                "开盘": "open",
                "最高": "high",
                "最低": "low",
                "收盘": "close",
                "成交量": "volume",
                "成交额": "amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" not in df.columns:
                return pd.DataFrame()
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"]).set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )
            df["symbol"] = hk_code
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_stock_hk_daily for {symbol}", e)
            return pd.DataFrame()

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """获取单只股票的集合竞价数据

        Note: AKShare 不支持集合竞价数据，返回空 DataFrame。
        """
        logger.warning(
            f"AKShare does not support call auction data for {symbol} on {date}"
        )
        return pd.DataFrame()

    # ==================== 2. 估值数据 ====================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取单只股票的估值数据

        使用 stock_value_em 获取 PE/PB/PS/PCF/市值等指标。
        """
        self._require_available()
        if isinstance(symbol, list):
            from concurrent.futures import ThreadPoolExecutor, as_completed

            result = {}
            max_workers = min(5, len(symbol))

            def fetch_one(s):
                try:
                    df = self.get_valuation(s, start_date=start_date, end_date=end_date)
                    return s, df
                except Exception as e:
                    logger.debug(
                        "get_valuation_batch: fetch_one failed for %s: %s", s, e
                    )
                    return s, pd.DataFrame()

            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {executor.submit(fetch_one, s): s for s in symbol}
                for future in as_completed(futures, timeout=300):
                    try:
                        s, df = future.result()
                        result[s] = df
                    except Exception as e:
                        s = futures[future]
                        logger.debug(
                            "get_valuation_batch: future result failed for %s: %s", s, e
                        )
                        result[s] = pd.DataFrame()
            return result
        try:
            ak_symbol = self._normalize_symbol(symbol)

            df = ak.stock_value_em(symbol=ak_symbol)

            if df is None or df.empty:
                logger.warning(f"AKShare stock_value_em 返回空数据: {symbol}")
                return pd.DataFrame()

            col_map = {
                "数据日期": "date",
                "当日收盘价": "close",
                "当日涨跌幅": "change_pct",
                "总市值": "market_cap",
                "流通市值": "circulating_market_cap",
                "总股本": "total_shares",
                "流通股本": "circulating_shares",
                "PE(TTM)": "pe_ratio",
                "PE(静)": "pe_ratio_static",
                "市净率": "pb_ratio",
                "PEG值": "peg_ratio",
                "市现率": "pcf_ratio",
                "市销率": "ps_ratio",
            }

            df = self._normalize_df_columns(df, col_map)
            keep_cols = [c for c in col_map.values() if c in df.columns]
            if "date" not in keep_cols:
                return pd.DataFrame()
            df = df[keep_cols]
            df = self._set_datetime_index(df, "date")
            numeric_cols = [
                "pe_ratio",
                "pe_ratio_static",
                "pb_ratio",
                "ps_ratio",
                "pcf_ratio",
                "peg_ratio",
                "market_cap",
                "circulating_market_cap",
                "close",
                "change_pct",
                "total_shares",
                "circulating_shares",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])
            if "pe_ratio" in df.columns:
                # akshare 的 "PE(TTM)" 已经映射成 pe_ratio；pe_ttm 是
                # stock_valuation schema 里的独立列，取值应与 pe_ratio 相同
                # （两个 provider 的 pe_ratio 都是 TTM 口径，tushare 侧同理）。
                df["pe_ttm"] = df["pe_ratio"]

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            if df.empty:
                return pd.DataFrame()

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_valuation for {symbol}", e)
            return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数的估值数据

        使用 stock_index_pe_lg + stock_index_pb_lg 合并获取指数 PE/PB。
        """
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(index_symbol)

            from ..core.config import INDEX_NAME_MAP

            index_name = INDEX_NAME_MAP.get(norm_symbol, norm_symbol)

            if index_name == norm_symbol:
                try:
                    info_df = ak.index_stock_info()
                    if info_df is not None and not info_df.empty:
                        matched = info_df[info_df["index_code"] == norm_symbol]
                        if not matched.empty:
                            index_name = matched["display_name"].iloc[0]
                except Exception as e:
                    logger.debug("get_index_valuation: display_name lookup failed: %s", e)
            try:
                df_pe = call_akshare_in_subprocess("stock_index_pe_lg", 20.0, symbol=index_name)
            except Exception as e:
                logger.warning(f"AKShare stock_index_pe_lg 失败: {index_name}, {e}")
                df_pe = pd.DataFrame()

            # 获取 PB 数据
            try:
                df_pb = call_akshare_in_subprocess("stock_index_pb_lg", 20.0, symbol=index_name)
            except Exception as e:
                logger.warning(f"AKShare stock_index_pb_lg 失败: {index_name}, {e}")
                df_pb = pd.DataFrame()

            if df_pe.empty and df_pb.empty:
                logger.warning(
                    f"AKShare get_index_valuation 返回空数据: {index_symbol}"
                )
                return pd.DataFrame()

            result = pd.DataFrame()

            if not df_pe.empty:
                col_map_pe = {
                    "日期": "date",
                    "指数": "index_value",
                    "等权静态市盈率": "pe_static_equal_weight",
                    "静态市盈率": "pe_static",
                    "静态市盈率中位数": "pe_static_median",
                    "等权滚动市盈率": "pe_ttm_equal_weight",
                    "滚动市盈率": "pe",
                    "滚动市盈率中位数": "pe_ttm_median",
                }
                df_pe = self._normalize_df_columns(df_pe, col_map_pe)
                keep_cols_pe = [c for c in col_map_pe.values() if c in df_pe.columns]
                if "date" not in keep_cols_pe:
                    return pd.DataFrame()
                result = df_pe[keep_cols_pe].copy()

            if not df_pb.empty:
                col_map_pb = {
                    "日期": "date",
                    "指数": "index_value",
                    "市净率": "pb",
                    "等权市净率": "pb_equal_weight",
                    "市净率中位数": "pb_median",
                }
                df_pb = self._normalize_df_columns(df_pb, col_map_pb)
                keep_cols_pb = [c for c in col_map_pb.values() if c in df_pb.columns]
                if "date" not in keep_cols_pb:
                    return pd.DataFrame()
                df_pb = df_pb[keep_cols_pb].copy()
                if result.empty:
                    result = df_pb
                else:
                    result = result.merge(df_pb, on="date", how="outer")

            if result.empty:
                return pd.DataFrame()

            result = result.drop_duplicates(subset=["date"], keep="last")
            result = self._set_datetime_index(result, "date")
            result = self._to_numeric_cols(result, ["pe", "pb"])

            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]

            if result.empty:
                return pd.DataFrame()

            return result.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_index_valuation for {index_symbol}", e)
            return pd.DataFrame()

    def get_peer_comparison(
        self, symbol: str, comparison_type: str = "growth"
    ) -> pd.DataFrame:
        try:
            self._require_available()
            sym = self._normalize_symbol(symbol)
            if comparison_type == "growth":
                df = ak.stock_zh_growth_comparison_em(symbol=sym)
            elif comparison_type == "valuation":
                df = ak.stock_zh_valuation_comparison_em(symbol=sym)
            elif comparison_type == "dupont":
                df = ak.stock_zh_dupont_comparison_em(symbol=sym)
            elif comparison_type == "scale":
                df = ak.stock_zh_scale_comparison_em(symbol=sym)
            else:
                return pd.DataFrame()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_peer_comparison for {symbol}", e)
            return pd.DataFrame()

    # ==================== 3. 财务数据 ====================

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        """获取单只股票的财务报表数据

        使用东方财富 APIs (stock_profit_sheet_by_report_em 等) 获取三大报表，
        因为 Sina API (stock_financial_report_sina) 缺少扣非净利润字段。
        """
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(symbol)

            # 东方财富 API 需要 "SH"/"SZ"/"BJ" 前缀。之前按"首位数字是否为 6"
            # 猜交易所，北交所（920xxx/8xxxxx/4xxxxx）全部被误判成 SZ，请求
            # 会失败或拿错股票的财务数据。改为从 canonical 形态
            # （000001.SZ / 920978.BJ 等）里直接拿真实交易所后缀。
            from ..core.field_mapping import normalize_symbol as _canonical_symbol

            try:
                canonical = _canonical_symbol(symbol)
                exchange = canonical.split(".", maxsplit=1)[1]
            except (ValueError, IndexError):
                from ..core.market_rules import market_prefix

                exchange = market_prefix(symbol, uppercase=True)
            em_symbol = f"{exchange}{norm_symbol}"

            # 调用对应的东方财富 API (带连接错误重试)
            _API_FN = {
                "income": ak.stock_profit_sheet_by_report_em,
                "balance": ak.stock_balance_sheet_by_report_em,
                "cashflow": ak.stock_cash_flow_sheet_by_report_em,
            }
            fn = _API_FN.get(table)
            if fn is None:
                logger.error(f"未知的财务报表类型: {table}")
                return pd.DataFrame()

            df = None
            for attempt in range(3):
                try:
                    with bypass_proxy(), _network_timeout(30):
                        df = fn(symbol=em_symbol)
                    break
                except RETRYABLE_EXCEPTIONS as e:
                    if isinstance(e, _MUST_RERAISE):
                        raise
                    if attempt < 2:
                        delay = 2.0 * (2**attempt)
                        logger.warning(
                            f"财务API连接失败 ({symbol}, {table}), "
                            f"第{attempt + 1}次重试, 等待{delay:.0f}s: {e}"
                        )
                        time.sleep(delay)
                        continue
                    logger.error(f"财务API连接失败, 已重试3次 ({symbol}, {table}): {e}")
                    return pd.DataFrame()

            if df is None or df.empty:
                logger.warning(f"AKShare financial API 返回空数据: {symbol}, {table}")
                return pd.DataFrame()

            # 使用报告日作为 index
            if "REPORT_DATE" in df.columns:
                df = df.rename(columns={"REPORT_DATE": "date"})
                df = self._set_datetime_index(df, "date")
            elif "REPORT_DATE_NAME" in df.columns:
                df = df.rename(columns={"REPORT_DATE_NAME": "date"})
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")

            # 根据 period 过滤
            if period == "annual":
                df = df[df.index.month == 12]
            elif period == "ttm":
                df = df.tail(4)

            if df.empty:
                return pd.DataFrame()

            # 需要排除的元数据列（保留 NOTICE_DATE 作为 pub_date）
            exclude_meta_cols = {
                "SECUCODE",
                "SECURITY_CODE",
                "SECURITY_NAME_ABBR",
                "ORG_CODE",
                "ORG_TYPE",
                "REPORT_TYPE",
                "REPORT_DATE_NAME",
                "SECURITY_TYPE_CODE",
                "UPDATE_DATE",
                "CURRENCY",
                "OPINION_TYPE",
                "OSOPINION_TYPE",
                "LISTING_STATE",
                "REPORT_DATE",
            }

            # 数值类型转换（排除非数值列）
            for col in df.columns:
                if col not in exclude_meta_cols:
                    df[col] = pd.to_numeric(df[col], errors="coerce")

            # 字段标准化映射 - 东方财富 API 使用英文列名
            if table == "income":
                field_map = {
                    "TOTAL_OPERATE_INCOME": "total_revenue",
                    "OPERATE_INCOME": "operating_revenue",
                    "TOTAL_OPERATE_COST": "total_operating_cost",
                    "OPERATE_COST": "operating_cost",
                    "SALE_EXPENSE": "sale_expense",
                    "MANAGE_EXPENSE": "admin_expense",
                    "FINANCE_EXPENSE": "financial_expense",
                    "RESEARCH_EXPENSE": "research_expense",
                    "OPERATE_PROFIT": "operating_profit",
                    "TOTAL_PROFIT": "total_profit",
                    "INCOME_TAX": "income_tax_expense",
                    "NETPROFIT": "net_profit",
                    "PARENT_NETPROFIT": "net_profit_parent",
                    "DEDUCT_PARENT_NETPROFIT": "adjusted_net_profit",
                    "MINORITY_INTEREST": "minority_interest",
                    "BASIC_EPS": "eps",
                    "DILUTED_EPS": "diluted_eps",
                    "ASSET_IMPAIRMENT_LOSS": "asset_impairment_loss",
                    "INVEST_INCOME": "invest_income",
                    "NONBUSINESS_INCOME": "non_operating_income",
                    "NONBUSINESS_EXPENSE": "non_operating_expense",
                    "INTEREST_EXPENSE": "interest_expense",
                    "INTEREST_INCOME": "interest_income",
                    "FAIRVALUE_CHANGE_INCOME": "fair_value_change_income",
                }
                new_cols = {
                    new: df[old] for old, new in field_map.items() if old in df.columns
                }
                if new_cols:
                    df = pd.concat([df, pd.DataFrame(new_cols, index=df.index)], axis=1)
            elif table == "balance":
                field_map = {
                    "TOTAL_ASSETS": "total_assets",
                    "TOTAL_CURRENT_ASSETS": "total_current_assets",
                    "TOTAL_NONCURRENT_ASSETS": "total_non_current_assets",
                    "TOTAL_LIABILITIES": "total_liabilities",
                    "TOTAL_CURRENT_LIAB": "current_liabilities",
                    "TOTAL_CURRENT_LIABILITIES": "total_current_liabilities",
                    "TOTAL_NONCURRENT_LIAB": "total_non_current_liabilities",
                    "TOTAL_EQUITY": "total_equity",
                    "TOTAL_PARENT_EQUITY": "equity_parent",
                    "PARENT_EQUITY_BALANCE": "equity_parent",
                    "CURRENT_ASSET_BALANCE": "current_assets",
                    "MONETARYFUNDS": "cash_equivalents",
                    "NOTE_RECE": "notes_receivable",
                    "ACCOUNTS_RECE": "accounts_receivable",
                    "INVENTORY": "inventory",
                    "PREPAYMENT": "prepayments",
                    "FIXED_ASSET": "fixed_assets",
                    "CIP": "construction_in_progress",
                    "INTANGIBLE_ASSET": "intangible_assets",
                    "LONG_LOAN": "long_term_debt",
                    "SHORT_LOAN": "short_term_loan",
                    "BOND_PAYABLE": "bonds_payable",
                    "SHARE_CAPITAL": "total_shares",
                    "CAPITAL_RESERVE": "capital_reserve",
                    "SURPLUS_RESERVE": "surplus_reserve",
                    "UNASSIGN_RPOFIT": "undistributed_profit",
                    "OTHER_EQUITY_TOOL": "other_equity_instruments",
                }
                new_cols = {
                    new: df[old] for old, new in field_map.items() if old in df.columns
                }
                if new_cols:
                    df = pd.concat([df, pd.DataFrame(new_cols, index=df.index)], axis=1)
                if (
                    "current_liabilities" in df.columns
                    and "total_current_liabilities" not in df.columns
                ):
                    df["total_current_liabilities"] = df["current_liabilities"]
                if (
                    "total_non_current_liabilities" in df.columns
                    and "non_current_liabilities" not in df.columns
                ):
                    df["non_current_liabilities"] = df["total_non_current_liabilities"]
                if (
                    "current_assets" in df.columns
                    and "total_current_assets" not in df.columns
                ):
                    df["total_current_assets"] = df["current_assets"]
                if (
                    "total_non_current_assets" in df.columns
                    and "non_current_assets" not in df.columns
                ):
                    df["non_current_assets"] = df["total_non_current_assets"]
            elif table == "cashflow":
                field_map = {
                    "NETCASH_OPERATE": "operating_cf",
                    "SALES_SERVICES": "goods_service_cash",
                    "NETCASH_INVEST": "investing_cf",
                    "NETCASH_FINANCE": "financing_cf",
                    "CCE_ADD": "net_increase_cash",
                    "PAY_STAFF_CASH": "employee_cash",
                    "PAY_ALL_TAX": "tax_cash",
                }
                new_cols = {
                    new: df[old] for old, new in field_map.items() if old in df.columns
                }
                if new_cols:
                    df = pd.concat([df, pd.DataFrame(new_cols, index=df.index)], axis=1)

            standard_cols = ["date"]
            if "NOTICE_DATE" in df.columns:
                df["pub_date"] = pd.to_datetime(df["NOTICE_DATE"], errors="coerce")
                standard_cols.append("pub_date")
            if table == "income":
                standard_cols += [
                    "total_revenue",
                    "operating_revenue",
                    "total_operating_cost",
                    "operating_cost",
                    "sale_expense",
                    "admin_expense",
                    "financial_expense",
                    "research_expense",
                    "operating_profit",
                    "total_profit",
                    "income_tax_expense",
                    "net_profit",
                    "net_profit_parent",
                    "adjusted_net_profit",
                    "minority_interest",
                    "eps",
                    "diluted_eps",
                    "asset_impairment_loss",
                    "invest_income",
                    "non_operating_income",
                    "non_operating_expense",
                    "interest_expense",
                    "interest_income",
                    "fair_value_change_income",
                ]
            elif table == "balance":
                standard_cols += [
                    "total_assets",
                    "total_current_assets",
                    "total_non_current_assets",
                    "total_liabilities",
                    "total_current_liabilities",
                    "total_non_current_liabilities",
                    "total_equity",
                    "equity_parent",
                    "current_assets",
                    "current_liabilities",
                    "cash_equivalents",
                    "notes_receivable",
                    "accounts_receivable",
                    "inventory",
                    "prepayments",
                    "fixed_assets",
                    "construction_in_progress",
                    "intangible_assets",
                    "long_term_debt",
                    "short_term_loan",
                    "bonds_payable",
                    "total_shares",
                    "capital_reserve",
                    "surplus_reserve",
                    "undistributed_profit",
                    "other_equity_instruments",
                    "non_current_liabilities",
                ]
            elif table == "cashflow":
                standard_cols += [
                    "operating_cf",
                    "investing_cf",
                    "financing_cf",
                    "goods_service_cash",
                    "net_increase_cash",
                    "employee_cash",
                    "tax_cash",
                ]
            df = df[[c for c in standard_cols if c in df.columns]]

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_financial for {symbol}, table={table}", e)
            return pd.DataFrame()

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的财务指标数据

        使用 stock_financial_analysis_indicator_em (东方财富) 获取 ROE/ROA/毛利率等指标。
        东方财富 API 提供更好的数据覆盖 (141 列 vs Sina 的 86 列)。
        """
        self._require_available()
        try:
            # Normalize symbol for East Money format (add .SZ or .SH suffix)
            ak_symbol = self._normalize_symbol(symbol)
            if not ak_symbol.endswith(".SZ") and not ak_symbol.endswith(".SH"):
                if ak_symbol.startswith("6"):
                    ak_symbol = ak_symbol + ".SH"
                else:
                    ak_symbol = ak_symbol + ".SZ"

            # Use East Money API which has better data coverage
            with bypass_proxy():
                df = ak.stock_financial_analysis_indicator_em(
                    symbol=ak_symbol, indicator="按报告期"
                )

            if df is None or df.empty:
                logger.warning(
                    f"AKShare stock_financial_analysis_indicator_em 返回空数据: {symbol}"
                )
                return pd.DataFrame()

            # East Money column mapping
            col_map = {
                "REPORT_DATE": "date",
                "ROEJQ": "roe",
                "ZZCJLL": "roa",
                "XSMLL": "gross_profit_margin",
                "XSJLL": "net_profit_margin",
                "ZCFZL": "debt_to_asset",
                "LD": "current_ratio",
                "SD": "quick_ratio",
                "TOAZZL": "asset_turnover",
                "CHZZL": "inventory_turnover",
                "YSZKZZL": "receivables_turnover",
                "EPSJB": "eps",
                "EPSKCJB": "eps_kc",
                "EPSXS": "eps_diluted",
                "EPSJBTZ": "eps_yoy",
                "NAPS": "bps",
                "BPS": "bps",
                "OPERATE_INCOME": "revenue",
                "TOTAL_OPERATE_INCOME": "revenue",
                "NET_PROFIT": "net_profit",
                "NETPROFIT": "net_profit",
                "JLR": "net_profit",
            }

            df = self._normalize_df_columns(df, col_map)

            keep_cols = list(
                dict.fromkeys(c for c in col_map.values() if c in df.columns)
            )
            if "date" not in keep_cols:
                if "date" in df.columns:
                    keep_cols = ["date"] + keep_cols
                else:
                    logger.warning(
                        f"AKShare get_finance_indicators 缺少日期列: {symbol}"
                    )
                    return pd.DataFrame()
            df = df[keep_cols]
            df = self._set_datetime_index(df, "date")

            pct_cols = [
                "roe",
                "roa",
                "gross_profit_margin",
                "net_profit_margin",
                "debt_to_asset",
            ]
            df = self._to_numeric_cols(
                df,
                pct_cols
                + [
                    "current_ratio",
                    "quick_ratio",
                    "asset_turnover",
                    "inventory_turnover",
                    "receivables_turnover",
                    "eps",
                    "eps_kc",
                    "eps_diluted",
                    "eps_yoy",
                    "bps",
                    "revenue",
                    "net_profit",
                ],
            )

            # Convert percentage values from % to decimal (e.g., 15.2 -> 0.152)
            for col in pct_cols:
                if col in df.columns:
                    df[col] = df[col] / 100.0

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            if df.empty:
                return pd.DataFrame()

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_finance_indicators for {symbol}", e)
            return pd.DataFrame()

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取单只股票的分红送转数据

        使用 stock_history_dividend_detail 获取分红送转详情。
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)

            df = ak.stock_history_dividend_detail(symbol=ak_symbol, indicator="分红")

            if df is None or df.empty:
                logger.warning(
                    f"AKShare stock_history_dividend_detail 返回空数据: {symbol}"
                )
                return pd.DataFrame()

            col_map = {
                "除权除息日": "date",
                "分红日期": "date",
                "日期": "date",
                "派息": "cash_dividend",
                "每股派息": "cash_dividend",
                "现金股利": "cash_dividend",
                "送股": "stock_dividend",
                "送股比例": "stock_dividend",
                "转增": "stock_split",
                "转增比例": "stock_split",
            }

            df = self._normalize_df_columns(df, col_map)

            # 增加 ex_date 别名（与 date 相同）
            if "date" in df.columns:
                df["ex_date"] = df["date"]

            keep_cols = [
                "date",
                "ex_date",
                "cash_dividend",
                "stock_dividend",
                "stock_split",
            ]
            keep_cols = [c for c in keep_cols if c in df.columns]
            if "date" not in keep_cols:
                logger.warning(
                    f"AKShare get_dividend 缺少日期列: {symbol}, 可用列: {list(df.columns)}"
                )
                return pd.DataFrame()
            df = df[keep_cols]

            # 过滤掉没有除权除息日的记录
            if "date" in df.columns:
                df = df.dropna(subset=["date"])
                df = self._set_datetime_index(df, "date")

            if df.empty:
                return pd.DataFrame()

            # 去重（保留最新）
            df = df[~df.index.duplicated(keep="last")]
            df = self._to_numeric_cols(
                df, ["cash_dividend", "stock_dividend", "stock_split"]
            )

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_dividend for {symbol}", e)
            return pd.DataFrame()

    def get_dividend_plan(
        self, symbol: str | None = None, year: str | None = None
    ) -> pd.DataFrame:
        try:
            self._require_available()
            if symbol is not None:
                sym = self._normalize_symbol(symbol)
                df = ak.stock_fhps_em(symbol=sym)
            else:
                df = ak.stock_fhps_em()
            if df is None or df.empty:
                return pd.DataFrame()
            if year is not None and "year" in df.columns:
                df = df[df["year"].astype(str) == str(year)]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_dividend_plan", e)
            return pd.DataFrame()

    # ==================== 4. 指数与行业数据 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数的日线行情数据

        使用东方财富 API (stock_zh_index_daily_em) 处理 CSI 指数，
        新浪 API (stock_zh_index_daily) 处理普通交易所指数。
        """
        self._require_available()
        try:
            if count is not None and start_date is None and end_date is None:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
                start_date = self._estimate_start_date(count)

            if end_date is not None:
                self._warn_non_trading_day(end_date)

            ak_symbol = self._normalize_symbol(symbol)
            # CSI indices (000xxx/399xxx) need csi prefix for Eastmoney API
            if ak_symbol.startswith("000") or ak_symbol.startswith("399"):
                df = ak.stock_zh_index_daily_em(symbol=f"csi{ak_symbol}")
            elif ak_symbol.startswith("6"):
                df = ak.stock_zh_index_daily(symbol=f"sh{ak_symbol}")
            else:
                df = ak.stock_zh_index_daily(symbol=f"sz{ak_symbol}")

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "date": "date",
                "日期": "date",
                "开盘": "open",
                "最高": "high",
                "最低": "low",
                "收盘": "close",
                "成交量": "volume",
                "成交额": "amount",
                "涨跌幅": "change_pct",
            }
            df = self._normalize_df_columns(df, col_map)

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount", "change_pct"]
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_index_daily for {symbol}", e)
            return pd.DataFrame()

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        """获取指数在指定日期的成分股列表"""
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(index_symbol)

            with _network_timeout(15.0):
                df = call_with_timeout(ak.index_stock_cons, 15.0, symbol=ak_symbol)

            if df is None or df.empty:
                return []

            code_col = None
            for col in df.columns:
                if "代码" in col or "code" in col.lower() or "symbol" in col.lower():
                    code_col = col
                    break

            if code_col is None:
                return []

            codes = df[code_col].tolist()
            normalized = [
                self._normalize_symbol(c) if isinstance(c, str) and "." in c else str(c)
                for c in codes
            ]
            # Remove duplicates while preserving order (ak.index_stock_cons may return duplicates)
            return list(dict.fromkeys(normalized))
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_index_components for {index_symbol}", e)
            return []

    def get_index_spot(
        self,
        symbol: str | None = None,
    ) -> pd.DataFrame:
        """获取指数实时行情

        使用东方财富 stock_zh_index_spot_em。
        """
        self._require_available()
        try:
            if symbol is None:
                symbol = "沪深重要指数"
            df = ak.stock_zh_index_spot_em(symbol=symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌额": "change",
                "涨跌幅": "change_pct",
                "今开": "open",
                "昨收": "prev_close",
                "最高": "high",
                "最低": "low",
                "成交量": "volume",
                "成交额": "amount",
                "振幅": "amplitude",
            }
            df = self._normalize_df_columns(df, col_map)
            keep_cols = [c for c in col_map.values() if c in df.columns]
            if "symbol" not in keep_cols:
                return pd.DataFrame()
            df = df[keep_cols]
            numeric_cols = [
                "close",
                "change",
                "change_pct",
                "open",
                "high",
                "low",
                "prev_close",
                "volume",
                "amount",
                "amplitude",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])
            if "symbol" in df.columns:
                df = df.set_index("symbol")
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_index_spot", e)
            return pd.DataFrame()

    def get_index_minute(
        self,
        symbol: str,
        freq: MinuteFreq = "5min",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数分时行情

        使用东方财富 index_zh_a_hist_min_em。
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            freq_map = {
                "1min": "1",
                "5min": "5",
                "15min": "15",
                "30min": "30",
                "60min": "60",
            }
            period = freq_map.get(freq, "5")
            if start_date is None:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=5)).strftime(
                    "%Y-%m-%d 09:30:00"
                )
            if end_date is None:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d 19:00:00")

            df = ak.index_zh_a_hist_min_em(
                symbol=ak_symbol,
                period=period,
                start_date=start_date,
                end_date=end_date,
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
                "均价": "avg_price",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            numeric_cols = [
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "avg_price",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_index_minute for {symbol}", e)
            return pd.DataFrame()

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取行业指数的日线行情数据

        使用同花顺行业数据源。
        """
        self._require_available()
        try:
            # 使用同花顺行业列表
            df_names = call_akshare_in_subprocess("stock_board_industry_name_ths", 20.0)

            if df_names is None or df_names.empty:
                return pd.DataFrame()

            # 匹配行业名称
            name_col = "name" if "name" in df_names.columns else df_names.columns[0]
            matched = df_names[df_names[name_col] == industry_name]
            if matched.empty:
                # 模糊匹配
                for _, row in df_names.iterrows():
                    if industry_name in str(row[name_col]):
                        matched = pd.DataFrame([row])
                        break

            if matched.empty:
                return pd.DataFrame()

            # 获取行业历史数据
            df_hist = call_akshare_in_subprocess(
                "stock_board_industry_index_ths",
                20.0,
                symbol=industry_name,
                start_date=self._normalize_date(start_date)
                if start_date
                else "20200101",
                end_date=self._normalize_date(end_date) if end_date else "20500101",
            )

            if df_hist is None or df_hist.empty:
                return pd.DataFrame()

            col_map = {
                "date": "date",
                "日期": "date",
                "open": "open",
                "开盘": "open",
                "high": "high",
                "最高": "high",
                "low": "low",
                "最低": "low",
                "close": "close",
                "收盘": "close",
                "volume": "volume",
                "成交量": "volume",
                "amount": "amount",
                "成交额": "amount",
                "change_pct": "change_pct",
                "涨跌幅": "change_pct",
            }

            df_hist = self._normalize_df_columns(df_hist, col_map)
            if "date" in df_hist.columns:
                df_hist = self._set_datetime_index(df_hist, "date")
            df_hist = self._to_numeric_cols(
                df_hist,
                ["open", "high", "low", "close", "volume", "amount", "change_pct"],
            )

            if start_date:
                df_hist = df_hist[df_hist.index >= pd.Timestamp(start_date)]
            if end_date:
                df_hist = df_hist[df_hist.index <= pd.Timestamp(end_date)]

            return df_hist
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_industry_daily for {industry_name}", e)
            return pd.DataFrame()

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        """获取行业分类列表

        使用同花顺行业分类。
        """
        self._require_available()
        try:
            df = call_akshare_in_subprocess("stock_board_industry_name_ths", 20.0)

            if df is None or df.empty:
                return []

            name_col = "name" if "name" in df.columns else df.columns[0]
            return df[name_col].dropna().unique().tolist()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_industry_list for level={level}", e)
            return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        """获取股票的行业分类信息

        使用巨潮资讯 stock_profile_cninfo。
        """
        if isinstance(symbols, str):
            symbols = [symbols]
        self._require_available()
        try:
            rows = []
            for symbol in symbols:
                ak_symbol = self._normalize_symbol(symbol)
                try:
                    info = call_akshare_in_subprocess(
                        "stock_profile_cninfo", 20.0, symbol=ak_symbol
                    )

                    if info is not None and not info.empty:
                        industry = None
                        company_name = None
                        for col in info.columns:
                            if "行业" in col:
                                industry = (
                                    str(info[col].iloc[0])
                                    if pd.notna(info[col].iloc[0])
                                    else None
                                )
                            elif "公司" in col and "名称" in col:
                                company_name = (
                                    str(info[col].iloc[0])
                                    if pd.notna(info[col].iloc[0])
                                    else None
                                )

                        rows.append(
                            {
                                "symbol": symbol,
                                "industry": industry,
                                "industry_code": None,
                                "name": company_name,
                            }
                        )
                except Exception as e:
                    log_api_error(f"stock_profile_cninfo for {symbol}", e)
                    rows.append(
                        {
                            "symbol": symbol,
                            "industry": None,
                            "industry_code": None,
                            "name": None,
                        }
                    )

                time.sleep(0.1)

            return pd.DataFrame(rows)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_industry_classification", e)
            return pd.DataFrame()

    # ==================== 5. 宏观与情绪数据 ====================

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国债收益率曲线数据"""
        self._require_available()
        try:
            with _network_timeout(15.0):
                df = call_with_timeout(ak.bond_zh_us_rate, 15.0)

            if df is None or df.empty:
                return pd.DataFrame()

            # 兼容不同版本的列名
            col_map = {
                "日期": "date",
                "中国国债收益率1年": "yield_cn_1y",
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

            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            yield_cols = [
                c
                for c in df.columns
                if c.startswith("yield_") or c.endswith("_gdp_yoy")
            ]
            df = self._to_numeric_cols(df, yield_cols)

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_bond_yield", e)
            return pd.DataFrame()

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的全市场行情快照

        使用新浪 API (stock_zh_a_spot)。
        """
        self._require_available()
        try:
            df = ak.stock_zh_a_spot()

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "涨跌额": "change",
                "成交量": "volume",
                "成交额": "amount",
                "振幅": "amplitude",
                "最高": "high",
                "最低": "low",
                "今开": "open",
                "昨收": "prev_close",
                "量比": "volume_ratio",
                "换手率": "turnover_rate",
                "市盈率-动态": "pe_ratio",
                "市净率": "pb_ratio",
                "总市值": "market_cap",
                "流通市值": "circulating_market_cap",
                "涨速": "speed",
                "5分钟涨跌": "change_5min",
                "60日涨跌幅": "change_60d",
                "年初至今涨跌幅": "change_ytd",
            }

            df = self._normalize_df_columns(df, col_map)
            numeric_cols = [
                "close",
                "change_pct",
                "change",
                "volume",
                "amount",
                "amplitude",
                "high",
                "low",
                "open",
                "prev_close",
                "volume_ratio",
                "turnover_rate",
                "market_cap",
                "pe_ratio",
                "pb_ratio",
                "circulating_market_cap",
                "speed",
                "change_5min",
                "change_60d",
                "change_ytd",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])

            if "symbol" in df.columns:
                df = df.set_index("symbol")

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_market_spot for {date}", e)
            return pd.DataFrame()

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的资金流向数据"""
        self._require_available()
        try:
            from ..core.market_rules import market_prefix

            ak_symbol = self._normalize_symbol(symbol)
            market = market_prefix(symbol)

            with bypass_proxy():
                df = ak.stock_individual_fund_flow(stock=ak_symbol, market=market)

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "日期": "date",
                "主力净流入-净额": "net_inflow",
                "主力净流入-净占比": "net_inflow_pct",
                "小单净流入-净额": "small_net_inflow",
                "小单净流入-净占比": "small_net_inflow_pct",
                "中单净流入-净额": "medium_net_inflow",
                "中单净流入-净占比": "medium_net_inflow_pct",
                "大单净流入-净额": "large_net_inflow",
                "大单净流入-净占比": "large_net_inflow_pct",
                "超大单净流入-净额": "super_large_net_inflow",
                "超大单净流入-净占比": "super_large_net_inflow_pct",
            }

            df = self._normalize_df_columns(df, col_map)
            numeric_cols = [
                "net_inflow",
                "net_inflow_pct",
                "small_net_inflow",
                "small_net_inflow_pct",
                "medium_net_inflow",
                "medium_net_inflow_pct",
                "large_net_inflow",
                "large_net_inflow_pct",
                "super_large_net_inflow",
                "super_large_net_inflow_pct",
            ]
            # schema 驱动白名单（*_pct 列必须保留：DDX 类大单占比因子依赖，
            # 此前被硬编码 standard_cols 误删导致恒为空 —— 复盘事件 3，
            # 见 docs/reference/adapter_change_retrospective.md）
            df = OutputNormalizer.filter_to_schema(df, "money_flow")
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_money_flow for {symbol}", e)
            return pd.DataFrame()

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金的每日净流入数据"""
        self._require_available()
        try:
            df = ak.stock_hsgt_hist_em(symbol="北向资金")

            if df is None or df.empty:
                return pd.DataFrame()

            # 兼容列名
            col_map = {
                "日期": "date",
                "当日净流入": "net_inflow",
                "当日成交净买额": "net_inflow",
                "当日买入额": "buy_amount",
                "买入成交额": "buy_amount",
                "当日卖出额": "sell_amount",
                "卖出成交额": "sell_amount",
            }

            df = self._normalize_df_columns(df, col_map)
            standard_cols = ["date", "net_inflow", "buy_amount", "sell_amount"]
            df = df[[c for c in standard_cols if c in df.columns]]
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["net_inflow", "buy_amount", "sell_amount"])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_north_money", e)
            return pd.DataFrame()

    def get_sector_fund_flow(
        self,
        sector_type: str = "industry",
        indicator: str = "今日",
    ) -> pd.DataFrame:
        """获取板块资金流向排名

        sector_type: "industry" | "concept"
        indicator: "今日" | "3日" | "5日" | "10日"
        """
        self._require_available()
        sector_label = {"industry": "行业资金流向", "concept": "概念资金流向"}.get(
            sector_type
        )
        if sector_label is None:
            logger.warning("get_sector_fund_flow: unknown sector_type=%s", sector_type)
            return pd.DataFrame()
        try:
            df = ak.stock_sector_fund_flow_rank(
                indicator=indicator, sector_type=sector_label
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_sector_fund_flow({sector_type})", e)
            return pd.DataFrame()

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金对单只股票的持仓数据"""
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)

            df = ak.stock_hsgt_individual_em(symbol=ak_symbol)

            if df is None or df.empty:
                return pd.DataFrame()

            # 兼容列名（实际列名可能不同）
            col_map = {
                "持股日期": "date",
                "日期": "date",
                "当日收盘价": "close",
                "当日涨跌幅": "change_pct",
                "持股数量": "hold_shares",
                "持股市值": "hold_amount",
                "持股数量占A股百分比": "hold_ratio",
                "持股比例": "hold_ratio",
                "今日增持股数": "increase_shares",
                "今日增持资金": "increase_amount",
                "今日持股市值变化": "increase_value",
            }

            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            numeric_cols = [
                "close",
                "change_pct",
                "hold_shares",
                "hold_ratio",
                "hold_amount",
                "increase_shares",
                "increase_amount",
                "increase_value",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_north_money_holdings for {symbol}", e)
            return pd.DataFrame()

    def get_stock_comment(self, symbol: str | None = None) -> pd.DataFrame:
        """千股千评（东方财富）— 全市场单日快照，不支持按 symbol/date 查询。

        akshare 的 `stock_comment_em()` 签名不接受 symbol 参数（此前
        `ak.stock_comment_em(symbol=sym)` 会因参数不匹配抛 TypeError，
        被外层 except 静默吞掉，导致传 symbol 调用恒返回空表）；
        传入 symbol 时改为拉取全市场快照后本地过滤。
        """
        try:
            self._require_available()
            with bypass_proxy():
                df = ak.stock_comment_em()
            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "换手率": "turnover_rate",
                "市盈率": "pe_ratio",
                "主力成本": "main_cost",
                "机构参与度": "institution_participation",
                "综合得分": "composite_score",
                "上升": "rank_change",
                "目前排名": "current_rank",
                "关注指数": "attention_index",
                "交易日": "date",
            }
            df = self._normalize_df_columns(df, col_map)
            if "symbol" in df.columns:
                df["symbol"] = df["symbol"].astype(str).str.zfill(6)
            if symbol is not None:
                sym = self._normalize_symbol(symbol)
                df = df[df["symbol"] == sym]
                if df.empty:
                    return pd.DataFrame()

            numeric_cols = [
                "close", "change_pct", "turnover_rate", "pe_ratio", "main_cost",
                "institution_participation", "composite_score", "rank_change",
                "current_rank", "attention_index",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df["_source"] = "akshare"
            return df.reset_index(drop=True)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_stock_comment", e)
            return pd.DataFrame()

    _TECH_RANKING_MAP = {
        "cxg": "stock_rank_cxg_ths",
        "cxd": "stock_rank_cxd_ths",
        "lxsz": "stock_rank_lxsz_ths",
        "lxxd": "stock_rank_lxxd_ths",
        "cxfl": "stock_rank_cxfl_ths",
        "cxsl": "stock_rank_cxsl_ths",
        "xstp": "stock_rank_xstp_ths",
        "xxtp": "stock_rank_xxtp_ths",
        "ljqs": "stock_rank_ljqs_ths",
        "ljqd": "stock_rank_ljqd_ths",
        "xzjp": "stock_rank_xzjp_ths",
    }

    def get_technical_ranking(self, ranking_type: str = "cxg") -> pd.DataFrame:
        try:
            self._require_available()
            if ranking_type not in self._TECH_RANKING_MAP:
                logger.warning(
                    f"Unknown ranking_type: {ranking_type}, available: {list(self._TECH_RANKING_MAP.keys())}"
                )
                return pd.DataFrame()
            func_name = self._TECH_RANKING_MAP[ranking_type]
            if getattr(ak, func_name, None) is None:
                return pd.DataFrame()
            today = pd.Timestamp.today().strftime("%Y%m%d")
            df = call_akshare_in_subprocess(func_name, 20.0, symbol=today)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_technical_ranking {ranking_type}", e)
            return pd.DataFrame()

    def get_market_anomalies(self) -> pd.DataFrame:
        try:
            self._require_available()
            df = ak.stock_changes_em()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_market_anomalies", e)
            return pd.DataFrame()

    # ==================== 6. 辅助数据 ====================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        """获取交易日历（优先 exchange_calendars，fallback 生成周一到周五）"""
        try:
            import exchange_calendars as ec

            xshg = ec.get_calendar("XSHG")
            sessions = xshg.schedule.index

            if start_date:
                sessions = sessions[sessions >= pd.Timestamp(start_date)]
            if end_date:
                sessions = sessions[sessions <= pd.Timestamp(end_date)]
            if count is not None and len(sessions) > count:
                sessions = sessions[-count:]

            return pd.DatetimeIndex(sessions)
        except ImportError:
            logger.warning(
                "exchange_calendars not installed, falling back to weekday calendar"
            )
            _start = start_date or "2018-01-01"
            _end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            sessions = pd.bdate_range(_start, _end)
            if count is not None and len(sessions) > count:
                sessions = sessions[-count:]
            return pd.DatetimeIndex(sessions)
        except Exception as e:
            # 此处**故意不做 RETRYABLE 上抛**（与本文件其余 get_* 的处理相反）：
            # 交易日历是所有日期区间计算的基础设施，这个 except 是有意的
            # graceful degradation——退化到工作日近似日历（下面 log 明说了），
            # 不是"把错误当成没数据"。网络抖动时上抛会让整条 sync 链断掉，
            # 而不是用一份文档化的近似日历继续跑。见
            # docs/plans/data_layer_workplan_20260729.md Phase 2.1 复审。
            log_api_error("get_trading_calendar", e)
            logger.warning("Falling back to weekday calendar due to error: %s", e)
            _start = start_date or "2018-01-01"
            _end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            sessions = pd.bdate_range(_start, _end)
            if count is not None and len(sessions) > count:
                sessions = sessions[-count:]
            return pd.DatetimeIndex(sessions)

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        """获取单只股票的基本信息

        使用巨潮资讯 stock_profile_cninfo。
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)

            info_df = call_akshare_in_subprocess("stock_profile_cninfo", 20.0, symbol=ak_symbol)

            if info_df is None or info_df.empty:
                return {}

            info_dict = {}
            for col in info_df.columns:
                value = info_df[col].iloc[0] if len(info_df) > 0 else None
                if value is None or pd.isna(value):
                    continue

                if "公司" in col and "名称" in col:
                    info_dict["name"] = str(value)
                elif "行业" in col:
                    info_dict["industry"] = str(value)
                elif "上市" in col and "日期" in col:
                    info_dict["list_date"] = str(value)
                elif "退市" in col or "delist" in col.lower():
                    info_dict["delist_date"] = str(value)
                elif "ST" in col or "特殊" in col:
                    info_dict["special_name"] = str(value)

            info_dict.setdefault("name", None)
            info_dict.setdefault("industry", None)
            info_dict.setdefault("list_date", None)
            info_dict.setdefault("delist_date", None)
            info_dict.setdefault("special_name", None)

            return info_dict
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_stock_info for {symbol}", e)
            return {}

    def get_ah_premium(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取AH股溢价数据

        使用 ak.stock_zh_ah_spot_em 获取AH股溢价实时数据。
        注意：这是实时快照数据，不包含历史时间序列。
        返回的 DataFrame 包含 A股代码、A/H股价格、溢价率等信息。
        """
        self._require_available()
        try:
            with _network_timeout(15.0):
                df = call_with_timeout(ak.stock_zh_ah_spot_em, 15.0)

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "A股代码": "a_symbol",
                "A股简称": "a_name",
                "最新价-RMB": "a_price",
                "H股代码": "h_symbol",
                "H股简称": "h_name",
                "最新价-HKD": "h_price",
                "溢价": "premium_rate",
            }

            df = self._normalize_df_columns(df, col_map)

            keep_cols = [c for c in col_map.values() if c in df.columns]
            if not keep_cols:
                return pd.DataFrame()

            df = df[keep_cols]

            if symbol:
                sym = (
                    self._normalize_symbol(symbol)
                    .replace(".XSHE", "")
                    .replace(".XSHG", "")
                )
                if "a_symbol" in df.columns:
                    df = df[df["a_symbol"] == sym]

            df = self._to_numeric_cols(df, ["a_price", "h_price", "premium_rate"])

            if df.empty:
                return pd.DataFrame()

            df["date"] = pd.Timestamp.today().date()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_ah_premium for {symbol}", e)
            return pd.DataFrame()

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的融资融券数据

        使用 stock_margin_detail_sse / stock_margin_detail_szse（按标的明细）。
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            is_sh = ak_symbol.startswith("6")

            if start_date and end_date:
                sd = (
                    start_date.replace("-", "")
                    if isinstance(start_date, str)
                    else start_date.strftime("%Y%m%d")
                )
                ed = (
                    end_date.replace("-", "")
                    if isinstance(end_date, str)
                    else end_date.strftime("%Y%m%d")
                )
            elif start_date:
                sd = (
                    start_date.replace("-", "")
                    if isinstance(start_date, str)
                    else start_date.strftime("%Y%m%d")
                )
                ed = pd.Timestamp.today().strftime("%Y%m%d")
            else:
                sd = (pd.Timestamp.today() - pd.Timedelta(days=30)).strftime("%Y%m%d")
                ed = pd.Timestamp.today().strftime("%Y%m%d")

            if is_sh:
                with _network_timeout(30.0):
                    df = call_with_timeout(
                        ak.stock_margin_detail_sse, timeout=30.0, date=sd
                    )
            else:
                with _network_timeout(30.0):
                    df = call_with_timeout(
                        ak.stock_margin_detail_szse, timeout=30.0, date=sd
                    )

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "信用交易日期": "date",
                "日期": "date",
                "标的证券代码": "symbol",
                "证券代码": "symbol",
                "融资余额": "margin_balance",
                "融资买入额": "margin_buy",
                "融资偿还额": "margin_repay",
                "融券余量": "short_balance",
                "融券卖出量": "short_sell",
                "融券卖出额": "short_sell_amount",
            }

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "symbol" in df.columns:
                code = symbol.rsplit(".", maxsplit=1)[-1] if "." in symbol else symbol
                code = code.zfill(6)
                df = df[df["symbol"].astype(str).str.zfill(6) == code]

            if df.empty:
                return pd.DataFrame()

            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")

            numeric_cols = [
                "margin_balance",
                "margin_buy",
                "margin_repay",
                "short_balance",
                "short_sell",
                "short_sell_amount",
            ]
            df = self._to_numeric_cols(df, numeric_cols)

            if start_date:
                try:
                    sd_ts = pd.Timestamp(start_date)
                    df = df[df.index >= sd_ts]
                except Exception as e:
                    logger.debug("get_margin_trading: start_date parse failed: %s", e)
            if end_date:
                try:
                    ed_ts = pd.Timestamp(end_date)
                    df = df[df.index <= ed_ts]
                except Exception as e:
                    logger.debug("get_margin_trading: end_date parse failed: %s", e)

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_margin_trading for {symbol}", e)
            return pd.DataFrame()

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取分析师盈利预测数据（一致预期）"""
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(symbol)
            df = ak.stock_profit_forecast_ths(symbol=norm_symbol)

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "年度": "year",
                "预测机构数": "num_analysts",
                "最小值": "eps_min",
                "均值": "eps_mean",
                "最大值": "eps_max",
                "行业平均数": "industry_avg_eps",
            }
            df = self._normalize_df_columns(df, col_map)
            df["date"] = pd.Timestamp.today().normalize()
            df = self._set_datetime_index(df, "date")
            numeric_cols = [
                "year",
                "num_analysts",
                "eps_min",
                "eps_mean",
                "eps_max",
                "industry_avg_eps",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])
            # 补齐 CacheTable(analyst_forecast) schema 要求的列，供 data sync 批量落盘用
            # （symbol/report_date/_source 之前未设置，落盘时会被写成全空，见
            # schemas/quarterly.py::ANALYST_FORECAST 与 data_download/fetcher.py::_upsert_write）
            df["symbol"] = norm_symbol
            df["report_date"] = df.index
            df["_source"] = "akshare"
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_analyst_forecast for {symbol}", e)
            return pd.DataFrame()

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取股东人数及户均持股数据"""
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(symbol)
            df = ak.stock_zh_a_gdhs_detail_em(symbol=norm_symbol)

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "代码": "symbol",
                "名称": "name",
                "股东户数统计截止日": "date",
                "股东户数公告日期": "announce_date",
                "区间涨跌幅": "period_change_pct",
                "股东户数-本次": "num_shareholders",
                "股东户数-上次": "num_shareholders_prev",
                "股东户数-增减": "num_shareholders_change",
                "股东户数-增减比例": "num_shareholders_change_pct",
                "户均持股市值": "avg_hold_value",
                "户均持股数量": "avg_hold_shares",
                "总市值": "market_cap",
                "总股本": "total_shares",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" not in df.columns and "announce_date" in df.columns:
                df = df.rename(columns={"announce_date": "date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)

            for pct_col in ("num_shareholders_change_pct", "period_change_pct"):
                if pct_col in df.columns:
                    df[pct_col] = pd.to_numeric(df[pct_col], errors="coerce")

            numeric_cols = [
                "close",
                "change_pct",
                "num_shareholders",
                "num_shareholders_prev",
                "num_shareholders_change",
                "num_shareholders_change_pct",
                "period_change_pct",
                "avg_hold_value",
                "avg_hold_shares",
                "market_cap",
                "total_shares",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            # 补齐 CacheTable(shareholder) schema 要求的列，供 data sync 批量落盘用
            # （report_date/_source 之前未设置，落盘时会被写成全空，见
            # schemas/quarterly.py::SHAREHOLDER 与 data_download/fetcher.py::_upsert_write）
            df["symbol"] = norm_symbol
            df["report_date"] = df.index
            df["_source"] = "akshare"

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_shareholder_data for {symbol}", e)
            return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取宏观经济指标数据"""
        self._require_available()
        try:
            it = indicator_type.lower()

            # ── SHIBOR: 提取所有期限利率 ──
            if it == "shibor":
                df = ak.macro_china_shibor_all()
                if df is None or df.empty:
                    return pd.DataFrame()
                col_map = {"日期": "date"}
                for term, eng in [
                    ("O/N", "overnight"),
                    ("1W", "1w"),
                    ("2W", "2w"),
                    ("1M", "1m"),
                    ("3M", "3m"),
                    ("6M", "6m"),
                    ("9M", "9m"),
                    ("1Y", "1y"),
                ]:
                    col_map[f"{term}-定价"] = f"shibor_{eng}"
                df = self._normalize_df_columns(df, col_map)
                keep = [c for c in col_map.values() if c in df.columns]
                df = df[keep]
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(df, [c for c in keep if c != "date"])

            # ── CPI: 全国当月值、同比、环比 ──
            elif it == "cpi":
                df = ak.macro_china_cpi()
                if df is None or df.empty:
                    return pd.DataFrame()
                col_map = {
                    "月份": "date",
                    "全国-当月": "cpi_level",
                    "全国-同比增长": "cpi_yoy",
                    "全国-环比增长": "cpi_mom",
                }
                df = self._normalize_df_columns(df, col_map)
                keep = [c for c in col_map.values() if c in df.columns]
                df = df[keep]
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(df, [c for c in keep if c != "date"])

            # ── PPI: 当月值、同比 ──
            elif it == "ppi":
                return self.get_ppi_data(start_date, end_date)

            # ── PMI ──
            elif it == "pmi":
                df = ak.macro_china_pmi()
                if df is None or df.empty:
                    return pd.DataFrame()
                col_map = {"月份": "date", "统计数据": "pmi"}
                df = self._normalize_df_columns(df, col_map)
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(df, ["pmi"])

            # ── M2 / 货币供应 ──
            elif it == "m2":
                df = ak.macro_china_money_supply()
                if df is None or df.empty:
                    return pd.DataFrame()
                col_map = {
                    "月份": "date",
                    "货币和准货币(M2)-数量(亿元)": "m2",
                    "货币和准货币(M2)-同比增长": "m2_yoy",
                    "货币(M1)-数量(亿元)": "m1",
                    "货币(M1)-同比增长": "m1_yoy",
                    "流通中的现金(M0)-数量(亿元)": "m0",
                }
                df = self._normalize_df_columns(df, col_map)
                keep = [c for c in col_map.values() if c in df.columns]
                df = df[keep]
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(df, [c for c in keep if c != "date"])

            elif it == "gdp":
                return self.get_gdp(start_date, end_date)
            elif it == "usd_cny":
                return self.get_currency_exchange_rate(start_date, end_date)
            elif it == "foreign_trade":
                return self.get_foreign_trade(start_date, end_date)
            elif it == "gold":
                return self.get_gold_price(start_date, end_date)
            elif it == "crude_oil":
                return self.get_crude_oil(start_date, end_date)
            elif it == "social_financing":
                return self.get_social_financing(start_date, end_date)
            else:
                logger.warning(f"Unsupported macro indicator: {it}")
                return pd.DataFrame()

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()

        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_macro_indicator for {indicator_type}", e)
            return pd.DataFrame()

    def get_new_high_low_stat(self) -> pd.DataFrame:
        try:
            self._require_available()
            df = ak.stock_a_high_low_statistics()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_new_high_low_stat", e)
            return pd.DataFrame()

    def get_below_net_asset_stat(self) -> pd.DataFrame:
        try:
            self._require_available()
            df = ak.stock_a_below_net_asset_statistics()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_below_net_asset_stat", e)
            return pd.DataFrame()

    # ==================== 7. 交易事件 ====================

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        """龙虎榜明细

        东方财富页面: https://data.eastmoney.com/stock/tradedetail.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        if date is None:
            logger.warning(
                "get_dragon_tiger_list called with None date, returning empty"
            )
            return pd.DataFrame()

        self._require_available()
        try:
            df = ak.stock_lhb_detail_em(start_date=date, end_date=date)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "code",
                "序号": "index",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "换手率": "turnover_rate",
                "成交额": "amount",
                "龙虎榜净买额": "net_inflow",
                "买入额": "buy_amount",
                "卖出额": "sell_amount",
                "上榜原因": "reason",
            }
            df = self._normalize_df_columns(df, col_map)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_dragon_tiger_list for {date}", e)
            return pd.DataFrame()

    def get_dragon_tiger_detail(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """龙虎榜经纪商明细 - 获取指定日期范围内的所有上榜股票经纪商明细

        Schema: date, symbol, broker, buy_amount, sell_amount, net_amount, type
        - 遍历每日龙虎榜股票列表，对每只股票分别拉取买卖经纪商明细
        - 经纪商数据来自 stock_lhb_stock_detail_em(symbol, date, flag)
        """
        self._require_available()
        try:
            # 确定日期范围（最近 60 个交易日）
            if not start_date:
                end_d = pd.Timestamp.today()
                start_d = end_d - pd.Timedelta(days=90)
                start_date = start_d.strftime("%Y%m%d")
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y%m%d")

            # 1. 获取每日龙虎榜股票列表
            cal = self.get_trading_calendar(start_date=start_date, end_date=end_date)
            all_detail: list[pd.DataFrame] = []

            # 双重循环(最多60天×20股×2方向)单靠逐次超时不够——最坏情况仍可能
            # 累积到几十分钟。加一个总时长预算，超时即停止继续拉新日期，
            # 已拉到的数据正常返回。
            _budget_start = time.monotonic()
            _TOTAL_BUDGET_SECONDS = 45.0

            for d in cal[-60:]:  # 最多 60 天
                if time.monotonic() - _budget_start > _TOTAL_BUDGET_SECONDS:
                    logger.warning(
                        "get_dragon_tiger_detail: 总时长预算 %.0fs 已用完，提前返回已拉取部分",
                        _TOTAL_BUDGET_SECONDS,
                    )
                    break
                date_str = d.strftime("%Y%m%d")
                try:
                    with _network_timeout(15.0):
                        df_list = call_with_timeout(
                            ak.stock_lhb_detail_em, 15.0,
                            start_date=date_str, end_date=date_str
                        )
                    if df_list is None or df_list.empty:
                        continue
                    stocks = df_list["代码"].dropna().unique().tolist()

                    # 2. 对每只股票拉取买卖明细
                    # 按代码排序以确保确定性行为，取前 20 只避免超时
                    stocks.sort()
                    for stk in stocks[:20]:
                        for flag in ["买入", "卖出"]:
                            try:
                                with _network_timeout(10.0):
                                    df_det = call_with_timeout(
                                        ak.stock_lhb_stock_detail_em, 10.0,
                                        symbol=stk, date=date_str, flag=flag
                                    )
                                if df_det is not None and not df_det.empty:
                                    df_det["type"] = flag
                                    df_det["date"] = pd.to_datetime(date_str)
                                    df_det["symbol"] = stk
                                    all_detail.append(df_det)
                            except Exception as inner_e:
                                logger.debug(
                                    "Dragon tiger detail failed: symbol=%s date=%s flag=%s err=%s",
                                    stk,
                                    date_str,
                                    flag,
                                    inner_e,
                                )
                                continue
                            time.sleep(0.05)
                except Exception:
                    continue

            if not all_detail:
                return pd.DataFrame()

            result = pd.concat(all_detail, ignore_index=True)
            col_map = {
                "交易营业部名称": "broker",
                "买入金额": "buy_amount",
                "卖出金额": "sell_amount",
                "净额": "net_amount",
            }
            result = self._normalize_df_columns(result, col_map)
            result = self._to_numeric_cols(
                result, ["buy_amount", "sell_amount", "net_amount"]
            )
            # 只保留 schema 字段
            schema_cols = [
                "date",
                "symbol",
                "broker",
                "buy_amount",
                "sell_amount",
                "net_amount",
                "type",
            ]
            for c in schema_cols:
                if c not in result.columns:
                    result[c] = pd.NA
            result = result[[c for c in schema_cols if c in result.columns]]
            return result.sort_values(["date", "symbol"])
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_dragon_tiger_detail", e)
            return pd.DataFrame()

    def get_dragon_tiger_summary(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """龙虎榜经纪商明细

        东方财富页面: https://data.eastmoney.com/stock/tradedetail.html
        API: stock_lhb_stock_detail_em — 按标的+日期返回经纪商买卖明细
        """

        self._require_available()
        try:
            if symbol is None:
                return pd.DataFrame()
            symbol_code = self._normalize_symbol(symbol)
            if start_date and end_date:
                dates = self.get_trading_calendar(
                    start_date=start_date, end_date=end_date
                )
            else:
                end_approx = pd.Timestamp.today()
                start_approx = end_approx - pd.Timedelta(days=365)
                dates = self.get_trading_calendar(
                    start_date=start_approx.strftime("%Y%m%d"),
                    end_date=end_approx.strftime("%Y%m%d"),
                )
            if dates.empty:
                return pd.DataFrame()
            all_data = []
            for d in dates:
                date_str = d.strftime("%Y%m%d")
                try:
                    with _network_timeout(10.0):
                        df_buy = call_with_timeout(
                            ak.stock_lhb_stock_detail_em, 10.0,
                            symbol=symbol_code, date=date_str, flag="买入"
                        )
                    if df_buy is not None and not df_buy.empty:
                        df_buy["type"] = "买入"
                        df_buy["date"] = pd.to_datetime(date_str)
                        all_data.append(df_buy)
                    with _network_timeout(10.0):
                        df_sell = call_with_timeout(
                            ak.stock_lhb_stock_detail_em, 10.0,
                            symbol=symbol_code, date=date_str, flag="卖出"
                        )
                    if df_sell is not None and not df_sell.empty:
                        df_sell["type"] = "卖出"
                        df_sell["date"] = pd.to_datetime(date_str)
                        all_data.append(df_sell)
                except Exception as e:
                    logger.debug(
                        "get_dragon_tiger_summary: failed for %s %s: %s",
                        symbol_code,
                        date_str,
                        e,
                    )
                    continue
                time.sleep(0.1)
            if not all_data:
                return pd.DataFrame()
            result = pd.concat(all_data, ignore_index=True)
            col_map = {
                "交易营业部名称": "broker",
                "买入金额": "buy_amount",
                "卖出金额": "sell_amount",
                "净额": "net_amount",
            }
            result = self._normalize_df_columns(result, col_map)
            result = self._to_numeric_cols(
                result, ["buy_amount", "sell_amount", "net_amount"]
            )
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_dragon_tiger_summary for {symbol}", e)
            return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        """大宗交易汇总

        东方财富页面: https://data.eastmoney.com/dzjy/sctj.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            nd = self._normalize_date(date)
            # stock_dzjy_sctj: 大宗交易统计汇总
            df = ak.stock_dzjy_sctj()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "交易日期": "date",
                "上证指数": "index_close",
                "指数": "index_close",
                "上证涨跌幅": "index_change_pct",
                "涨跌幅": "index_change_pct",
                "成交总额": "total_amount",
                "溢价成交总额": "premium_amount",
                "溢价成交总额占比": "premium_ratio",
                "折价成交总额": "discount_amount",
                "折价成交总额占比": "discount_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
            keep_cols = [
                "date",
                "index_close",
                "index_change_pct",
                "total_amount",
                "premium_amount",
                "premium_ratio",
                "discount_amount",
                "discount_ratio",
            ]
            keep_cols = [c for c in keep_cols if c in df.columns]
            df = df[keep_cols]
            df["_source"] = "akshare"
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_block_deal_summary for {date}", e)
            return pd.DataFrame()

    _ZT_POOL_MAP = {
        "today": "stock_zt_pool_em",
        "previous": "stock_zt_pool_previous_em",
        "strong": "stock_zt_pool_strong_em",
        "sub_new": "stock_zt_pool_sub_new_em",
        "zbgc": "stock_zt_pool_zbgc_em",
        "dtgc": "stock_zt_pool_dtgc_em",
    }

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        """涨停股池

        Args:
            date: 日期 YYYY-MM-DD
            pool_type: 股池类型 today/previous/strong/sub_new/zbgc(炸板)/dtgc(跌停)
        """
        self._require_available()
        try:
            nd = self._normalize_date(date)
            func_name = self._ZT_POOL_MAP.get(pool_type, "stock_zt_pool_em")
            func = getattr(ak, func_name, ak.stock_zt_pool_em)
            df = func(date=nd)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "连板数": "limit_count",
                "封板资金": "limit_amount",
                "首次封板时间": "first_limit_time",
                "最后封板时间": "last_limit_time",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_limit_up_pool for {date}", e)
            return pd.DataFrame()

    def get_limit_up_pool_detailed(
        self, date: str, pool_type: str = "today"
    ) -> pd.DataFrame:
        """详细涨停板数据（涨停池/炸板池/强势股池）

        比 get_limit_up_pool 返回更多字段（含涨停原因、封板时间、封板资金等）。
        """
        self._require_available()
        try:
            nd = self._normalize_date(date)
            pool_map = {
                "today": ak.stock_zt_pool_em,
                "previous": ak.stock_zt_pool_previous_em,
                "strong": ak.stock_zt_pool_strong_em,
                "zbgc": ak.stock_zt_pool_zbgc_em,
            }
            func = pool_map.get(pool_type)
            if func is None:
                raise ValueError(f"Unknown pool_type: {pool_type}")
            df = func(date=nd)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "涨停原因": "sector",
                "最新价": "close",
                "涨跌幅": "pct_chg",
                "封板时间": "seal_time",
                "封板资金": "seal_amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df["pool_type"] = pool_type
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_limit_up_pool_detailed for {date}", e)
            return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        """跌停股池"""
        self._require_available()
        try:
            nd = self._normalize_date(date)
            df = ak.stock_zt_pool_dtgc_em(date=nd)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_limit_down_pool for {date}", e)
            return pd.DataFrame()

    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """涨跌停统计数据"""
        self._require_available()
        try:
            nd = (
                self._normalize_date(end_date)
                if end_date
                else self._normalize_date(start_date)
                if start_date
                else None
            )
            df = ak.stock_zt_pool_em(date=nd) if nd else pd.DataFrame()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_limit_stats for {start_date}-{end_date}", e)
            return pd.DataFrame()

    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """个股涨跌停历史列表"""
        return self.get_dragon_tiger_summary(symbol, start_date, end_date)

    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """个股大宗交易"""
        self._require_available()
        try:
            nd_start = self._normalize_date(start_date) if start_date else None
            nd_end = self._normalize_date(end_date) if end_date else None
            df = ak.stock_dzjy_mrmx(symbol=symbol, start_date=nd_start, end_date=nd_end)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_block_deal for {symbol}", e)
            return pd.DataFrame()

    # ==================== 8. 公司事件 ====================

    def get_equity_pledge(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """股权质押

        东方财富页面: https://data.eastmoney.com/gpzy/pledgeDetail.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            with _network_timeout(15.0):
                df = call_with_timeout(ak.stock_gpzy_pledge_ratio_detail_em, 15.0)
            if df is None or df.empty:
                return pd.DataFrame()
            if "代码" in df.columns:
                df = df[df["代码"] == ak_symbol]
            elif "股票代码" in df.columns:
                df = df[df["股票代码"] == ak_symbol]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_equity_pledge for {symbol}", e)
            return pd.DataFrame()

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """限售解禁

        东方财富页面: https://data.eastmoney.com/dxf/q/600000.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            sd = self._normalize_date(start_date) if start_date else ""
            ed = self._normalize_date(end_date) if end_date else ""
            df = ak.stock_restricted_release_detail_em(start_date=sd, end_date=ed)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_restricted_release", e)
            return pd.DataFrame()

    def get_goodwill_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """商誉数据

        东方财富页面: https://data.eastmoney.com/gpzy/marketProfile.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            # stock_sy_em 需要日期参数，默认最近一期
            report_date = self._to_report_date(end_date)
            df = ak.stock_sy_em(date=report_date) if report_date else ak.stock_sy_em()
            if df is None or df.empty:
                return pd.DataFrame()
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_goodwill_data for {symbol}", e)
            return pd.DataFrame()

    def get_repurchase_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """股票回购

        东方财富页面: https://data.eastmoney.com/gpzy/marketProfile.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            # stock_repurchase_em 不支持 symbol 参数，返回全量数据
            with _network_timeout(15.0):
                df = call_with_timeout(ak.stock_repurchase_em, 15.0)
            if df is None or df.empty:
                return pd.DataFrame()
            # 按 symbol 过滤
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_repurchase_data for {symbol}", e)
            return pd.DataFrame()

    def get_performance_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """业绩预告

        东方财富页面: https://data.eastmoney.com/bbsj/202003/yjyg.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            report_date = self._to_report_date(end_date)
            df = (
                ak.stock_yjyg_em(date=report_date)
                if report_date
                else ak.stock_yjyg_em()
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "股票代码": "symbol",
                "股票简称": "name",
                "预测指标": "forecast_target",
                "业绩变动": "change_reason",
                "预测数值": "forecast_value",
                "业绩变动幅度": "change_ratio",
                "业绩变动原因": "change_reason_detail",
                "预告类型": "forecast_type",
                "上年同期值": "prev_period_value",
                "公告日期": "announce_date",
            }
            df = self._normalize_df_columns(df, col_map)
            ak_symbol = self._normalize_symbol(symbol)
            if "symbol" in df.columns:
                df = df[df["symbol"] == ak_symbol]
            if "announce_date" in df.columns:
                df["announce_date"] = pd.to_datetime(
                    df["announce_date"], errors="coerce"
                ).dt.normalize()
            if "announce_date" in df.columns and start_date:
                df = df[df["announce_date"] >= pd.Timestamp(start_date)]
            if "announce_date" in df.columns and end_date:
                df = df[df["announce_date"] <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_performance_forecast for {symbol}", e)
            return pd.DataFrame()

    def get_performance_express(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """业绩快报

        东方财富页面: https://data.eastmoney.com/bbsj/202003/yjkb.html
        API: https://datacenter.eastmoney.com/securities/api/data/v1/get
        """

        self._require_available()
        try:
            # stock_yjkb_em 需要日期参数
            report_date = self._to_report_date(end_date)
            df = (
                ak.stock_yjkb_em(date=report_date)
                if report_date
                else ak.stock_yjkb_em()
            )
            if df is None or df.empty:
                return pd.DataFrame()
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_performance_express for {symbol}", e)
            return pd.DataFrame()

    def get_institutional_research(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """机构调研

        东方财富页面: https://data.eastmoney.com/hsgt/index.html#lssj
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            # stock_jgdy_tj_em 使用日期参数，不支持 symbol 过滤
            from ..core.config import DEFAULT_EARLIEST_DATE_YMD

            date_str = (
                self._normalize_date(start_date)
                if start_date
                else DEFAULT_EARLIEST_DATE_YMD
            )
            df = ak.stock_jgdy_tj_em(date=date_str)
            if df is None or df.empty:
                return pd.DataFrame()
            # 按 symbol 过滤
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_institutional_research for {symbol}", e)
            return pd.DataFrame()

    # ==================== 9. 板块与概念 ====================

    def get_concept_list(self) -> pd.DataFrame:
        """概念板块列表

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#concept_board
        API: https://push2.eastmoney.com/api/qt/clist/get
        """

        self._require_available()
        try:
            df = ak.stock_board_concept_name_em()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_concept_list", e)
            return pd.DataFrame()

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        """概念成分股

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#concept_board
        API: https://push2.eastmoney.com/api/qt/clist/get
        """

        self._require_available()
        try:
            df = ak.stock_board_concept_cons_em(symbol=concept_code)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_concept_constituents for {concept_code}", e)
            return pd.DataFrame()

    def get_stock_industry(self, symbol: str) -> dict:
        """个股行业信息

        使用同花顺行业板块成分股获取个股所属行业。
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            with _network_timeout(15.0):
                df = call_with_timeout(ak.stock_board_industry_cons_ths, 15.0, symbol=ak_symbol)
            if df is None or df.empty:
                info = self.get_stock_info(symbol)
                info["concept"] = []
                return info
            col_map = {
                "板块名称": "industry",
                "股票代码": "symbol",
                "股票简称": "name",
            }
            df = self._normalize_df_columns(df, col_map)
            result = {"symbol": symbol}
            if "industry" in df.columns:
                result["industry"] = df["industry"].iloc[0] if len(df) > 0 else None
            if "name" in df.columns:
                result["name"] = df["name"].iloc[0] if len(df) > 0 else None
            info = self.get_stock_info(symbol)
            result.setdefault("industry", info.get("industry"))
            result.setdefault("name", info.get("name"))
            result["concept"] = []
            return result
        except Exception as e:
            # 此处**故意不做 RETRYABLE 上抛**：下面是走第二条数据路径的真实
            # fallback（改用 get_stock_info 取行业/名称），不是"把错误当成
            # 没数据"。上抛会跳过这条 fallback。见
            # docs/plans/data_layer_workplan_20260729.md Phase 2.1 复审。
            log_api_error(f"get_stock_industry for {symbol}", e)
            info = self.get_stock_info(symbol)
            info["concept"] = []
            return info

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        """股票更名

        东方财富页面: https://data.eastmoney.com/gpzy/nameChange.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get

        当前实现：stock_change_name_em 已从 akshare >=1.18 中移除，
        改用 stock_info_sz_change_name（深市全量）和 stock_info_change_name（新浪）作为替代。
        """

        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            code = symbol.rsplit(".", maxsplit=1)[-1] if "." in symbol else symbol
            code = code.zfill(6)

            with _network_timeout(30.0):
                df = call_with_timeout(ak.stock_info_sz_change_name, timeout=30.0)
            if df is not None and not df.empty:
                df_sym = df[df["证券代码"].astype(str).str.zfill(6) == code]
                if not df_sym.empty:
                    df = df_sym.rename(
                        columns={
                            "变更日期": "date",
                            "变更前全称": "old_name",
                            "变更后全称": "new_name",
                            "证券代码": "symbol",
                        }
                    )
                    keep_cols = [
                        c
                        for c in ["date", "old_name", "new_name", "symbol"]
                        if c in df.columns
                    ]
                    if "date" in keep_cols:
                        df = df[keep_cols]
                        df["date"] = pd.to_datetime(df["date"], errors="coerce")
                        df = df.set_index("date")
                        return df.sort_index()

            with _network_timeout(30.0):
                df = call_with_timeout(
                    ak.stock_info_change_name, timeout=30.0, symbol=ak_symbol
                )
            if df is None or df.empty or len(df) < 2:
                return pd.DataFrame()
            rows = []
            for i in range(len(df) - 1):
                rows.append(
                    {
                        "old_name": df.iloc[i]["name"],
                        "new_name": df.iloc[i + 1]["name"],
                        "symbol": code,
                    }
                )
            return pd.DataFrame(rows) if rows else pd.DataFrame()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_name_history for {symbol}", e)
            return pd.DataFrame()

    def get_st_stocks(self) -> list[str]:
        """ST股票列表

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#hs_a_board
        API: https://82.push2.eastmoney.com/api/qt/clist/get
        """

        self._require_available()
        try:
            df = ak.stock_zh_a_st_em()
            if df is None or df.empty:
                return []
            code_col = None
            for col in df.columns:
                if "代码" in col or "code" in col.lower():
                    code_col = col
                    break
            if code_col is None:
                return []
            codes = df[code_col].tolist()
            return [self._normalize_symbol(c) for c in codes if c]
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_st_stocks", e)
            return []

    # ==================== 10. 基金与可转债 ====================

    def get_etf_list(self) -> pd.DataFrame:
        """ETF列表

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#fund_etf
        API: https://88.push2.eastmoney.com/api/qt/clist/get
        """

        self._require_available()
        try:
            df = ak.fund_etf_category_sina()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_etf_list", e)
            return pd.DataFrame()

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """ETF历史行情

        东方财富页面: https://quote.eastmoney.com/sz159707.html
        API: https://push2his.eastmoney.com/api/qt/stock/kline/get
        """

        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            sd = start_date or "20200101"
            ed = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")

            df = ak.fund_etf_hist_em(
                symbol=ak_symbol, period="daily", start_date=sd, end_date=ed
            )

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "日期": "date",
                "开盘": "open",
                "最高": "high",
                "最低": "low",
                "收盘": "close",
                "成交量": "volume",
                "成交额": "amount",
            }

            df = self._normalize_df_columns(df, col_map)

            keep_cols = [c for c in col_map.values() if c in df.columns]
            if "date" not in keep_cols:
                return pd.DataFrame()
            df = df[keep_cols]
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            if df.empty:
                return pd.DataFrame()

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_etf_hist for {symbol}", e)
            return pd.DataFrame()

    def get_fund_nav(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """基金净值

        东方财富页面: https://fundf10.eastmoney.com/jjjz_511280.html
        API: https://api.fund.eastmoney.com/f10/lsjz
        """

        self._require_available()
        try:
            fund_code = self._normalize_symbol(symbol)
            with _network_timeout(15.0):
                df = call_with_timeout(ak.fund_etf_fund_info_em, 15.0, fund=fund_code)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "净值日期": "date",
                "单位净值": "nav",
                "累计净值": "acc_nav",
                "日增长率": "change_pct",
            }
            df = self._normalize_df_columns(df, col_map)
            keep_cols = [c for c in col_map.values() if c in df.columns]
            if "date" not in keep_cols:
                return pd.DataFrame()
            df = df[keep_cols]
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(df, ["nav", "acc_nav", "change_pct"])
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_fund_nav for {symbol}", e)
            return pd.DataFrame()

    def get_convert_bond_list(self) -> pd.DataFrame:
        """可转债列表

        东方财富页面: https://data.eastmoney.com/kzz/default.html
        API: https://data.eastmoney.com/kzz/default.html
        """

        self._require_available()
        try:
            df = ak.bond_cb_jsl()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_convert_bond_list", e)
            return pd.DataFrame()

    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """可转债历史行情"""
        self._require_available()
        try:
            symbol_code = self._normalize_symbol(symbol)
            df = ak.bond_cb_adj_logs_jsl(symbol=symbol_code)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_convert_bond_hist for {symbol}", e)
            return pd.DataFrame()

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        """基金持仓

        东方财富页面: https://fundf10.eastmoney.com/ccmx_000001.html
        API: https://fundf10.eastmoney.com/FundArchivesDatas.aspx
        """

        self._require_available()
        try:
            from ..core.config import DEFAULT_FUND_PORTFOLIO_YEAR

            date_str = DEFAULT_FUND_PORTFOLIO_YEAR
            df = ak.fund_portfolio_hold_em(symbol=fund_code, date=date_str)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_fund_portfolio for {fund_code}", e)
            return pd.DataFrame()

    def get_lof_list(self) -> pd.DataFrame:
        """LOF基金列表

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#fund_lof
        API: https://88.push2.eastmoney.com/api/qt/clist/get
        """

        self._require_available()
        try:
            df = ak.fund_lof_spot_em()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_lof_list", e)
            return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        """全量公募基金列表（暂不支持）

        AKShare 没有全量公募基金 API 支持。
        """
        logger.warning(
            "AKShare does not support get_fund_list (no public fund list API)"
        )
        return pd.DataFrame()

    # ==================== 11. 宏观扩展 ====================

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """CPI数据"""
        return self.get_macro_indicator("cpi", start_date, end_date)

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """PPI数据"""
        self._require_available()
        try:
            df = ak.macro_china_ppi()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"月份": "date", "当月": "ppi_mom", "当月同比增长": "ppi_yoy"}
            df = self._normalize_df_columns(df, col_map)
            keep = [c for c in col_map.values() if c in df.columns]
            df = df[keep]
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["ppi_mom", "ppi_yoy"])
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_ppi_data", e)
            return pd.DataFrame()

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """PMI指数"""
        self._require_available()
        try:
            df = ak.macro_china_pmi()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"月份": "date", "统计数据": "pmi"}
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_pmi_index", e)
            return pd.DataFrame()

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """M2货币供应量"""
        self._require_available()
        try:
            df = ak.macro_china_money_supply()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "月份": "date",
                "M2(亿元)": "m2",
                "M1(亿元)": "m1",
                "M0(亿元)": "m0",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_m2_supply", e)
            return pd.DataFrame()

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """GDP数据 - 从累积值推算单季GDP及环比

        使用 macro_china_gdp() 获取累积GDP数据。
        月份列格式如 "2025年第1-2季度"(累积), "2025年第1季度"(单季)。
        从累积值推算单季GDP及同比/环比增速。

        Schema: gdp (单季), gdp_yoy (单季同比), gdp_qoq (季调环比)
        """
        self._require_available()
        try:
            df = ak.macro_china_gdp()
            if df is None or df.empty:
                return pd.DataFrame()

            gdp_col = "国内生产总值-绝对值"
            yoy_col = "国内生产总值-同比增长"

            # 解析季度字符串
            import re

            def _parse_q(q_str: str):
                m = re.match(r"(\d{4})年第1(?:-(\d))?季度", str(q_str))
                if not m:
                    return None
                year = int(m.group(1))
                if m.group(2):
                    return year, int(m.group(2)), False  # cumulative
                return year, 1, True  # individual quarter

            df["_parsed"] = df["季度"].apply(_parse_q)
            df = df[df["_parsed"].notna()].copy()
            df["year"] = df["_parsed"].apply(lambda x: x[0])
            df["q_end"] = df["_parsed"].apply(lambda x: x[1])
            df["is_individual"] = df["_parsed"].apply(lambda x: x[2])
            df = df.sort_values(["year", "q_end"])

            # 从累积值推算单季GDP
            df["cumulative_gdp"] = pd.to_numeric(df[gdp_col], errors="coerce")
            df["prev_cumulative"] = df.groupby("year")["cumulative_gdp"].shift(1)
            # Q1: 直接用单季值; Q2-Q4: 当期累积 - 上期累积
            df["gdp"] = df.apply(
                lambda r: (
                    r["cumulative_gdp"]
                    if r["q_end"] == 1
                    else r["cumulative_gdp"] - (r["prev_cumulative"] or 0)
                ),
                axis=1,
            )

            # 同比: API返回的是累积同比，单季同比需要从单季值计算
            # 此处直接使用API返回的同比值（命名以累积GDP为准）
            df["gdp_yoy"] = pd.to_numeric(df[yoy_col], errors="coerce")

            # 计算环比 (gdp_qoq): 本季单季GDP / 上季单季GDP - 1
            df["gdp_qoq"] = df["gdp"].pct_change() * 100

            # 设置日期为季度末
            month_map = {1: 3, 2: 6, 3: 9, 4: 12}
            df["date"] = df.apply(
                lambda r: (
                    pd.Timestamp(year=r["year"], month=month_map[r["q_end"]], day=1)
                    + pd.offsets.MonthEnd(0)
                ),
                axis=1,
            )
            df = df.set_index("date").sort_index()
            df.index = pd.DatetimeIndex(df.index)

            result = df[["gdp", "gdp_yoy", "gdp_qoq"]]

            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_gdp", e)
            return pd.DataFrame()

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """黄金价格 - COMEX国际金价(USD) + 上海金交所(CNY)

        Schema: gold_price_usd, gold_price_cny, gold_change_pct
        - gold_price_usd: COMEX黄金期货收盘价 (futures_foreign_hist("GC"))
        - gold_change_pct: 基于COMEX收盘价的涨跌幅
        - gold_price_cny: 上海金交所早盘/晚盘均价 (spot_golden_benchmark_sge)
        """
        self._require_available()
        try:
            # 1. COMEX 国际金价 (USD)
            df_us = ak.futures_foreign_hist(symbol="GC")
            if df_us is None or df_us.empty:
                return pd.DataFrame()
            df_us = df_us.rename(columns={"date": "date", "close": "gold_price_usd"})
            df_us["date"] = pd.to_datetime(df_us["date"], errors="coerce")
            df_us = df_us.set_index("date").sort_index()
            df_us.index = pd.DatetimeIndex(df_us.index)
            df_us = self._to_numeric_cols(df_us, ["gold_price_usd"])
            df_us["gold_change_pct"] = df_us["gold_price_usd"].pct_change() * 100

            # 2. 上金所人民币金价
            df_cn = ak.spot_golden_benchmark_sge()
            if df_cn is not None and not df_cn.empty:
                col_map = {
                    "交易时间": "date",
                    "晚盘价": "evening_price",
                    "早盘价": "morning_price",
                }
                df_cn = self._normalize_df_columns(df_cn, col_map)
                df_cn["date"] = pd.to_datetime(df_cn["date"], errors="coerce")
                df_cn = df_cn.set_index("date").sort_index()
                df_cn.index = pd.DatetimeIndex(df_cn.index)
                df_cn = self._to_numeric_cols(df_cn, ["evening_price", "morning_price"])
                df_cn["gold_price_cny"] = df_cn[
                    ["morning_price", "evening_price"]
                ].mean(axis=1)
                # 合并国际 + 国内
                result = df_us.join(df_cn[["gold_price_cny"]], how="left")
            else:
                result = df_us
                result["gold_price_cny"] = pd.NA

            # 只保留 schema 标准列
            schema_cols = ["gold_price_usd", "gold_price_cny", "gold_change_pct"]
            for c in schema_cols:
                if c not in result.columns:
                    result[c] = pd.NA
            result = result[schema_cols]

            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_gold_price", e)
            return pd.DataFrame()

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """原油价格 - WTI原油期货 (futures_foreign_hist CL)

        Schema: crude_oil_price, crude_oil_change_pct
        - crude_oil_price: WTI原油期货收盘价 (美元/桶)
        - crude_oil_change_pct: 基于收盘价的涨跌幅
        """
        self._require_available()
        try:
            df = ak.futures_foreign_hist(symbol="CL")
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"date": "date", "close": "crude_oil_price"})
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(df, ["crude_oil_price"])
            df["crude_oil_change_pct"] = df["crude_oil_price"].pct_change() * 100
            # 只保留 schema 标准列
            result = df[["crude_oil_price", "crude_oil_change_pct"]]
            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            return result.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_crude_oil", e)
            return pd.DataFrame()

    _QVIX_MAP = {
        "50etf": "index_option_50etf_qvix",
        "300etf": "index_option_300etf_qvix",
        "500etf": "index_option_500etf_qvix",
        "1000index": "index_option_1000index_qvix",
        "cyb": "index_option_cyb_qvix",
    }

    def get_index_implied_vol(
        self,
        index: str = "300etf",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """期权隐含波动率指数（QVIX系列，国内版VIX）

        AKShare: index_option_{index}_qvix，如 index_option_300etf_qvix()
        Schema: implied_vol（列名未在受限网络环境下核实真实返回列，
        见下方 col_map 的防御式归一化；未命中列名时返回原始列，不丢数据）

        Args:
            index: 标的，可选 "50etf"/"300etf"/"500etf"/"1000index"/"cyb"
        """
        self._require_available()
        try:
            if index not in self._QVIX_MAP:
                logger.warning(
                    f"Unknown QVIX index: {index}, available: {list(self._QVIX_MAP.keys())}"
                )
                return pd.DataFrame()
            func = getattr(ak, self._QVIX_MAP[index], None)
            if func is None:
                return pd.DataFrame()
            df = func()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"date": "date", "收盘": "implied_vol", "qvix": "implied_vol", "close": "implied_vol"}
            df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date").sort_index()
                df.index = pd.DatetimeIndex(df.index)
                if start_date:
                    df = df[df.index >= pd.Timestamp(start_date)]
                if end_date:
                    df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_index_implied_vol {index}", e)
            return pd.DataFrame()

    def get_commodity_futures_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """国内商品期货日线数据

        AKShare: futures_hist_em (东方财富)
        symbol 格式: 品种中文名称 + "主连" 后缀, 如 "螺纹钢主连", "铁矿石主连"

        Returns: DataFrame with columns: open, high, low, close, volume, open_interest
        """
        self._require_available()
        try:
            sd = start_date.replace("-", "") if start_date else "20100101"
            ed = end_date.replace("-", "") if end_date else "20500101"
            with _network_timeout(15.0):
                df = call_with_timeout(
                    ak.futures_hist_em, 15.0,
                    symbol=symbol, period="daily", start_date=sd, end_date=ed
                )
            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "时间": "date",
                "开盘": "open",
                "最高": "high",
                "最低": "low",
                "收盘": "close",
                "成交量": "volume",
                "持仓量": "open_interest",
            }
            df = self._normalize_df_columns(df, col_map)
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"])
            df = df.set_index("date").sort_index()
            df.index = pd.DatetimeIndex(df.index)
            numeric_cols = ["open", "high", "low", "close", "volume", "open_interest"]
            existing_numeric = [c for c in numeric_cols if c in df.columns]
            df = self._to_numeric_cols(df, existing_numeric)
            result = df[existing_numeric]
            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_commodity_futures_daily({symbol})", e)
            return pd.DataFrame()

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """Shibor利率"""
        return self.get_macro_indicator("shibor", start_date, end_date)

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """社会融资规模增量

        优先使用 macro_china_new_financial_credit()（数据更新至 2026-03），
        回退到 macro_china_shrzgm()（仅到 2025-12，但有人民币贷款细分）。

        Schema: total_amount (当月社融增量), total_yoy (同比%), new_rmb_loans (人民币贷款)。

        月份列格式如 "2026年03月份" → 解析为月份第一天。
        """
        self._require_available()
        try:
            # 先尝试新 API（数据更新）
            with _network_timeout(15.0):
                df = call_with_timeout(ak.macro_china_new_financial_credit, 15.0)
            if df is not None and not df.empty:
                col_map = {
                    "月份": "date",
                    "当月": "total_amount",
                    "当月-同比增长": "total_yoy",
                }
                df = self._normalize_df_columns(df, col_map)
                # 解析 "2026年03月份" → 2026-03-01
                if "date" in df.columns:
                    df["date"] = (
                        df["date"]
                        .astype(str)
                        .str.replace("年", "-")
                        .str.replace("月份", "")
                        .str.strip()
                    )
                    df["date"] = pd.to_datetime(df["date"] + "-01", errors="coerce")
                    df = df.set_index("date")
                    df.index = pd.DatetimeIndex(df.index)
                df = self._to_numeric_cols(df, ["total_amount", "total_yoy"])
                df = df.sort_index()
                # 尝试用旧 API 补充 new_rmb_loans
                try:
                    with _network_timeout(15.0):
                        df_old = call_with_timeout(ak.macro_china_shrzgm, 15.0)
                    if df_old is not None and not df_old.empty:
                        old_map = {"月份": "date", "其中-人民币贷款": "new_rmb_loans"}
                        df_old = self._normalize_df_columns(df_old, old_map)
                        df_old["date"] = pd.to_datetime(
                            df_old["date"], format="%Y%m", errors="coerce"
                        )
                        df_old = df_old.set_index("date")
                        df_old.index = pd.DatetimeIndex(df_old.index)
                        df_old = self._to_numeric_cols(df_old, ["new_rmb_loans"])
                        df["new_rmb_loans"] = df_old["new_rmb_loans"].reindex(df.index)
                except Exception as e:
                    logger.debug("get_social_financing: reindex failed: %s", e)
                schema_cols = ["total_amount", "total_yoy", "new_rmb_loans"]
                for c in schema_cols:
                    if c not in df.columns:
                        df[c] = pd.NA
                df = df[[c for c in schema_cols if c in df.columns]]
            else:
                # 回退到旧 API
                with _network_timeout(15.0):
                    df = call_with_timeout(ak.macro_china_shrzgm, 15.0)
                if df is None or df.empty:
                    return pd.DataFrame()
                col_map = {
                    "月份": "date",
                    "社会融资规模增量": "total_amount",
                    "其中-人民币贷款": "new_rmb_loans",
                }
                df = self._normalize_df_columns(df, col_map)
                if "date" in df.columns:
                    df["date"] = pd.to_datetime(
                        df["date"], format="%Y%m", errors="coerce"
                    )
                    df = df.set_index("date")
                    df.index = pd.DatetimeIndex(df.index)
                df = self._to_numeric_cols(df, ["total_amount", "new_rmb_loans"])
                if "total_amount" in df.columns:
                    df["total_yoy"] = df["total_amount"].pct_change(periods=12) * 100
                schema_cols = ["total_amount", "total_yoy", "new_rmb_loans"]
                for c in schema_cols:
                    if c not in df.columns:
                        df[c] = pd.NA
                df = df[[c for c in schema_cols if c in df.columns]]

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_social_financing", e)
            return pd.DataFrame()

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """外贸数据 - 海关进出口

        使用 macro_china_hgjck() 获取出口/进口金额及同比增速。
        Schema: export_amount, export_yoy, import_amount, import_yoy, trade_balance

        月份列格式如 "2026年04月份" → 解析为月份第一天日期。
        """
        self._require_available()
        try:
            df = ak.macro_china_hgjck()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "月份": "date",
                "当月出口额-金额": "export_amount",
                "当月出口额-同比增长": "export_yoy",
                "当月进口额-金额": "import_amount",
                "当月进口额-同比增长": "import_yoy",
            }
            df = self._normalize_df_columns(df, col_map)
            keep = [c for c in col_map.values() if c in df.columns]
            df = df[keep] if keep else df
            # 解析"2026年04月份" → 2026-04-01
            if "date" in df.columns:
                df["date"] = df["date"].apply(
                    lambda x: (
                        str(x).replace("年", "-").replace("月份", "").replace("月", "")
                    )
                )
                df["date"] = pd.to_datetime(df["date"] + "-01", errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(df, [c for c in keep if c != "date"])
            # 计算贸易差额 = 出口 - 进口
            if "export_amount" in df.columns and "import_amount" in df.columns:
                df["trade_balance"] = df["export_amount"] - df["import_amount"]
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_foreign_trade", e)
            return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """人民币汇率中间价 - 5种主要货币

        使用 currency_boc_sina() 分别获取美元、欧元、英镑、日元、港元兑人民币中间价。
        Schema: usd_cny, eur_cny, gbp_cny, jpy_cny, hkd_cny
        注意: BOC返回的数值是100外币兑人民币，需除以100得到1外币兑人民币的汇率。
        """
        self._require_available()
        try:
            currencies = {
                "美元": "usd_cny",
                "欧元": "eur_cny",
                "英镑": "gbp_cny",
                "日元": "jpy_cny",
                "港币": "hkd_cny",
            }
            result = pd.DataFrame()
            for cur_name, col_name in currencies.items():
                try:
                    df_cur = ak.currency_boc_sina(
                        symbol=cur_name, start_date="20200101", end_date="20260511"
                    )
                    if df_cur is None or df_cur.empty:
                        continue
                    df_cur["date"] = pd.to_datetime(df_cur["日期"], errors="coerce")
                    df_cur = df_cur.set_index("date")
                    df_cur.index = pd.DatetimeIndex(df_cur.index)
                    df_cur[col_name] = (
                        pd.to_numeric(df_cur["央行中间价"], errors="coerce") / 100.0
                    )
                    if result.empty:
                        result = df_cur[[col_name]].copy()
                    else:
                        result = result.join(df_cur[[col_name]], how="outer")
                except Exception as e:
                    log_api_error(f"get_currency_exchange_rate({cur_name})", e)
                    continue

            if result.empty:
                return pd.DataFrame()

            result = result.sort_index()
            # 按日期过滤
            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_currency_exchange_rate", e)
            return pd.DataFrame()

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """批量宏观数据"""
        result = pd.DataFrame()
        for indicator in indicators:
            try:
                df = self.get_macro_indicator(indicator, start_date, end_date)
                if df is not None and not df.empty:
                    if result.empty:
                        result = df
                    else:
                        result = result.join(df, how="outer")
            except Exception as e:
                logger.debug(
                    "get_financial_indicator_ttm: failed for %s: %s", indicator, e
                )
        return result

    # ==================== 12. 股东深度 ====================

    def get_top_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """前十大股东

        东方财富页面: https://data.eastmoney.com/gpzy/shareholderData.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            symbol_code = self._normalize_symbol(symbol)

            if end_date:
                date_str = self._normalize_date(end_date)
            else:
                date_str = pd.Timestamp.today().strftime("%Y%m%d")

            df = ak.stock_gdfx_holding_detail_em(date=date_str)

            if df is None or df.empty:
                return pd.DataFrame()

            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]

            if df.empty:
                return pd.DataFrame()

            col_map = {
                "更新日期": "date",
                "股东名称": "shareholder_name",
                "持股数量": "hold_shares",
                "持股比例": "hold_ratio",
                "持股变化": "hold_change",
            }

            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_top_shareholders for {symbol}", e)
            return pd.DataFrame()

    def get_top10_float_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """前十大流通股东

        东方财富页面: https://data.eastmoney.com/gpzy/shareholderData.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            symbol_code = self._normalize_symbol(symbol)

            if end_date:
                date_str = self._normalize_date(end_date)
            else:
                date_str = pd.Timestamp.today().strftime("%Y%m%d")

            df = ak.stock_gdfx_free_holding_detail_em(date=date_str)

            if df is None or df.empty:
                return pd.DataFrame()

            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]

            if df.empty:
                return pd.DataFrame()

            col_map = {
                "更新日期": "date",
                "股东名称": "shareholder_name",
                "持股数量": "hold_shares",
                "持股比例": "hold_ratio",
                "持股变化": "hold_change",
            }

            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_top10_float_shareholders for {symbol}", e)
            return pd.DataFrame()

    def get_institution_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """机构持仓

        东方财富页面: https://data.eastmoney.com/gpzy/shareholderData.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            symbol_code = self._normalize_symbol(symbol)

            if end_date:
                date_str = end_date.replace("-", "")[:6]
            else:
                date_str = pd.Timestamp.today().strftime("%Y%m")[:6]

            df = ak.stock_fund_stock_holder(symbol=symbol_code)

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "报告期": "date",
                "机构数": "inst_count",
                "机构持股比例": "inst_hold_ratio",
                "机构持股数量": "inst_hold_shares",
                "机构持股变化": "inst_hold_change",
            }

            df = self._normalize_df_columns(df, col_map)

            keep_cols = [c for c in col_map.values() if c in df.columns]
            if "date" not in keep_cols:
                return pd.DataFrame()
            df = df[keep_cols]
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                [
                    "inst_count",
                    "inst_hold_ratio",
                    "inst_hold_shares",
                    "inst_hold_change",
                ],
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            if df.empty:
                return pd.DataFrame()

            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_institution_holdings for {symbol}", e)
            return pd.DataFrame()

    def get_shareholder_changes(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """股东变化

        东方财富页面: https://data.eastmoney.com/gpzy/shareholderData.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            symbol_code = self._normalize_symbol(symbol)
            df = ak.stock_shareholder_change_ths(symbol=symbol_code)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_shareholder_changes for {symbol}", e)
            return pd.DataFrame()

    # ==================== 28. 高管持股变动 ====================

    def get_management_holdings(self, symbol: str) -> pd.DataFrame:
        try:
            self._require_available()
            sym = self._normalize_symbol(symbol)
            df = ak.stock_ggcg_em(symbol=sym)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_management_holdings for {symbol}", e)
            return pd.DataFrame()

    # ==================== 29. ESG评级 ====================

    _ESG_MAP = {
        "sina": "stock_esg_rate_sina",
        "msci": "stock_esg_msci_sina",
        "rft": "stock_esg_rft_sina",
        "zd": "stock_esg_zd_sina",
        "hz": "stock_esg_hz_sina",
    }

    # 列名归一化：基于akshare同类接口的通用命名习惯归纳，未在受限网络环境下
    # 逐一核对5个ESG源的真实返回列（见 get_esg_rating 说明）。只重命名存在的列，
    # 未命中时保留原始列名，不会因归一化而丢数据。
    _ESG_COL_MAP = {
        "股票代码": "symbol",
        "证券代码": "symbol",
        "代码": "symbol",
        "股票简称": "name",
        "证券简称": "name",
        "名称": "name",
        "简称": "name",
        "ESG评级": "esg_rating",
        "评级": "esg_rating",
        "总评级": "esg_rating",
        "ESG得分": "esg_score",
        "ESG综合得分": "esg_score",
        "综合得分": "esg_score",
        "总分": "esg_score",
        "得分": "esg_score",
        "环境": "env_score",
        "环境得分": "env_score",
        "E": "env_score",
        "社会": "social_score",
        "社会得分": "social_score",
        "S": "social_score",
        "治理": "gov_score",
        "治理得分": "gov_score",
        "G": "gov_score",
    }

    def get_esg_rating(
        self, source: str = "sina", date: str | None = None
    ) -> pd.DataFrame:
        """获取ESG评级数据（全市场快照，不支持按 date 过滤）。

        Args:
            source: 评级来源，可选 "sina" / "msci" / "rft" / "zd" / "hz"
            date: 保留参数，仅用于与 event_live.fetch() 签名对齐，不影响返回内容

        Returns:
            DataFrame，尽力归一化出 symbol/name/esg_rating/esg_score/env_score/
            social_score/gov_score 列（命中与否取决于各源真实返回列名，见
            _ESG_COL_MAP 顶部注释的核实提醒），另附加 source/fetch_date 列。
            无法归一化的原始列会保留，不会丢失。
        """
        try:
            self._require_available()
            if source not in self._ESG_MAP:
                logger.warning(
                    f"Unknown ESG source: {source}, available: {list(self._ESG_MAP.keys())}"
                )
                return pd.DataFrame()
            func_name = self._ESG_MAP[source]
            func = getattr(ak, func_name, None)
            if func is None:
                return pd.DataFrame()
            with _network_timeout(15.0):
                df = call_with_timeout(func, 15.0)
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    k: v for k, v in self._ESG_COL_MAP.items() if k in df.columns
                }
            )
            if "symbol" in df.columns:
                df["symbol"] = df["symbol"].apply(self._normalize_symbol)
            df["source"] = source
            df["fetch_date"] = date or pd.Timestamp.today().strftime("%Y-%m-%d")
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_esg_rating {source}", e)
            return pd.DataFrame()

    # ==================== 30. 股本结构 ====================

    def get_share_structure(self, symbol: str) -> pd.DataFrame:
        try:
            self._require_available()
            from ..core.field_mapping import normalize_symbol

            try:
                out_symbol = normalize_symbol(symbol)
            except ValueError:
                out_symbol = symbol
            code = self._normalize_symbol(symbol)
            df = ak.stock_share_change_cninfo(
                symbol=code, start_date="19900101", end_date="20991231"
            )
            if df is None or df.empty:
                return pd.DataFrame()
            total = pd.to_numeric(df["总股本"], errors="coerce")
            parts = {
                "total": total,
                "circulating": pd.to_numeric(df["已流通股份"], errors="coerce"),
                "restricted": pd.to_numeric(df["流通受限股份"], errors="coerce"),
            }
            frames = []
            for share_type, count in parts.items():
                part = pd.DataFrame(
                    {
                        "symbol": out_symbol,
                        "fetch_date": pd.to_datetime(
                            df["变动日期"], errors="coerce"
                        ),
                        "share_type": share_type,
                        "share_count": count,
                        "share_ratio": count / total,
                    }
                )
                frames.append(part)
            result = pd.concat(frames, ignore_index=True)
            result = result.dropna(subset=["fetch_date", "share_count"])
            result["_source"] = "akshare"
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_share_structure for {symbol}", e)
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 新闻与事件数据 (NewsEventMixin)
    # ══════════════════════════════════════════════════════════════

    _NEWSFLASH_SOURCES = {
        "cls": lambda: ak.stock_info_global_cls(symbol="全部"),
        "em": lambda: ak.stock_info_global_em(),
        "sina": lambda: ak.stock_info_global_sina(),
        "futu": lambda: ak.stock_info_global_futu(),
        "ths": lambda: ak.stock_info_global_ths(),
    }

    def get_stock_news(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> pd.DataFrame:
        try:
            self._require_available()
            sym = self._normalize_symbol(symbol)
            df = ak.stock_news_em(symbol=sym)
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "发布时间": "pub_date",
                    "新闻标题": "title",
                    "新闻内容": "content",
                    "文章来源": "source",
                    "新闻链接": "url",
                }
            )
            df["symbol"] = sym
            df["pub_date"] = pd.to_datetime(
                df["pub_date"], errors="coerce"
            ).dt.normalize()
            df = df.dropna(subset=["pub_date"])
            if start_date:
                df = df[df["pub_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["pub_date"] <= pd.Timestamp(end_date)]
            if df.empty:
                return pd.DataFrame()
            return df.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_stock_news for {symbol}", e)
            return pd.DataFrame()

    def get_news_flash(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        sources: list[str] | None = None,
    ) -> pd.DataFrame:
        try:
            self._require_available()
            source_keys = sources or list(self._NEWSFLASH_SOURCES.keys())
            frames = []
            for key in source_keys:
                fn = self._NEWSFLASH_SOURCES.get(key)
                if fn is None:
                    continue
                try:
                    with _network_timeout(10.0):
                        df = call_with_timeout(fn, 10.0)
                except Exception:
                    continue
                if df is None or df.empty:
                    continue
                if key == "cls":
                    df = df.rename(
                        columns={
                            "发布日期": "pub_date",
                            "发布时间": "pub_time",
                            "标题": "title",
                            "内容": "content",
                        }
                    )
                elif key == "sina":
                    df = df.rename(columns={"时间": "pub_time", "内容": "content"})
                    df["title"] = df["content"]
                else:
                    df = df.rename(
                        columns={
                            "发布时间": "pub_date",
                            "标题": "title",
                            "摘要": "content",
                        }
                    )
                df["source_id"] = key
                df["source"] = {
                    "cls": "财联社",
                    "em": "东方财富",
                    "sina": "新浪财经",
                    "futu": "富途牛牛",
                    "ths": "同花顺",
                }.get(key, key)
                frames.append(df)
            if not frames:
                return pd.DataFrame()
            result = pd.concat(frames, ignore_index=True)
            for col in ["pub_date", "pub_time"]:
                if col in result.columns:
                    result[col] = pd.to_datetime(result[col], errors="coerce")
            if "pub_date" in result.columns:
                result["pub_date"] = result["pub_date"].dt.normalize()
                if start_date:
                    result = result[result["pub_date"] >= pd.Timestamp(start_date)]
                if end_date:
                    result = result[result["pub_date"] <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_news_flash", e)
            return pd.DataFrame()

    def get_analyst_report(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> pd.DataFrame:
        # akshare only supports per-symbol; batch not available
        if symbol is None:
            return pd.DataFrame()
        try:
            self._require_available()
            sym = self._normalize_symbol(symbol) if symbol else "000001"
            df = ak.stock_research_report_em(symbol=sym)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "股票代码": "symbol",
                "股票简称": "name",
                "报告名称": "title",
                "东财评级": "rating",
                "机构": "broker",
                "日期": "pub_date",
                "报告PDF链接": "url",
            }
            existing = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=existing)
            df["pub_date"] = pd.to_datetime(
                df["pub_date"], errors="coerce"
            ).dt.normalize()
            if start_date:
                df = df[df["pub_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["pub_date"] <= pd.Timestamp(end_date)]
            if df.empty:
                return pd.DataFrame()
            return df.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_analyst_report for {symbol}", e)
            return pd.DataFrame()

    def get_insider_trade(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._require_available()
            df = ak.stock_inner_trade_xq()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "股票代码": "symbol",
                "股票名称": "name",
                "变动日期": "trade_date",
                "变动人": "trader_name",
                "变动股数": "change_shares",
                "成交均价": "change_price",
                "变动后持股数": "hold_shares_after",
                "与董监高关系": "relation",
            }
            existing = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=existing)
            df["trade_date"] = pd.to_datetime(
                df["trade_date"], errors="coerce"
            ).dt.normalize()
            for col in ["change_shares", "change_price", "hold_shares_after"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            if symbol:
                sym = self._normalize_symbol(symbol)
                df = df[df["symbol"] == sym]
            if start_date:
                df = df[df["trade_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["trade_date"] <= pd.Timestamp(end_date)]
            df["change_type"] = df["change_shares"].apply(
                lambda x: "增持" if x > 0 else "减持" if x < 0 else "不变"
            )
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_insider_trade for {symbol}", e)
            return pd.DataFrame()

    def get_major_contract(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._require_available()
            sd = (start_date or "20180101").replace("-", "")
            ed = (end_date or pd.Timestamp.today().strftime("%Y%m%d")).replace("-", "")
            df = ak.stock_zdhtmx_em(start_date=sd, end_date=ed)
            if df is None or df.empty:
                return pd.DataFrame()
            date_col = (
                "公告日期"
                if "公告日期" in df.columns
                else ("签署日期" if "签署日期" in df.columns else None)
            )
            col_map = {
                "股票代码": "symbol",
                "股票简称": "name",
                "合同类型": "contract_type",
                "合同名称": "contract_name",
                "合同金额": "contract_amount",
                "占上年度营业收入比例": "revenue_ratio",
                "其他签署方": "counterpart",
            }
            if date_col:
                col_map[date_col] = "announce_date"
            existing = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=existing)
            if date_col:
                df["announce_date"] = pd.to_datetime(
                    df["announce_date"], errors="coerce"
                ).dt.normalize()
            for col in ["contract_amount", "revenue_ratio"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            if start_date:
                df = df[df["announce_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["announce_date"] <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_major_contract", e)
            return pd.DataFrame()

    def get_interactive_qa(self, symbol: str, limit: int = 100) -> pd.DataFrame:
        try:
            self._require_available()
            sym = self._normalize_symbol(symbol)
            frames = []
            try:
                with _network_timeout(10.0):
                    df_irm = call_with_timeout(ak.stock_irm_cninfo, 10.0, symbol=sym)
                if df_irm is not None and not df_irm.empty:
                    df_irm = df_irm.rename(
                        columns={
                            "问题": "question",
                            "回答内容": "answer",
                            "提问时间": "q_date",
                            "股票代码": "symbol",
                        }
                    )
                    df_irm["source"] = "irm"
                    frames.append(df_irm)
            except Exception:
                pass
            try:
                with _network_timeout(10.0):
                    df_sse = call_with_timeout(ak.stock_sns_sseinfo, 10.0, symbol=sym)
                if df_sse is not None and not df_sse.empty:
                    df_sse = df_sse.rename(
                        columns={
                            "问题": "question",
                            "回答": "answer",
                            "问题时间": "q_date",
                            "股票代码": "symbol",
                        }
                    )
                    df_sse["source"] = "sse"
                    frames.append(df_sse)
            except Exception:
                pass
            if not frames:
                return pd.DataFrame()
            result = pd.concat(frames, ignore_index=True)
            result["q_date"] = pd.to_datetime(
                result["q_date"], errors="coerce"
            ).dt.normalize()
            result = result.dropna(subset=["question"])
            return result.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_interactive_qa for {symbol}", e)
            return pd.DataFrame()

    def get_stock_hot_rank(self, date: str | None = None) -> pd.DataFrame:
        try:
            self._require_available()
            df = ak.stock_hot_rank_em()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "当前排名": "hot_rank",
                "代码": "symbol",
                "股票名称": "stock_name",
                "最新价": "price",
                "涨跌额": "change",
                "涨跌幅": "change_pct",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "symbol" in df.columns:
                df["symbol"] = df["symbol"].apply(self._normalize_symbol)
            if "date" not in df.columns:
                today = pd.Timestamp.today().strftime("%Y-%m-%d")
                df["date"] = today
            if date and "date" in df.columns:
                df = df[df["date"] == pd.Timestamp(date).strftime("%Y-%m-%d")]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_stock_hot_rank", e)
            return pd.DataFrame()

    def get_stock_announcement(
        self,
        symbol: str | None = None,
        category: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 500,
    ) -> pd.DataFrame:
        try:
            self._require_available()
            cat = category or "全部"
            if symbol:
                sym = self._normalize_symbol(symbol)
                df = ak.stock_individual_notice_report(
                    security=sym,
                    symbol="全部",
                    begin_date=start_date,
                    end_date=end_date,
                )
            else:
                date_str = (end_date or start_date or "20250101")[:10].replace("-", "")
                df = ak.stock_notice_report(symbol=cat, date=date_str)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "公告标题": "title",
                "公告类型": "category",
                "公告日期": "announce_date",
                "网址": "url",
            }
            existing = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=existing)
            if "announce_date" in df.columns:
                df["announce_date"] = pd.to_datetime(
                    df["announce_date"], errors="coerce"
                ).dt.normalize()
            if category and "category" in df.columns:
                df = df[df["category"] == category]
            if start_date and "announce_date" in df.columns:
                df = df[df["announce_date"] >= pd.Timestamp(start_date)]
            if end_date and "announce_date" in df.columns:
                df = df[df["announce_date"] <= pd.Timestamp(end_date)]
            return df.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error(f"get_stock_announcement for {symbol}", e)
            return pd.DataFrame()

    def get_eco_calendar(
        self, date: str | None = None, country: str | None = None
    ) -> pd.DataFrame:
        logger.warning("get_eco_calendar not available in AKShare; use Tushare")
        return pd.DataFrame()

    def _fetch_policy_news_fallback(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """通过 stock_news_main_cx 获取政策相关新闻作为回退。

        使用 Caixin 财新新闻，按标签过滤 policy 相关条目。
        """
        try:
            df = ak.stock_news_main_cx()
            if df is None or df.empty or "tag" not in df.columns:
                return pd.DataFrame()
            policy_tags = {"政策", "宏观", "时政", "监管", "行业"}
            mask = df["tag"].apply(lambda t: any(pt in str(t) for pt in policy_tags))
            result = df[mask].copy()
            if result.empty:
                return pd.DataFrame()
            result = result.rename(
                columns={
                    "tag": "ptype",
                    "summary": "title",
                    "url": "url",
                }
            )
            if "pub_date" in result.columns:
                result["pub_date"] = pd.to_datetime(
                    result["pub_date"], errors="coerce"
                ).dt.normalize()
            elif "url" in result.columns:
                # Caixin URL contains /YYYY-MM-DD/ date stamp
                extracted = result["url"].str.extract(r"/(\d{4}-\d{2}-\d{2})/")
                result["pub_date"] = pd.to_datetime(
                    extracted[0], errors="coerce"
                ).dt.normalize()
                # If no URL matched the pattern, all dates are NaT; fall back to today.
                if extracted[0].isna().all():
                    result["pub_date"] = pd.Timestamp.today().normalize()
                else:
                    result["pub_date"] = pd.Timestamp.today().normalize()
                    logger.warning("policy news fallback: no pub_date, using today")
            result["org"] = "财新"
            if start_date:
                result = result[result["pub_date"] >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result["pub_date"] <= pd.Timestamp(end_date)]
            return result[["pub_date", "title", "org", "ptype", "url"]]
        except Exception as e:
            logger.warning("_fetch_policy_news_fallback: %s", e)
            return pd.DataFrame()

    def get_policy_news(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        result = self._fetch_policy_news_fallback(start_date, end_date)
        if not result.empty:
            return result
        logger.warning("get_policy_news not available in AKShare; use Tushare")
        return pd.DataFrame()

    def get_news_sentiment_daily(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        from qdata.data.storage import StorageDataSource

        ds = StorageDataSource()
        return ds.get_news_sentiment_daily(
            symbol=symbol, start_date=start_date, end_date=end_date
        )

    def get_industry_news_sentiment(
        self,
        industry: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        from qdata.data.storage import StorageDataSource

        ds = StorageDataSource()
        return ds.get_industry_news_sentiment(
            industry=industry, start_date=start_date, end_date=end_date
        )

    def get_concept_sentiment(
        self,
        concept: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        from qdata.data.storage import StorageDataSource

        ds = StorageDataSource()
        return ds.get_concept_sentiment(
            concept=concept, start_date=start_date, end_date=end_date
        )

    def get_realtime_news(
        self, sources: list[str] | None = None, limit_per_source: int = 20
    ) -> pd.DataFrame:
        try:
            self._require_available()
            from .news.news_sentiment_pipeline import NewsSentimentPipeline

            pipeline = NewsSentimentPipeline()
            with _network_timeout(15.0):
                df = call_with_timeout(
                    pipeline.fetch_and_link, 15.0, limit_per_source=limit_per_source
                )
            return df if df is not None else pd.DataFrame()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_realtime_news", e)
            return pd.DataFrame()

    def get_realtime_hot(self) -> pd.DataFrame:
        try:
            self._require_available()
            sym = "SZ000665"
            df = ak.stock_hot_rank_detail_realtime_em(symbol=sym)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"时间": "date", "排名": "hot_rank"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            log_api_error("get_realtime_hot", e)
            return pd.DataFrame()


def init_akshare_data_source() -> None:
    """初始化 AKShare 数据源"""
    from .abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(AKShareDataSource())


# ==================== 更多备用数据源独立实现 ====================


def get_market_spot_em(
    date: str,
) -> pd.DataFrame:
    """通过东方财富获取全市场行情快照

    返回字段: symbol, name, close, change_pct, change, volume, amount,
              amplitude, high, low, open, prev_close, volume_ratio, turnover_rate,
              pe_ratio, pb_ratio, market_cap, circulating_market_cap, speed,
              change_5min, change_60d, change_ytd
    """
    try:
        with _network_timeout(15.0):
            df = call_with_timeout(ak.stock_zh_a_spot_em, 15.0)

        if df is None or df.empty:
            return pd.DataFrame()

        col_map = {
            "代码": "symbol",
            "名称": "name",
            "最新价": "close",
            "涨跌幅": "change_pct",
            "涨跌额": "change",
            "成交量": "volume",
            "成交额": "amount",
            "振幅": "amplitude",
            "最高": "high",
            "最低": "low",
            "今开": "open",
            "昨收": "prev_close",
            "量比": "volume_ratio",
            "换手率": "turnover_rate",
            "市盈率-动态": "pe_ratio",
            "市净率": "pb_ratio",
            "总市值": "market_cap",
            "流通市值": "circulating_market_cap",
            "涨速": "speed",
            "5分钟涨跌": "change_5min",
            "60日涨跌幅": "change_60d",
            "年初至今涨跌幅": "change_ytd",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        numeric_cols = [
            "close",
            "change_pct",
            "change",
            "volume",
            "amount",
            "amplitude",
            "high",
            "low",
            "open",
            "prev_close",
            "volume_ratio",
            "turnover_rate",
            "market_cap",
            "pe_ratio",
            "pb_ratio",
            "circulating_market_cap",
            "speed",
            "change_5min",
            "change_60d",
            "change_ytd",
        ]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if "symbol" in df.columns:
            df = df.set_index("symbol")

        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_market_spot_em failed: {e}")
        return pd.DataFrame()


def get_index_daily_tx(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
    count: int | None = None,
) -> pd.DataFrame:
    """通过腾讯 API 获取指数日线数据（备用）

    腾讯指数API返回: date, open, close, high, low, amount
    - amount: 成交额，单位是万元
    - 无 volume (成交量) 字段
    """
    try:
        code = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol
        prefix = "sh" if code.startswith("000") else "sz"
        tx_symbol = f"{prefix}{code}"

        with _network_timeout(15.0):
            df = call_with_timeout(ak.stock_zh_index_daily_tx, 15.0, symbol=tx_symbol)

        if df is None or df.empty:
            return pd.DataFrame()

        df = df.rename(
            columns={
                "date": "date",
                "open": "open",
                "close": "close",
                "high": "high",
                "low": "low",
            }
        )

        df["amount"] = df["amount"] * 10000
        df["volume"] = (
            (df["amount"] / df["close"].replace(0, float("nan"))).fillna(0).astype(int)
        )

        df["date"] = pd.to_datetime(df["date"])
        df = df.set_index("date")
        df.index = pd.DatetimeIndex(df.index)

        for col in ["open", "high", "low", "close", "volume", "amount"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]
        if count is not None and not df.empty:
            df = df.tail(count)

        return df.sort_index()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_index_daily_tx for {symbol} failed: {e}")
        return pd.DataFrame()


def get_index_components_sina(
    index_symbol: str,
    date: str,
) -> list[str]:
    """通过新浪获取指数成分股列表（主流指数专用）

    比通用 index_stock_cons 更稳定，覆盖沪深300/上证50/中证500等主流指数。
    """
    try:
        ak_symbol = (
            index_symbol.split(".", maxsplit=1)[0]
            if "." in index_symbol
            else index_symbol
        )

        df = ak.index_stock_cons_sina(symbol=ak_symbol)

        if df is None or df.empty:
            return []

        code_col = None
        for col in df.columns:
            if "代码" in col or "code" in col.lower() or "symbol" in col.lower():
                code_col = col
                break

        if code_col is None:
            return []

        codes = df[code_col].tolist()
        normalized = [
            c.split(".")[0] if isinstance(c, str) and "." in c else str(c)
            for c in codes
        ]
        return list(dict.fromkeys(normalized))
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_index_components_sina for {index_symbol} failed: {e}")
        return []


def get_index_components_csindex(
    index_symbol: str,
    date: str,
) -> list[str]:
    """通过中证指数获取指数成分股列表

    比新浪版本更可靠，尤其对中证系列指数。
    """
    try:
        ak_symbol = (
            index_symbol.split(".", maxsplit=1)[0]
            if "." in index_symbol
            else index_symbol
        )

        df = ak.index_stock_cons_csindex(symbol=ak_symbol)

        if df is None or df.empty:
            return []

        code_col = None
        for col in df.columns:
            if (
                "成分券代码" in col
                or "代码" in col
                or "code" in col.lower()
                or "symbol" in col.lower()
            ):
                code_col = col
                break

        if code_col is None:
            return []

        codes = df[code_col].tolist()
        normalized = [
            c.split(".")[0] if isinstance(c, str) and "." in c else str(c)
            for c in codes
        ]
        return list(dict.fromkeys(normalized))
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_index_components_csindex for {index_symbol} failed: {e}")
        return []


def get_industry_daily_em(
    industry_name: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过东方财富获取行业指数日线数据

    返回字段: date, open, high, low, close, volume, amount, change_pct
    """
    try:
        df_names = ak.stock_board_industry_name_em()

        if df_names is None or df_names.empty:
            return pd.DataFrame()

        name_col = "板块名称" if "板块名称" in df_names.columns else df_names.columns[0]
        matched = df_names[df_names[name_col] == industry_name]
        if matched.empty:
            for _, row in df_names.iterrows():
                if industry_name in str(row[name_col]):
                    matched = pd.DataFrame([row])
                    break

        if matched.empty:
            return pd.DataFrame()

        board_code = matched.iloc[0].get("板块代码", "")
        if not board_code:
            for col in matched.columns:
                if "代码" in col or "code" in col.lower():
                    board_code = str(matched[col].iloc[0])
                    break

        if not board_code:
            return pd.DataFrame()

        sd = start_date or "20200101"
        ed = end_date or "20500101"

        df_hist = ak.stock_board_industry_hist_em(
            symbol=board_code, start_date=sd, end_date=ed, period="日k", adjust=""
        )

        if df_hist is None or df_hist.empty:
            return pd.DataFrame()

        col_map = {
            "日期": "date",
            "开盘": "open",
            "最高": "high",
            "最低": "low",
            "收盘": "close",
            "成交量": "volume",
            "成交额": "amount",
            "涨跌幅": "change_pct",
        }

        df_hist = df_hist.rename(
            columns={k: v for k, v in col_map.items() if k in df_hist.columns}
        )
        if "date" not in df_hist.columns:
            return pd.DataFrame()

        df_hist["date"] = pd.to_datetime(df_hist["date"], errors="coerce")
        df_hist = df_hist.dropna(subset=["date"])
        df_hist = df_hist.set_index("date")
        df_hist.index = pd.DatetimeIndex(df_hist.index)

        for col in ["open", "high", "low", "close", "volume", "amount", "change_pct"]:
            if col in df_hist.columns:
                df_hist[col] = pd.to_numeric(df_hist[col], errors="coerce")

        if start_date:
            df_hist = df_hist[df_hist.index >= pd.Timestamp(start_date)]
        if end_date:
            df_hist = df_hist[df_hist.index <= pd.Timestamp(end_date)]

        return df_hist.sort_index() if not df_hist.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_industry_daily_em for {industry_name} failed: {e}")
        return pd.DataFrame()


def get_industry_list_em() -> list[str]:
    """通过东方财富获取行业分类列表"""
    try:
        df = ak.stock_board_industry_name_em()

        if df is None or df.empty:
            return []

        name_col = "板块名称" if "板块名称" in df.columns else df.columns[0]
        return df[name_col].dropna().unique().tolist()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_industry_list_em failed: {e}")
        return []


def get_dragon_tiger_list_sina(date: str) -> pd.DataFrame:
    """通过新浪获取龙虎榜明细

    返回字段: code, name, close, change_pct, turnover_rate, amount,
              net_inflow, buy_amount, sell_amount, reason
    """
    try:
        fmt_date = date.replace("-", "")
        df = ak.stock_lhb_detail_daily_sina(date=fmt_date)

        if df is None or df.empty:
            return pd.DataFrame()

        col_map = {
            "代码": "code",
            "名称": "name",
            "收盘价": "close",
            "涨跌幅": "change_pct",
            "换手率": "turnover_rate",
            "成交额": "amount",
            "龙虎榜净买额": "net_inflow",
            "龙虎榜买入额": "buy_amount",
            "龙虎榜卖出额": "sell_amount",
            "上榜原因": "reason",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_dragon_tiger_list_sina for {date} failed: {e}")
        return pd.DataFrame()


def get_restricted_release_sina(
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过新浪获取限售解禁数据"""
    try:
        sd = start_date.replace("-", "") if start_date else ""
        ed = end_date.replace("-", "") if end_date else ""

        df = ak.stock_restricted_release_queue_sina(start_date=sd, end_date=ed)

        if df is None or df.empty:
            return pd.DataFrame()

        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_restricted_release_sina failed: {e}")
        return pd.DataFrame()


def get_etf_list_em() -> pd.DataFrame:
    """通过东方财富获取ETF实时行情列表

    返回字段: 代码, 名称, 最新价, 涨跌幅, 成交量, 成交额, 开盘价, 最高价, 最低价, 昨收等
    """
    try:
        with _network_timeout(15.0):
            df = call_with_timeout(ak.fund_etf_spot_em, 15.0)

        if df is None or df.empty:
            return pd.DataFrame()

        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_etf_list_em failed: {e}")
        return pd.DataFrame()


def get_etf_hist_sina(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过新浪获取ETF历史行情

    返回字段: date, open, high, low, close, volume
    注意: 新浪ETF历史没有amount字段，volume单位是手
    """
    try:
        ak_symbol = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol
        prefix = (
            "sh" if ak_symbol.startswith("5") or ak_symbol.startswith("1") else "sz"
        )
        sina_symbol = f"{prefix}{ak_symbol}"

        sd = start_date.replace("-", "")[:8] if start_date else "20200101"
        ed = end_date.replace("-", "")[:8] if end_date else "20500101"

        df = call_akshare_in_subprocess("fund_etf_hist_sina", 20.0, symbol=sina_symbol)

        if df is None or df.empty:
            return pd.DataFrame()

        col_map = {
            "date": "date",
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "volume": "volume",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" not in df.columns:
            return pd.DataFrame()

        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df = df.dropna(subset=["date"])
        df = df.set_index("date")
        df.index = pd.DatetimeIndex(df.index)

        for col in ["open", "high", "low", "close", "volume"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]

        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_etf_hist_sina for {symbol} failed: {e}")
        return pd.DataFrame()


def get_name_history_sina(symbol: str) -> pd.DataFrame:
    """通过新浪获取股票更名历史

    主路径：stock_info_sz_change_name（深市全量，含日期）
    回退路径：stock_info_change_name（新浪单股，无日期）

    返回字段: date, old_name, new_name, symbol
    """
    try:
        ak_symbol = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol
        code = ak_symbol.zfill(6)

        with _network_timeout(30.0):
            df_all = call_with_timeout(ak.stock_info_sz_change_name, timeout=30.0)
        if df_all is not None and not df_all.empty:
            df_sym = df_all[df_all["证券代码"].astype(str).str.zfill(6) == code]
            if not df_sym.empty:
                df = df_sym.rename(
                    columns={
                        "变更日期": "date",
                        "变更前全称": "old_name",
                        "变更后全称": "new_name",
                        "证券代码": "symbol",
                    }
                )
                keep_cols = [
                    c
                    for c in ["date", "old_name", "new_name", "symbol"]
                    if c in df.columns
                ]
                if "date" in keep_cols:
                    df = df[keep_cols]
                    df["date"] = pd.to_datetime(df["date"], errors="coerce")
                    df = df.set_index("date")
                    df.index = pd.DatetimeIndex(df.index)
                    return df.sort_index()

        with _network_timeout(30.0):
            df = call_with_timeout(
                ak.stock_info_change_name, timeout=30.0, symbol=ak_symbol
            )
        if df is None or df.empty or len(df) < 2:
            return pd.DataFrame()

        rows = []
        for i in range(len(df) - 1):
            rows.append(
                {
                    "old_name": df.iloc[i]["name"],
                    "new_name": df.iloc[i + 1]["name"],
                    "symbol": code,
                }
            )
        return pd.DataFrame(rows) if rows else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_name_history_sina for {symbol} failed: {e}")
        return pd.DataFrame()


def get_concept_list_ths() -> pd.DataFrame:
    """通过同花顺获取概念板块列表

    返回字段: 板块代码, 板块名称, 涨跌幅, 领涨股票等
    """
    try:
        df = call_akshare_in_subprocess("stock_board_concept_info_ths", 20.0)

        if df is None or df.empty:
            return pd.DataFrame()

        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_concept_list_ths failed: {e}")
        return pd.DataFrame()


def get_margin_trading_detail(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过交易所明细获取融资融券数据

    比汇总版本更直接，不需要日期循环。
    返回字段: date, symbol, margin_balance, margin_buy, margin_repay,
              short_balance, short_sell, short_buy, short_repay
    """
    try:
        ak_symbol = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol
        is_sh = ak_symbol.startswith("6")

        if start_date and end_date:
            sd = start_date.replace("-", "")
            ed = end_date.replace("-", "")
        elif start_date:
            sd = start_date.replace("-", "")
            ed = pd.Timestamp.today().strftime("%Y%m%d")
        else:
            sd = (pd.Timestamp.today() - pd.Timedelta(days=30)).strftime("%Y%m%d")
            ed = pd.Timestamp.today().strftime("%Y%m%d")

        if is_sh:
            df = ak.stock_margin_detail_sse(start_date=sd, end_date=ed)
        else:
            df = ak.stock_margin_detail_szse(start_date=sd, end_date=ed)

        if df is None or df.empty:
            return pd.DataFrame()

        if "信用交易日期" in df.columns:
            df = df.rename(columns={"信用交易日期": "date"})
        elif "日期" in df.columns:
            df = df.rename(columns={"日期": "date"})

        if "标的证券代码" in df.columns:
            df = df.rename(columns={"标的证券代码": "symbol"})
        elif "证券代码" in df.columns:
            df = df.rename(columns={"证券代码": "symbol"})

        if "symbol" in df.columns:
            df = df[df["symbol"] == ak_symbol]

        if df.empty:
            return pd.DataFrame()

        col_map = {
            "融资余额": "margin_balance",
            "融资买入额": "margin_buy",
            "融资偿还额": "margin_repay",
            "融券余量": "short_balance",
            "融券卖出量": "short_sell",
            "融券卖出额": "short_sell_amount",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"])
            df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)

        numeric_cols = [
            "margin_balance",
            "margin_buy",
            "margin_repay",
            "short_balance",
            "short_sell",
            "short_sell_amount",
        ]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]

        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_margin_trading_detail for {symbol} failed: {e}")
        return pd.DataFrame()


def get_top_shareholders_top10(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过东方财富十大股东接口获取股东数据

    比 detail 版本更简洁，直接返回排名列表。
    返回字段: date, shareholder_name, hold_shares, hold_ratio, hold_change
    """
    try:
        symbol_code = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol

        if end_date:
            date_str = end_date.replace("-", "")
        else:
            date_str = pd.Timestamp.today().strftime("%Y%m%d")

        df = ak.stock_gdfx_top_10_em(symbol=symbol_code, date=date_str)

        if df is None or df.empty:
            return pd.DataFrame()

        col_map = {
            "更新日期": "date",
            "股东名称": "shareholder_name",
            "持股数": "hold_shares",
            "持股比例": "hold_ratio",
            "增减": "hold_change",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)

        for col in ["hold_shares", "hold_ratio", "hold_change"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]

        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_top_shareholders_top10 for {symbol} failed: {e}")
        return pd.DataFrame()


def get_top10_float_shareholders_top10(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过东方财富十大流通股东接口获取股东数据

    返回字段: date, shareholder_name, hold_shares, hold_ratio, hold_change
    """
    try:
        symbol_code = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol

        if end_date:
            date_str = end_date.replace("-", "")
        else:
            date_str = pd.Timestamp.today().strftime("%Y%m%d")

        df = ak.stock_gdfx_free_top_10_em(symbol=symbol_code, date=date_str)

        if df is None or df.empty:
            return pd.DataFrame()

        col_map = {
            "更新日期": "date",
            "股东名称": "shareholder_name",
            "持股数": "hold_shares",
            "持股比例": "hold_ratio",
            "增减": "hold_change",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)

        for col in ["hold_shares", "hold_ratio", "hold_change"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]

        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_top10_float_shareholders_top10 for {symbol} failed: {e}")
        return pd.DataFrame()


def get_stock_info_em(symbol: str) -> dict:
    """通过东方财富获取股票基本信息

    返回字段: name, industry, list_date, delist_date, special_name
    """
    try:
        ak_symbol = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol

        df = ak.stock_individual_info_em(symbol=ak_symbol)

        if df is None or df.empty:
            return {}

        info_dict = {}
        for _, row in df.iterrows():
            key = str(row.iloc[0]) if len(row) > 0 else ""
            value = str(row.iloc[1]) if len(row) > 1 else ""

            if "公司" in key or "名称" in key or "name" in key.lower():
                info_dict["name"] = value
            elif "行业" in key or "industry" in key.lower():
                info_dict["industry"] = value
            elif "上市" in key or "list" in key.lower():
                info_dict["list_date"] = value
            elif "退市" in key or "delist" in key.lower():
                info_dict["delist_date"] = value
            elif "ST" in key or "特殊" in key:
                info_dict["special_name"] = value

        info_dict.setdefault("name", None)
        info_dict.setdefault("industry", None)
        info_dict.setdefault("list_date", None)
        info_dict.setdefault("delist_date", None)
        info_dict.setdefault("special_name", None)

        return info_dict
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_stock_info_em for {symbol} failed: {e}")
        return {}


def get_social_financing_shrzgm(
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """通过社会融资规模接口获取社融数据

    比新增信贷更全面，包含社融总量。
    返回字段: date, shrzgm (社会融资规模)
    """
    try:
        df = ak.macro_china_shrzgm()

        if df is None or df.empty:
            return pd.DataFrame()

        col_map = {
            "月份": "date",
            "社会融资规模": "shrzgm",
            "社融增量": "shrzgm_increment",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)

        for col in ["shrzgm", "shrzgm_increment"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]

        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_social_financing_shrzgm failed: {e}")
        return pd.DataFrame()


def _is_py_mini_racer_broken() -> bool:
    """检测 py_mini_racer 在当前环境是否可用（ARM macOS / Python 3.12 常见崩溃）。

    只探测 MiniRacer() 构造 + trivial eval 不够：本环境实测构造和 trivial
    eval 均能成功，但真实的新浪日线解密调用仍会以 SIGSEGV 崩溃整个进程
    （C 级致命错误，无法被 except 捕获）。改为在子进程里做一次真实的代表性
    调用——段错误只会杀死子进程，父进程能安全地把这次探测判定为"broken"。
    """
    try:
        df = call_akshare_in_subprocess(
            "stock_zh_a_daily",
            15.0,
            symbol="sh600000",
            start_date="20260101",
            end_date="20260110",
            adjust="qfq",
        )
        return df is None
    except Exception as e:
        logger.warning("_py_mini_racer_check: %s", e)
        return True


# 缓存检测结果，避免重复检测
_PY_MINI_RACER_BROKEN = None


def get_stock_daily_sina(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
    count: int | None = None,
    adjust: AdjustType = "qfq",
) -> pd.DataFrame:
    """通过新浪获取股票日线行情（get_stock_daily 备用）

    底层调用 ak.stock_zh_a_daily（新浪证券）。
    新浪接口返回的数据需要 JS 解密（py_mini_racer），在 ARM macOS 等环境可能不可用，
    因此失败时自动回退到腾讯 ak.stock_zh_a_hist_tx。
    返回: date, open, high, low, close, volume, amount
    """
    global _PY_MINI_RACER_BROKEN
    if _PY_MINI_RACER_BROKEN is None:
        _PY_MINI_RACER_BROKEN = _is_py_mini_racer_broken()

    if isinstance(symbol, list):
        result: dict[str, pd.DataFrame] = {}
        with ThreadPoolExecutor(
            max_workers=min(len(symbol), 8),
            thread_name_prefix="sina_daily",
        ) as ex:
            fut_to_sym = {
                ex.submit(
                    get_stock_daily_sina, s, start_date, end_date, count, adjust
                ): s
                for s in symbol
            }
            for future in as_completed(fut_to_sym):
                s = fut_to_sym[future]
                try:
                    result[s] = future.result()
                except Exception as e:
                    log_api_error(f"get_stock_daily_sina batch for {s}", e)
                    result[s] = pd.DataFrame()
        return result

    code = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol

    # 1. 先尝试新浪（仅在 py_mini_racer 正常时）
    if not _PY_MINI_RACER_BROKEN:
        try:
            from ..core.market_rules import market_prefix

            prefix = market_prefix(symbol)
            sym = f"{prefix}{code}"
            adj = "" if adjust == "none" else adjust
            df = ak.stock_zh_a_daily(
                symbol=sym,
                start_date=(start_date or "19900101").replace("-", ""),
                end_date=(end_date or "20500101").replace("-", ""),
                adjust=adj,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "date": "date",
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" not in df.columns:
                return pd.DataFrame()
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"])
            df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            for col in ["open", "high", "low", "close", "volume", "amount"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None and not df.empty:
                df = df.tail(count)
            return df.sort_index() if not df.empty else pd.DataFrame()
        except Exception as e:
            log_api_error(f"get_stock_daily_sina (falling back to tx) for {symbol}", e)

    # 2. 回退到腾讯 ak.stock_zh_a_hist_tx（在当前环境 East Money 常 ConnectionError）
    # 注意：腾讯 API 返回的 "amount" 列实际是成交量（手），不是成交额
    try:
        from ..core.market_rules import market_prefix

        prefix = market_prefix(symbol)
        sym = f"{prefix}{code}"
        adj_map = {"qfq": "qfq", "hfq": "hfq", "none": ""}
        df = ak.stock_zh_a_hist_tx(
            symbol=sym,
            start_date=(start_date or "19000101").replace("-", ""),
            end_date=(end_date or "20500101").replace("-", ""),
            adjust=adj_map.get(adjust, ""),
        )
        if df is None or df.empty:
            return pd.DataFrame()
        # 将 "amount" 映射为 "volume"（腾讯API的 amount 实际是成交量：手）
        col_map = {
            "date": "date",
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "amount": "volume",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        if "date" not in df.columns:
            return pd.DataFrame()
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df = df.dropna(subset=["date"])
        df = df.set_index("date")
        df.index = pd.DatetimeIndex(df.index)
        for col in ["open", "high", "low", "close", "volume"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        if "volume" in df.columns:
            # 成交量（手）× 100 股/手 × 收盘价 = 成交额（元）
            df["amount"] = (df["volume"] * 100 * df["close"]).round(2)
        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]
        if count is not None and not df.empty:
            df = df.tail(count)
        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        log_api_error(f"get_stock_daily_sina fallback for {symbol}", e)
        return pd.DataFrame()


def get_stock_daily_tx(
    symbol: str,
    start_date: str | None = None,
    end_date: str | None = None,
    count: int | None = None,
    adjust: AdjustType = "qfq",
) -> pd.DataFrame:
    """通过腾讯获取股票日线行情（get_stock_daily 备用）

    底层调用 ak.stock_zh_a_hist_tx（腾讯证券）。
    注意：腾讯 API 返回的 "amount" 列实际是成交量（手），不是成交额。
    返回: date, open, high, low, close, volume, amount
    - volume: 从腾讯 API 的 "amount" 字段获取（实际是成交量：手）
    - amount: 通过 volume × 100 × close 推算（单位：元）
    """

    if isinstance(symbol, list):
        result: dict[str, pd.DataFrame] = {}
        with ThreadPoolExecutor(
            max_workers=min(len(symbol), 8),
            thread_name_prefix="tx_daily",
        ) as ex:
            fut_to_sym = {
                ex.submit(get_stock_daily_tx, s, start_date, end_date, count, adjust): s
                for s in symbol
            }
            for future in as_completed(fut_to_sym):
                s = fut_to_sym[future]
                try:
                    result[s] = future.result()
                except Exception as e:
                    log_api_error(f"get_stock_daily_tx batch for {s}", e)
                    result[s] = pd.DataFrame()
        return result

    try:
        from ..core.market_rules import market_prefix

        code = symbol.split(".", maxsplit=1)[0] if "." in symbol else symbol
        prefix = market_prefix(symbol)
        sym = f"{prefix}{code}"

        adj_map = {"qfq": "qfq", "hfq": "hfq", "none": ""}
        df = ak.stock_zh_a_hist_tx(
            symbol=sym,
            start_date=(start_date or "19000101").replace("-", ""),
            end_date=(end_date or "20500101").replace("-", ""),
            adjust=adj_map.get(adjust, ""),
        )
        if df is None or df.empty:
            return pd.DataFrame()
        # 腾讯 API 的 "amount" 实际是成交量（手），映射为 volume
        col_map = {
            "date": "date",
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "amount": "volume",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        if "date" not in df.columns:
            return pd.DataFrame()
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df = df.dropna(subset=["date"])
        df = df.set_index("date")
        df.index = pd.DatetimeIndex(df.index)
        for col in ["open", "high", "low", "close", "volume"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        if "volume" in df.columns:
            # 成交量（手）× 100 股/手 × 收盘价 = 成交额（元）
            df["amount"] = (df["volume"] * 100 * df["close"]).round(2)
        require_columns(df, "open", "high", "low", "close", "amount")
        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]
        if count is not None and not df.empty:
            df = df.tail(count)
        return df.sort_index() if not df.empty else pd.DataFrame()
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        log_api_error(f"get_stock_daily_tx for {symbol}", e)
        return pd.DataFrame()


def get_fund_name_em() -> pd.DataFrame:
    """通过东方财富获取公募基金全量列表

    Returns:
        DataFrame: 基金代码(基金代码)、基金简称(name)等
    """
    try:
        df = ak.fund_name_em()
        if df is None or df.empty:
            return pd.DataFrame()
        df = df[df["基金代码"].astype(str).str.len() == 6]
        df = df.rename(columns={"基金代码": "etf_code", "基金简称": "name"})
        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_fund_name_em failed: {e}")
        return pd.DataFrame()


def get_fund_individual_achievement_xq(code: str) -> pd.DataFrame:
    """通过雪球获取基金多周期业绩

    Returns:
        DataFrame: 多周期业绩数据（含区间收益、最大回撤、同类排名）
    """
    try:
        df = ak.fund_individual_achievement_xq(code)
        if df is None or df.empty:
            return pd.DataFrame()
        # 标准化列名：akshare 版本不同可能返回不同列名
        if "本产品最大回撒" in df.columns:
            df = df.rename(columns={"本产品最大回撒": "本产品最大回撤"})
        rename_map = {
            "self_max_draw_down": "本产品最大回撤",
            "self_annual_performance_list": "周期收益同类排名",
            "self_nav": "本产品区间收益",
            "self_nav_rank": "周期收益同类排名",
        }
        existing_renames = {k: v for k, v in rename_map.items() if k in df.columns}
        if existing_renames:
            df = df.rename(columns=existing_renames)
        return df
    except Exception as e:
        if classify_error(e) is ErrorType.RETRYABLE:
            raise
        logger.error(f"get_fund_individual_achievement_xq for {code} failed: {e}")
        return pd.DataFrame()


SOURCE_SPEC = SourceSpec(
    name="akshare",
    adapter_type=AKShareDataSource,
    bindings=(
        SourceBinding(contract="ah_premium", priority=0, method="get_ah_premium"),
        SourceBinding(contract="analyst_forecast", priority=1001, method="get_analyst_forecast", role="backup"),
        SourceBinding(contract="analyst_report", priority=0, method="get_analyst_report"),
        SourceBinding(contract="commodity_futures_daily", priority=0, method="get_commodity_futures_daily"),
        SourceBinding(contract="dragon_tiger_detail", priority=0, method="get_dragon_tiger_summary"),
        SourceBinding(contract="finance_indicators", priority=0, method="get_finance_indicators"),
        SourceBinding(contract="financial_balance", priority=1001, method="get_financial", role="backup"),
        SourceBinding(contract="financial_cashflow", priority=1001, method="get_financial", role="backup"),
        SourceBinding(contract="financial_income", priority=1001, method="get_financial", role="backup"),
        SourceBinding(contract="get_below_net_asset_stat", priority=0),
        SourceBinding(contract="get_dividend_plan", priority=0),
        SourceBinding(contract="get_esg_rating", priority=0),
        SourceBinding(contract="get_index_implied_vol", priority=0),
        SourceBinding(contract="get_management_holdings", priority=0),
        SourceBinding(contract="get_market_anomalies", priority=0),
        SourceBinding(contract="get_new_high_low_stat", priority=0),
        SourceBinding(contract="get_peer_comparison", priority=0),
        SourceBinding(contract="get_realtime_hot", priority=0),
        SourceBinding(contract="get_stock_comment", priority=0),
        SourceBinding(contract="get_technical_ranking", priority=0),
        SourceBinding(contract="gold_price", priority=0, method="get_gold_price"),
        SourceBinding(contract="index_components", priority=1, method="get_index_components"),
        SourceBinding(contract="index_daily", priority=1000, method="get_index_daily", role="backup"),
        SourceBinding(contract="index_minute", priority=0, method="get_index_minute"),
        SourceBinding(contract="index_spot", priority=1, method="get_index_spot"),
        SourceBinding(contract="index_valuation", priority=1, method="get_index_valuation"),
        SourceBinding(contract="industry", priority=1, method="get_industry_classification"),
        SourceBinding(contract="insider_trade", priority=0, method="get_insider_trade"),
        SourceBinding(contract="institutional_research", priority=1, method="get_institutional_research"),
        SourceBinding(contract="get_interactive_qa", priority=0),
        SourceBinding(contract="limit_data", priority=1, method="get_limit_list"),
        SourceBinding(contract="macro_series", priority=2, method="get_macro_series"),
        SourceBinding(contract="major_contract", priority=0, method="get_major_contract"),
        SourceBinding(contract="margin_trading", priority=0, method="get_margin_trading"),
        SourceBinding(contract="name_history", priority=0, method="get_name_history"),
        SourceBinding(contract="news_flash", priority=0, method="get_news_flash"),
        SourceBinding(contract="share_structure", priority=0, method="get_share_structure"),
        SourceBinding(contract="st_history", priority=0, method="get_st_stocks"),
        SourceBinding(contract="stock_announcement", priority=0, method="get_stock_announcement"),
        SourceBinding(contract="stock_daily", priority=0, method="get_stock_daily"),
        SourceBinding(contract="stock_hot_rank", priority=0, method="get_stock_hot_rank"),
        SourceBinding(contract="stock_info", priority=1, method="get_stock_info"),
        SourceBinding(contract="stock_news", priority=0, method="get_stock_news"),
        SourceBinding(contract="stock_valuation", priority=0, method="get_valuation"),
    ),
    disabled_env="ANALYSIS_DISABLE_AKSHARE",
)


def create_source() -> AKShareDataSource:
    return AKShareDataSource()
