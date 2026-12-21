"""东方财富数据源实现

通过 AKShare 库调用东方财富（EastMoney）数据源的 API，
侧重：龙虎榜、涨跌停、资金流、北向深度、概念板块、可转债等。
"""

from __future__ import annotations

import logging
import re
import socket
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime

import akshare as ak
import pandas as pd
import requests

from ..core.field_mapping import VOLUME_ALIASES, get_optional_columns, require_columns
from ..core.utils import normalize_chinese_date
from ._error import call_akshare_in_subprocess, call_with_timeout, log_api_error
from ._registry import SourceBinding, SourceSpec
from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)
from .utils import bypass_proxy

logger = logging.getLogger(__name__)

_NETWORK_TIMEOUT = 10
_CIRCUIT_THRESHOLD = 5
_CIRCUIT_COOLDOWN = 300

# Stray Chinese column detection — used by get_financial to drop original Sina API
# columns after mapping to English names, preventing extra columns leaking into storage.
_CHINESE_RE = re.compile(r"[\u4e00-\u9fff]")


@contextmanager
def _network_timeout(seconds: float = _NETWORK_TIMEOUT):
    old = socket.getdefaulttimeout()
    socket.setdefaulttimeout(seconds)
    try:
        yield
    finally:
        socket.setdefaulttimeout(old)


def _parse_stock_count(raw: str) -> float:
    """解析中文格式股数，如 '25.47万' -> 254700, '1.44亿' -> 144000000"""
    if raw is None or pd.isna(raw) or not isinstance(raw, str):
        return 0.0
    raw = raw.strip()
    if not raw:
        return 0.0
    try:
        multiplier = 1.0
        if "万" in raw:
            multiplier = 10000.0
            raw = raw.replace("万", "")
        elif "亿" in raw:
            multiplier = 100000000.0
            raw = raw.replace("亿", "")
        return float(raw) * multiplier
    except (ValueError, TypeError):
        return 0.0


def _parse_change_shares(raw: str) -> float:
    """解析变动数量，如 '增持25.00万' -> 250000, '减持10.00万' -> -100000"""
    if raw is None or pd.isna(raw) or not isinstance(raw, str):
        return 0.0
    raw = raw.strip()
    if not raw:
        return 0.0
    sign = 1.0
    if raw.startswith("减持"):
        sign = -1.0
        raw = raw[2:]
    elif raw.startswith("增持"):
        raw = raw[2:]
    return sign * _parse_stock_count(raw)


class EastMoneyDataSource(AbstractDataSource):
    """东方财富数据源实现

    通过 AKShare 调用东方财富 API，侧重交易事件、板块概念、资金流等。
    """

    _szse_unavailable = False

    def __init__(self):
        self._available = self._check_import()
        self._daily_cache: dict[str, pd.DataFrame] = {}
        self._circuit_open_until: float = 0.0
        self._consecutive_failures: int = 0
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0
        self._probe_fail_reason: str = ""
        socket.setdefaulttimeout(_NETWORK_TIMEOUT)

    @staticmethod
    def _check_import() -> bool:
        try:
            import akshare  # noqa: F401
            return True
        except ImportError:
            return False

    def is_available(self) -> bool:
        if not self._available:
            self._probe_fail_reason = "akshare 未安装"
            return False
        if self._consecutive_failures >= _CIRCUIT_THRESHOLD:
            remaining = self._circuit_open_until - time.time()
            if remaining > 0:
                self._probe_fail_reason = (
                    f"熔断中：连续失败 {self._consecutive_failures} 次，"
                    f"{remaining:.0f}s 后恢复探测"
                )
                return False
        now = time.time()
        if self._probe_ok is not None and (now - self._probe_last_time) < self._probe_ttl:
            return self._probe_ok
        try:
            from .utils import bypass_proxy

            _urls = [
                ("https://push2ex.eastmoney.com/getStockFenShi",
                 {"pagesize": "1", "page": "1", "code": "000001"}),
                ("https://push2.eastmoney.com/api/qt/clist/get",
                 {"pn": "1", "pz": "1", "fs": "m:0+t:6", "fields": "f2"}),
            ]
            self._probe_ok = False
            last_err = ""
            for url, params in _urls:
                try:
                    with bypass_proxy():
                        r = requests.get(
                            url, params=params,
                            headers={"User-Agent": "Mozilla/5.0"},
                            timeout=5,
                        )
                        if r.status_code == 200 and "data" in r.json():
                            self._probe_ok = True
                            break
                        last_err = f"HTTP {r.status_code} from {url}"
                except Exception as e:
                    last_err = f"{type(e).__name__} from {url}: {str(e)[:120]}"
                    continue
            if not self._probe_ok:
                self._probe_fail_reason = f"网络探测失败: {last_err}"
        except Exception as e:
            self._probe_ok = False
            self._probe_fail_reason = f"探测异常: {type(e).__name__}: {str(e)[:120]}"
        self._probe_last_time = now
        return self._probe_ok

    def _require_available(self):
        if not self.is_available():
            msg = f"EastMoneyDataSource 不可用：{self._probe_fail_reason or '原因未知'}"
            from qdata.core.exceptions import DataSourceUnavailableError

            raise DataSourceUnavailableError(msg)

    def _safe_ak_call(fn, *args, **kwargs):
        with _network_timeout():
            return fn(*args, **kwargs)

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
        # 如果传入日期是未来，调整到当前日期
        date = min(date, today)

        year = date.year
        month = date.month
        # 返回上一个已完成的报告期（当前季度可能还没结束）
        # 报表截止日：Q1=4/30, Q2=8/31, Q3=10/31, 年报=次年4/30
        if month <= 3:
            return f"{year - 1}0930"
        if month <= 6:
            return f"{year}0331"  # Q2 可能还没结束，返回 Q1
        if month <= 9:
            return f"{year}0630"
        return f"{year}0930"

    def _set_datetime_index(
        self, df: pd.DataFrame, date_col: str = "date"
    ) -> pd.DataFrame:
        if df is None or df.empty:
            return pd.DataFrame()
        df = df.copy()
        if date_col in df.columns:
            df[date_col] = normalize_chinese_date(df[date_col])
        return super()._set_datetime_index(df, date_col)

    def _estimate_start_date(self, count: int) -> str | None:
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
            logger.debug("_estimate_start_date: calendar check failed: %s", e)
        start_dt = pd.Timestamp(end_date) - pd.offsets.BDay(count * 2)
        return start_dt.strftime("%Y-%m-%d")

    def _warn_non_trading_day(self, date_str: str) -> None:
        try:
            dt = pd.Timestamp(date_str)
            cal = self.get_trading_calendar(
                start_date=(dt - pd.Timedelta(days=7)).strftime("%Y-%m-%d"),
                end_date=(dt + pd.Timedelta(days=7)).strftime("%Y-%m-%d"),
            )
            if len(cal) > 0 and dt not in cal:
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
        except Exception:
            pass

    def _exchange_prefix(self, symbol: str) -> str:
        from ..core.market_rules import market_prefix

        return market_prefix(symbol)

    def _fetch_daily_from_tencent(
        self,
        symbol: str,
        start_date: str = None,
        end_date: str = None,
        count: int = None,
    ) -> pd.DataFrame:
        tencent_symbol = (
            f"{self._exchange_prefix(symbol)}{self._normalize_symbol(symbol)}"
        )
        url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
        fetch_count = max(count or 120, 500)
        params = {"param": f"{tencent_symbol},day,,,{fetch_count},qfq"}
        headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"}
        try:
            with bypass_proxy():
                r = requests.get(url, params=params, headers=headers, timeout=8)
            r.raise_for_status()
            data = r.json()
            rows_raw = data.get("data", {}).get(tencent_symbol, {}).get("qfqday", [])
            rows = [r[:6] for r in rows_raw]
            if not rows:
                return pd.DataFrame()
            df = pd.DataFrame(
                rows, columns=["date", "open", "close", "high", "low", "volume"]
            )
            for col in ["open", "close", "high", "low", "volume"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            # 腾讯 API 的成交量单位为手（1手=100股），×100 转换为股后计算成交额(元)
            df["volume"] = df["volume"] * 100
            df["amount"] = (df["volume"] * df["close"]).round(2)
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date").sort_index()
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            logger.debug("tencent fallback: %s", e)
            return pd.DataFrame()

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """日线行情，使用东方财富 API，失败时 fallback 到腾讯行情

        东方财富页面: https://quote.eastmoney.com/concept/sh603777
        API: https://push2his.eastmoney.com/api/qt/stock/kline/get
        腾讯: https://web.ifzq.gtimg.cn/appstock/app/fqkline/get
        """
        self._require_available()
        if isinstance(symbol, list):
            result = {}
            for s in symbol:
                try:
                    result[s] = self.get_stock_daily(
                        s, start_date, end_date, count, adjust
                    )
                    time.sleep(0.1)
                except Exception as e:
                    log_api_error(f"get_stock_daily_batch for {s}", e)
                    result[s] = pd.DataFrame()
            return result
        now = time.time()
        circuit_open = self._circuit_open_until > now

        try:
            if circuit_open:
                raise ConnectionError(
                    f"eastmoney circuit breaker open ({self._consecutive_failures} failures)"
                )
            if count is not None and start_date is None and end_date is None:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
                start_date = self._estimate_start_date(count)
            if end_date is not None:
                self._warn_non_trading_day(end_date)
            ak_symbol = self._normalize_symbol(symbol)
            adj = "" if adjust == "none" else adjust

            cache_key = f"{symbol}:{end_date}:{count}:{adjust}"
            cached = self._daily_cache.get(cache_key)
            if cached is not None:
                return cached

            df = pd.DataFrame()
            with _network_timeout():
                df = ak.stock_zh_a_hist(
                    symbol=ak_symbol,
                    period="daily",
                    start_date=self._normalize_date(start_date)
                    if start_date
                    else "19900101",
                    end_date=self._normalize_date(end_date) if end_date else "20500101",
                    adjust=adj,
                )
            if df is not None and not df.empty:
                col_map = {
                    "日期": "date",
                    "开盘": "open",
                    "最高": "high",
                    "最低": "low",
                    "收盘": "close",
                    "成交量": "volume",
                    "成交额": "amount",
                    "换手率": "turnover_rate",
                    "涨跌幅": "change_pct",
                }
                df = self._normalize_df_columns(df, col_map)
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(
                    df,
                    [
                        "open",
                        "high",
                        "low",
                        "close",
                        "volume",
                        "amount",
                        "turnover_rate",
                        "change_pct",
                    ],
                )
                if start_date:
                    df = df[df.index >= pd.Timestamp(start_date)]
                if end_date:
                    df = df[df.index <= pd.Timestamp(end_date)]
                if count is not None:
                    df = df.tail(count)
                require_columns(df, "open", "high", "low", "close", "amount")
                vol_col = get_optional_columns(df, list(VOLUME_ALIASES))
                if vol_col is not None and vol_col != "volume":
                    df = df.rename(columns={vol_col: "volume"})
                if "volume" in df.columns:
                    df["volume"] = df["volume"] * 100
                if "turnover_rate" in df.columns:
                    df["turnover_rate"] = df["turnover_rate"] / 100.0
                df = df.sort_index()
                self._daily_cache[cache_key] = df
                self._consecutive_failures = 0
                return df
        except Exception as e:
            log_api_error(f"get_stock_daily for {symbol}", e)

        # EastMoney API failed — always try Tencent fallback
        logger.warning(
            "eastmoney daily API failed, falling back to Tencent for %s", symbol
        )
        cache_key = f"{symbol}:{end_date}:{count}"
        df = self._fetch_daily_from_tencent(symbol, start_date, end_date, count)
        if not df.empty:
            self._daily_cache[cache_key] = df
            self._consecutive_failures = 0
            return df
        self._consecutive_failures += 1
        if self._consecutive_failures >= _CIRCUIT_THRESHOLD:
            self._circuit_open_until = time.time() + _CIRCUIT_COOLDOWN
            logger.error(
                "circuit breaker OPEN for %ds after %d consecutive failures",
                _CIRCUIT_COOLDOWN,
                self._consecutive_failures,
            )
        return pd.DataFrame()

    def get_stock_minute(
        self, symbol: str, date: str, freq: MinuteFreq = "5min"
    ) -> pd.DataFrame:
        cache_key = f"min_{symbol}:{date}:{freq}"
        cached = self._daily_cache.get(cache_key)
        if cached is not None:
            return cached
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
            self._daily_cache[cache_key] = df
            return df
        except Exception as e:
            log_api_error(f"get_stock_minute for {symbol}", e)
            return pd.DataFrame()

    def get_call_auction(self, symbol: str, date: str) -> pd.DataFrame:
        """集合竞价

        从腾讯财经分笔API取第一页（包含集合竞价成交记录）。
        AKShare 的 `stock_zh_a_tick_tx_js` 会遍历全部分页，对活跃标的耗时过长
        （100+ HTTP 请求），故改为直接 HTTP 请求取第 0 页，仅返回集合竞价时段
        （09:25-09:30, 14:57-15:00）的成交记录，匹配后索引。

        东方财富页面: https://gu.qq.com
        API: https://web.sqt.gtimg.cn/q=sh600519
        """
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            if not code:
                return pd.DataFrame()
            from ..core.market_rules import market_prefix

            prefix = market_prefix(symbol)
            tx_symbol = f"{prefix}{code}"

            # 直接 HTTP 请求，只取第 0 页（含集合竞价），避免 AKShare 遍历全部分页
            url = "http://stock.gtimg.cn/data/index.php"
            params = {"appn": "detail", "action": "data", "c": tx_symbol, "p": 0}
            r = requests.get(url, params=params, timeout=10)
            r.raise_for_status()

            text_data = r.text
            if "=" not in text_data:
                return pd.DataFrame()

            # 解析响应：v_detail_data_XXXX=[0,"rec1|rec2|..."]
            bracket_idx = text_data.find("[")
            if bracket_idx < 0:
                return pd.DataFrame()

            # 安全解析 JavaScript 数组字面量
            import ast

            arr_text = text_data[bracket_idx:].rstrip().rstrip(";")
            arr = ast.literal_eval(arr_text)
            if not isinstance(arr, (list, tuple)) or len(arr) < 2:
                return pd.DataFrame()

            records_str = str(arr[1])
            records = records_str.split("|")

            rows = []
            for rec in records:
                parts = rec.split("/")
                if len(parts) >= 6:
                    t = parts[1]
                    # 只保留集合竞价时段（开盘 < 09:30，收盘 > 14:57）
                    if t < "09:30:00" or t > "14:57:00":
                        rows.append({
                            "成交时间": t,
                            "成交价格": parts[2],
                            "成交量": parts[4],
                            "成交金额": parts[5],
                            "性质": parts[6] if len(parts) > 6 else "",
                        })

            if not rows:
                return pd.DataFrame()

            df = pd.DataFrame(rows)
            col_map = {
                "成交时间": "time",
                "成交价格": "price",
                "成交量": "volume",
                "成交金额": "amount",
                "性质": "trade_type",
            }
            df = self._normalize_df_columns(df, col_map)
            df["datetime"] = pd.to_datetime(date + " " + df["time"].astype(str))
            df = df.set_index("datetime")
            df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(df, ["price", "volume", "amount"])
            return df.sort_index()
        except Exception as e:
            log_api_error(f"get_call_auction for {symbol} on {date}", e)
            return pd.DataFrame()

    # ==================== 2. 估值数据 ====================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """估值数据

        东方财富页面: https://data.eastmoney.com/gzfx/detail/300766.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        if isinstance(symbol, list):
            result = {}
            max_workers = min(16, len(symbol))

            def fetch_one(sym: str) -> tuple:
                try:
                    df = self.get_valuation(sym, start_date, end_date)
                    return sym, df
                except Exception as e:
                    log_api_error(f"get_valuation_batch for {sym}", e)
                    return sym, pd.DataFrame()

            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {executor.submit(fetch_one, s): s for s in symbol}
                for future in as_completed(futures):
                    sym, df = future.result()
                    result[sym] = df
            return result
        try:
            ak_symbol = self._normalize_symbol(symbol)
            df = ak.stock_value_em(symbol=ak_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "数据日期": "date",
                "总市值": "market_cap",
                "流通市值": "circulating_market_cap",
                "PE(TTM)": "pe_ratio",
                "市净率": "pb_ratio",
                "市销率": "ps_ratio",
                "市现率": "pcf_ratio",
                "PEG": "peg_ratio",
                "总股本": "total_shares",
                "流通股本": "circulating_shares",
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
                    "pe_ratio",
                    "pb_ratio",
                    "ps_ratio",
                    "pcf_ratio",
                    "peg_ratio",
                    "market_cap",
                    "circulating_market_cap",
                    "total_shares",
                    "circulating_shares",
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
            log_api_error(f"get_valuation for {symbol}", e)
            return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """指数估值

        东方财富页面: https://data.eastmoney.com/xxpl/index.html
        API: https://datacenter.eastmoney.com/securities/api/data/v1/get
        """
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(index_symbol)
            from ..core.config import INDEX_NAME_MAP

            index_name = INDEX_NAME_MAP.get(norm_symbol, norm_symbol)

            # 如果本地映射表没有，尝试动态查找
            if index_name == norm_symbol:
                try:
                    info_df = ak.index_stock_info()
                    if info_df is not None and not info_df.empty:
                        matched = info_df[info_df["index_code"] == norm_symbol]
                        if not matched.empty:
                            index_name = matched["display_name"].iloc[0]
                except Exception:
                    pass

            try:
                df_pe = ak.stock_index_pe_lg(symbol=index_name)
            except Exception as e:
                logger.warning(f"stock_index_pe_lg 失败: {index_name}, {e}")
                df_pe = pd.DataFrame()
            try:
                df_pb = ak.stock_index_pb_lg(symbol=index_name)
            except Exception as e:
                logger.warning(f"stock_index_pb_lg 失败: {index_name}, {e}")
                df_pb = pd.DataFrame()
            if df_pe.empty and df_pb.empty:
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
            pe_pb_cols = [
                "pe",
                "pb",
                "pe_static",
                "pe_static_equal_weight",
                "pe_static_median",
                "pe_ttm_equal_weight",
                "pe_ttm_median",
                "pb_equal_weight",
                "pb_median",
            ]
            result = self._to_numeric_cols(
                result, [c for c in pe_pb_cols if c in result.columns]
            )
            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            if result.empty:
                return pd.DataFrame()
            return result.sort_index()
        except Exception as e:
            log_api_error(f"get_index_valuation for {index_symbol}", e)
            return pd.DataFrame()

    # ==================== 3. 财务数据 ====================

    def get_financial(
        self, symbol: str, table: FinancialTable, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(symbol)
            sina_symbol = (
                f"sh{norm_symbol}"
                if norm_symbol.startswith("6")
                else f"sz{norm_symbol}"
            )
            table_map = {
                "income": "利润表",
                "balance": "资产负债表",
                "cashflow": "现金流量表",
            }
            sina_table = table_map.get(table)
            if sina_table is None:
                logger.error(f"未知的财务报表类型: {table}")
                return pd.DataFrame()
            with bypass_proxy():
                df = ak.stock_financial_report_sina(
                    stock=sina_symbol, symbol=sina_table
                )
            if df is None or df.empty:
                return pd.DataFrame()
            if "报告日" in df.columns:
                df = df.rename(columns={"报告日": "date"})
                df = self._set_datetime_index(df, "date")
            if period == "annual":
                df = df[df.index.month == 12]
            elif period == "ttm":
                df = df.tail(4)
            if df.empty:
                return pd.DataFrame()
            exclude_cols = {
                "数据源",
                "是否审计",
                "公告日期",
                "币种",
                "类型",
                "更新日期",
            }
            for col in df.columns:
                if col not in exclude_cols:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            if table == "income":
                field_map = {
                    "净利润": "net_profit",
                    "归属于母公司股东的净利润": "net_profit_parent",
                    "归母净利润": "net_profit_parent",
                    "营业总收入": "total_revenue",
                    "营业收入": "operating_revenue",
                    "利润总额": "total_profit",
                    "营业利润": "operating_profit",
                    "营业成本": "operating_cost",
                    "营业总成本": "total_operating_cost",
                    "销售费用": "sale_expense",
                    "管理费用": "admin_expense",
                    "财务费用": "financial_expense",
                    "研发费用": "research_expense",
                    "基本每股收益": "eps",
                    "稀释每股收益": "diluted_eps",
                    "所得税费用": "income_tax_expense",
                    "扣除非经常性损益后的净利润": "adjusted_net_profit",
                    "利息支出": "interest_expense",
                    "利息收入": "interest_income",
                    "营业外收入": "non_operating_income",
                    "营业外支出": "non_operating_expense",
                    "公允价值变动收益": "fair_value_change_income",
                    "投资收益": "invest_income",
                    "少数股东损益": "minority_interest",
                    "经营活动净收益": "operate_net_income",
                    "总股本": "total_shares",
                    "资产减值损失": "asset_impairment_loss",
                }
                for old, new in field_map.items():
                    if old in df.columns:
                        df[new] = df[old]
            elif table == "balance":
                field_map = {
                    "资产总计": "total_assets",
                    "负债合计": "total_liabilities",
                    "所有者权益(或股东权益)合计": "total_equity",
                    "股东权益合计": "total_equity",
                    "所有者权益合计": "total_equity",
                    "归属于母公司股东权益合计": "equity_parent",
                    "流动资产合计": "current_assets",
                    "非流动资产合计": "non_current_assets",
                    "流动负债合计": "current_liabilities",
                    "非流动负债合计": "non_current_liabilities",
                    "存货": "inventory",
                    "应收账款": "accounts_receivable",
                    "应付账款": "accounts_payable",
                    "预付款项": "prepayments",
                    "货币资金": "cash_equivalents",
                    "固定资产": "fixed_assets",
                    "固定资产净额": "fixed_assets",
                    "固定资产合计": "fixed_assets",
                    "总股本": "total_shares",
                    "实收资本(或股本)": "total_shares",
                    "资本公积金": "capital_reserve",
                    "盈余公积金": "surplus_reserve",
                    "未分配利润": "undistributed_profit",
                    "长期借款": "long_term_debt",
                    "短期借款": "short_term_loan",
                    "应付债券": "bonds_payable",
                    "其他权益工具": "other_equity_instruments",
                    "在建工程": "construction_in_progress",
                    "无形资产": "intangible_assets",
                }
                for old, new in field_map.items():
                    if old in df.columns:
                        df[new] = df[old]
                if (
                    "current_liabilities" in df.columns
                    and "total_current_liabilities" not in df.columns
                ):
                    df["total_current_liabilities"] = df["current_liabilities"]
                if (
                    "current_assets" in df.columns
                    and "total_current_assets" not in df.columns
                ):
                    df["total_current_assets"] = df["current_assets"]
                if (
                    "non_current_liabilities" in df.columns
                    and "total_non_current_liabilities" not in df.columns
                ):
                    df["total_non_current_liabilities"] = df["non_current_liabilities"]
                if (
                    "non_current_assets" in df.columns
                    and "total_non_current_assets" not in df.columns
                ):
                    df["total_non_current_assets"] = df["non_current_assets"]
            elif table == "cashflow":
                field_map = {
                    "经营活动产生的现金流量净额": "operating_cf",
                    "投资活动产生的现金流量净额": "investing_cf",
                    "筹资活动产生的现金流量净额": "financing_cf",
                    "现金及现金等价物净增加额": "net_increase_cash",
                    "销售商品、提供劳务收到的现金": "goods_service_cash",
                    "支付给职工以及为职工支付的现金": "employee_cash",
                    "支付的各项税费": "tax_cash",
                }
                for old, new in field_map.items():
                    if old in df.columns:
                        df[new] = df[old]
            # Drop original Chinese columns (mapped to English above) so they
            # don't leak into storage as duplicate extras.
            df = df.drop(
                columns=[c for c in field_map if c in df.columns], errors="ignore"
            )
            # Drop the exclude_cols (data-source metadata) after numeric
            # conversion — they served their purpose during parsing.
            df = df.drop(columns=list(exclude_cols), errors="ignore")
            # Final whitelist: drop any remaining stray Chinese-named columns
            # (e.g. fields we didn't map, or new fields Sina adds in the future).
            _stray_chinese = [
                c
                for c in df.columns
                if isinstance(c, str) and _CHINESE_RE.search(c)
            ]
            if _stray_chinese:
                df = df.drop(columns=_stray_chinese, errors="ignore")
            return df.sort_index()
        except Exception as e:
            log_api_error(f"get_financial for {symbol}, table={table}", e)
            return pd.DataFrame()

    def get_finance_indicators(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """财务指标

        东方财富页面: https://emweb.securities.eastmoney.com/PC_HSF10/BusinessAnalysis/Index
        API: https://emweb.securities.eastmoney.com/PC_HSF10/BusinessAnalysis/PageAjax
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            start_year = "2015"
            if start_date:
                start_year = pd.Timestamp(start_date).strftime("%Y")
            with bypass_proxy():
                df = ak.stock_financial_analysis_indicator(
                    symbol=ak_symbol, start_year=start_year
                )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "日期": "date",
                "净资产收益率(%)": "roe",
                "总资产利润率(%)": "roa",
                "销售毛利率(%)": "gross_profit_margin",
                "销售净利率(%)": "net_profit_margin",
                "资产负债率(%)": "debt_to_asset",
                "流动比率": "current_ratio",
                "速动比率": "quick_ratio",
                "总资产周转率(次)": "asset_turnover",
                "存货周转率(次)": "inventory_turnover",
                "应收账款周转率(次)": "receivables_turnover",
                "摊薄每股收益(元)": "eps",
                "加权每股收益(元)": "eps_weighted",
                "每股收益_调整后(元)": "eps_adjusted",
                "扣除非经常性损益后的每股收益(元)": "eps_deducted",
                "基本每股收益(元)": "eps",
                "基本每股收益": "eps",
                "每股净资产(元)": "bps",
                "每股净资产": "bps",
                "营业总收入(元)": "revenue",
                "营业总收入": "revenue",
                "净利润(元)": "net_profit",
                "净利润": "net_profit",
            }
            df = self._normalize_df_columns(df, col_map)
            keep_cols = list(
                dict.fromkeys(c for c in col_map.values() if c in df.columns)
            )
            if "date" not in keep_cols:
                if "date" in df.columns:
                    keep_cols = ["date"] + keep_cols
                else:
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
                    "eps_weighted",
                    "eps_adjusted",
                    "eps_deducted",
                    "bps",
                    "revenue",
                    "net_profit",
                ],
            )

            # Convert percentage values from % to decimal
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
            log_api_error(f"get_finance_indicators for {symbol}", e)
            return pd.DataFrame()

    def get_dividend(self, symbol: str) -> pd.DataFrame:
        """分红数据

        东方财富页面: https://data.eastmoney.com/gpzy/nameChange.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            df = ak.stock_history_dividend_detail(symbol=ak_symbol, indicator="分红")
            if df is None or df.empty:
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
                    f"EastMoney get_dividend 缺少日期列: {symbol}, 可用列: {list(df.columns)}"
                )
                return pd.DataFrame()
            df = df[keep_cols]
            if "date" in df.columns:
                df = df.dropna(subset=["date"])
                df = self._set_datetime_index(df, "date")
            if df.empty:
                return pd.DataFrame()
            df = df[~df.index.duplicated(keep="last")]
            df = self._to_numeric_cols(
                df, ["cash_dividend", "stock_dividend", "stock_split"]
            )
            return df.sort_index()
        except Exception as e:
            log_api_error(f"get_dividend for {symbol}", e)
            return pd.DataFrame()

    # ==================== 4. 指数与行业 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """指数日线

        东方财富页面: https://quote.eastmoney.com/zz/2.000859.html
        API: https://push2his.eastmoney.com/api/qt/stock/kline/get

        CSI 指数 (000xxx/399xxx) 使用东财 stock_zh_index_daily_em，
        其余指数使用新浪 stock_zh_index_daily。
        """
        self._require_available()
        try:
            if count is not None and start_date is None and end_date is None:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
                start_date = self._estimate_start_date(count)
            if end_date is not None:
                self._warn_non_trading_day(end_date)
            ak_symbol = self._normalize_symbol(symbol)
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
                "open": "open",
                "最高": "high",
                "high": "high",
                "最低": "low",
                "low": "low",
                "收盘": "close",
                "close": "close",
                "成交量": "volume",
                "成交额": "amount",
                "涨跌幅": "change_pct",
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
                "change_pct",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            log_api_error(f"get_index_daily for {symbol}", e)
            return pd.DataFrame()

    def get_index_components(self, index_symbol: str, date: str) -> list[str]:
        """指数成分

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#hs_a_board
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(index_symbol)
            df = ak.index_stock_cons(symbol=ak_symbol)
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
            result = [
                self._normalize_symbol(c) if isinstance(c, str) and "." in c else str(c)
                for c in codes
            ]
            return list(dict.fromkeys(result))
        except Exception as e:
            log_api_error(f"get_index_components for {index_symbol}", e)
            return []

    def get_index_spot(
        self,
        symbol: str | None = None,
    ) -> pd.DataFrame:
        """指数实时行情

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
            log_api_error("get_index_spot", e)
            return pd.DataFrame()

    def get_index_minute(
        self,
        symbol: str,
        freq: MinuteFreq = "5min",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """指数分时行情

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
            log_api_error(f"get_index_minute for {symbol}", e)
            return pd.DataFrame()

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df_names = ak.stock_board_industry_name_ths()
            if df_names is None or df_names.empty:
                return pd.DataFrame()
            name_col = "name" if "name" in df_names.columns else df_names.columns[0]
            matched = df_names[df_names[name_col] == industry_name]
            if matched.empty:
                for _, row in df_names.iterrows():
                    if industry_name in str(row[name_col]):
                        matched = pd.DataFrame([row])
                        break
            if matched.empty:
                return pd.DataFrame()
            df_hist = ak.stock_board_industry_index_ths(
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
            log_api_error(f"get_industry_daily for {industry_name}", e)
            return pd.DataFrame()

    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        self._require_available()
        try:
            df = ak.stock_board_industry_name_ths()
            if df is None or df.empty:
                return []
            name_col = "name" if "name" in df.columns else df.columns[0]
            return df[name_col].dropna().unique().tolist()
        except Exception as e:
            log_api_error(f"get_industry_list for level={level}", e)
            return []

    def get_industry_classification(
        self, symbols: list[str], level: IndustryLevel = "sw_l1"
    ) -> pd.DataFrame:
        if isinstance(symbols, str):
            symbols = [symbols]
        self._require_available()
        try:
            rows = []
            for symbol in symbols:
                ak_symbol = self._normalize_symbol(symbol)
                try:
                    info = ak.stock_profile_cninfo(symbol=ak_symbol)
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
            log_api_error("get_industry_classification", e)
            return pd.DataFrame()

    # ==================== 5. 宏观与情绪 ====================

    def get_bond_yield(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """国债收益率

        东方财富页面: https://data.eastmoney.com/cjsj/zmgzsyl.html
        API: https://datacenter.eastmoney.com/api/data/get
        """
        self._require_available()
        try:
            df = ak.bond_zh_us_rate()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "日期": "date",
                "1年": "yield_1y",
                "5年": "yield_5y",
                "10年": "yield_10y",
                "30年": "yield_30y",
                "中国国债收益率2年": "yield_1y",
                "中国国债收益率5年": "yield_5y",
                "中国国债收益率10年": "yield_10y",
                "中国国债收益率30年": "yield_30y",
                "中国国债收益率10年-2年": "yield_spread_10_2",
                "中国GDP年增率": "cn_gdp_yoy",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            yield_cols = [
                c
                for c in ["yield_1y", "yield_2y", "yield_5y", "yield_10y", "yield_30y"]
                if c in df.columns
            ]
            df = self._to_numeric_cols(df, yield_cols)
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error("get_bond_yield", e)
            return pd.DataFrame()

    def get_market_spot(self, date: str) -> pd.DataFrame:
        """行情快照

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#hs_a_board
        API: https://82.push2.eastmoney.com/api/qt/clist/get
        """
        self._require_available()
        try:
            df = pd.DataFrame()
            with _network_timeout():
                df = ak.stock_zh_a_spot()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "code": "symbol",
                "代码": "symbol",
                "name": "name",
                "名称": "name",
                "trade": "close",
                "最新价": "close",
                "pricechange": "change_pct",
                "涨跌幅": "change_pct",
                "volume": "volume",
                "成交量": "volume",
                "amount": "amount",
                "成交额": "amount",
                "mktcap": "market_cap",
                "总市值": "market_cap",
                "nmc": "circulating_market_cap",
                "流通市值": "circulating_market_cap",
                "pe": "pe_ratio",
                "市盈率-动态": "pe_ratio",
                "pb": "pb_ratio",
                "市净率": "pb_ratio",
                "turnoverratio": "turnover_rate",
                "换手率": "turnover_rate",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._to_numeric_cols(
                df,
                [
                    "close",
                    "change_pct",
                    "volume",
                    "amount",
                    "market_cap",
                    "pe_ratio",
                    "pb_ratio",
                    "turnover_rate",
                ],
            )
            if "symbol" in df.columns:
                df = df.set_index("symbol")
            return df
        except Exception as e:
            log_api_error(f"get_market_spot for {date}", e)
            return pd.DataFrame()

    def get_money_flow(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """资金流向

        东方财富页面: https://data.eastmoney.com/gpzy/pledgeRatio.aspx
        API: https://push2.eastmoney.com/api/qt/stock/fflow/kline/get
        """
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
                "主力净流入-净占比": "net_inflow_ratio",
                "小单净流入-净额": "small_net_inflow",
                "小单净流入-净占比": "small_net_inflow_ratio",
                "中单净流入-净额": "medium_net_inflow",
                "中单净流入-净占比": "medium_net_inflow_ratio",
                "大单净流入-净额": "large_net_inflow",
                "大单净流入-净占比": "large_net_inflow_ratio",
                "超大单净流入-净额": "super_large_net_inflow",
                "超大单净流入-净占比": "super_large_net_inflow_ratio",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                [
                    "net_inflow",
                    "net_inflow_ratio",
                    "small_net_inflow",
                    "small_net_inflow_ratio",
                    "medium_net_inflow",
                    "medium_net_inflow_ratio",
                    "large_net_inflow",
                    "large_net_inflow_ratio",
                    "super_large_net_inflow",
                    "super_large_net_inflow_ratio",
                ],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error(f"get_money_flow for {symbol}", e)
            return pd.DataFrame()

    def get_north_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """北向资金

        东方财富页面: https://data.eastmoney.com/hsgt/index.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        try:
            df = ak.stock_hsgt_hist_em(symbol="北向资金")
            if df is None or df.empty:
                return pd.DataFrame()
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
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["net_inflow", "buy_amount", "sell_amount"])
            if start_date is not None:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date is not None:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error("get_north_money", e)
            return pd.DataFrame()

    def get_south_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """南向资金

        东方财富页面: https://data.eastmoney.com/hsgt/index.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        try:
            df = ak.stock_hsgt_hist_em(symbol="南向资金")
            if df is None or df.empty:
                return pd.DataFrame()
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
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["net_inflow", "buy_amount", "sell_amount"])
            if start_date is not None:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date is not None:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error("get_south_money", e)
            return pd.DataFrame()

    def get_north_money_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """北向持股

        东方财富页面: https://data.eastmoney.com/hsgtcg/list.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        try:
            # HK 代码不适合 eastmoney 的 _normalize_symbol (它仅支持 A 股 SH/SZ/BJ)
            # eastmoney 不支持 HK 个股北向持股(已自 2024-08-16 停更),直接返回空
            if symbol.upper().endswith(".HK"):
                return pd.DataFrame()
            ak_symbol = self._normalize_symbol(symbol)
            with bypass_proxy():
                df = ak.stock_hsgt_individual_em(symbol=ak_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "持股日期": "date",
                "日期": "date",
                "持股数量": "hold_shares",
                "持股市值": "hold_amount",
                "持股数量占A股百分比": "hold_ratio",
                "持股比例": "hold_ratio",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["hold_shares", "hold_ratio", "hold_amount"])
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error(f"get_north_money_holdings for {symbol}", e)
            return pd.DataFrame()

    def get_analyst_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """分析师预测

        东方财富页面: https://data.eastmoney.com/bbsj/202003/yjyg.html
        API: https://data.eastmoney.com/bbsj/202003/yjyg.html
        """
        self._require_available()
        try:
            norm_symbol = self._normalize_symbol(symbol)
            df = ak.stock_profit_forecast_ths(symbol=norm_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "年度": "year",
                "预测机构数": "num_analysts",
                "均值": "eps_mean",
                "最小值": "eps_min",
                "最大值": "eps_max",
            }
            df = self._normalize_df_columns(df, col_map)
            df["date"] = pd.Timestamp.today().normalize()
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["year", "num_analysts", "eps_mean", "eps_min", "eps_max"]
            )
            return df
        except Exception as e:
            log_api_error(f"get_analyst_forecast for {symbol}", e)
            return pd.DataFrame()

    def get_shareholder_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """股东数据

        东方财富页面: https://data.eastmoney.com/gpzy/detail.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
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
            df = self._set_datetime_index(df, "date")
            for pct_col in ("num_shareholders_change_pct", "period_change_pct"):
                if pct_col in df.columns:
                    df[pct_col] = (
                        df[pct_col]
                        .astype(str)
                        .str.replace("%", "")
                        .replace("nan", pd.NA)
                    )
                    df[pct_col] = pd.to_numeric(df[pct_col], errors="coerce")
            df = self._to_numeric_cols(
                df,
                [
                    "num_shareholders",
                    "num_shareholders_prev",
                    "num_shareholders_change",
                    "num_shareholders_change_pct",
                    "avg_hold_shares",
                    "avg_hold_value",
                    "market_cap",
                    "total_shares",
                ],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            log_api_error(f"get_shareholder_data for {symbol}", e)
            return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            if indicator_type.lower() == "shibor":
                df = ak.macro_china_shibor_all()
                date_col = "日期"
                val_col = "O/N-定价"
            elif indicator_type.lower() == "cpi":
                df = ak.macro_china_cpi()
                date_col = "月份"
                val_col = "当前值"
            elif indicator_type.lower() == "ppi":
                df = ak.macro_china_ppi()
                date_col = "月份"
                val_col = "今月"
            elif indicator_type.lower() == "pmi":
                df = ak.macro_china_pmi()
                date_col = "月份"
                val_col = "统计数据"
            elif indicator_type.lower() == "m2":
                df = ak.macro_china_money_supply()
                date_col = "月份"
                val_col = "M2(亿元)"
            elif indicator_type.lower() == "gdp":
                return self.get_gdp(start_date, end_date)
            elif indicator_type.lower() == "usd_cny":
                return self.get_currency_exchange_rate(start_date, end_date)
            elif indicator_type.lower() == "foreign_trade":
                return self.get_foreign_trade(start_date, end_date)
            elif indicator_type.lower() == "gold":
                return self.get_gold_price(start_date, end_date)
            elif indicator_type.lower() == "crude_oil":
                return self.get_crude_oil(start_date, end_date)
            else:
                logger.warning(f"Unsupported macro indicator: {indicator_type}")
                return pd.DataFrame()
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={date_col: "date", val_col: indicator_type})

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, [indicator_type])
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            log_api_error(f"get_macro_indicator for {indicator_type}", e)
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
            logger.warning("exchange_calendars not installed, falling back to weekday calendar")
            _start = start_date or "2018-01-01"
            _end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            sessions = pd.bdate_range(_start, _end)
            if count is not None and len(sessions) > count:
                sessions = sessions[-count:]
            return pd.DatetimeIndex(sessions)
        except Exception as e:
            log_api_error("get_trading_calendar", e)
            logger.warning("Falling back to weekday calendar due to error: %s", e)
            _start = start_date or "2018-01-01"
            _end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            sessions = pd.bdate_range(_start, _end)
            if count is not None and len(sessions) > count:
                sessions = sessions[-count:]
            return pd.DatetimeIndex(sessions)

    def get_stock_info(self, symbol: str) -> dict:
        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            info_df = ak.stock_profile_cninfo(symbol=ak_symbol)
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
            info_dict.setdefault("name", None)
            info_dict.setdefault("industry", None)
            info_dict.setdefault("list_date", None)
            info_dict.setdefault("delist_date", None)
            info_dict.setdefault("special_name", None)
            return info_dict
        except Exception as e:
            log_api_error(f"get_stock_info for {symbol}", e)
            return {}

    def get_ah_premium(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """AH股溢价

        东方财富页面: https://data.eastmoney.com/hk/hk_ah_comparison.html
        API: https://push2.eastmoney.com/api/qt/clist/get
        """
        self._require_available()
        try:
            df = ak.stock_zh_ah_spot_em()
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
            keep_cols = [
                c
                for c in ["a_symbol", "a_price", "h_price", "premium_rate"]
                if c in df.columns
            ]
            if not keep_cols:
                return pd.DataFrame()
            df = df[keep_cols]
            df = df.rename(columns={"a_symbol": "symbol"})
            df["date"] = pd.Timestamp.today().strftime("%Y-%m-%d")
            if symbol:
                sym = self._normalize_symbol(symbol)
                if "symbol" in df.columns:
                    df = df[df["symbol"] == sym]
            return df
        except Exception as e:
            log_api_error(f"get_ah_premium for {symbol}", e)
            return pd.DataFrame()

    def get_margin_trading(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """融资融券

        东方财富页面: https://data.eastmoney.com/rzrq/zhtjday.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """
        self._require_available()
        if not symbol.startswith("6") and EastMoneyDataSource._szse_unavailable:
            return pd.DataFrame()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            is_sh = ak_symbol.startswith("6")

            fmt_start = self._normalize_date(start_date) if start_date else None
            fmt_end = self._normalize_date(end_date) if end_date else None

            if is_sh:
                df = ak.stock_margin_sse(
                    start_date=fmt_start or "20000101", end_date=fmt_end or "20991231"
                )
            else:
                if start_date and end_date:
                    all_dates = self.get_trading_calendar(
                        start_date=start_date, end_date=end_date
                    )
                elif start_date:
                    end_approx = pd.Timestamp(start_date) + pd.Timedelta(days=90)
                    all_dates = self.get_trading_calendar(
                        start_date=start_date, end_date=end_approx.strftime("%Y%m%d")
                    )
                elif end_date:
                    start_approx = pd.Timestamp(end_date) - pd.Timedelta(days=90)
                    all_dates = self.get_trading_calendar(
                        start_date=start_approx.strftime("%Y%m%d"), end_date=end_date
                    )
                else:
                    end_approx = pd.Timestamp.today()
                    start_approx = end_approx - pd.Timedelta(days=365)
                    all_dates = self.get_trading_calendar(
                        start_date=start_approx.strftime("%Y%m%d"),
                        end_date=end_approx.strftime("%Y%m%d"),
                    )
                if all_dates.empty:
                    return pd.DataFrame()
                all_data = []
                for d in all_dates:
                    date_str = d.strftime("%Y%m%d")
                    if EastMoneyDataSource._szse_unavailable:
                        break
                    try:
                        df = ak.stock_margin_szse(date=date_str)
                        if df is not None and not df.empty:
                            all_data.append(df)
                    except Exception as e:
                        EastMoneyDataSource._szse_unavailable = True
                        logger.debug(
                            "get_margin_trading: szse fetch failed for %s: %s",
                            date_str,
                            e,
                        )
                        continue
                    time.sleep(0.1)
                if not all_data:
                    return pd.DataFrame()
                df = pd.concat(all_data, ignore_index=True)

            col_map = {
                "信用交易日期": "date",
                "日期": "date",
                "融资余额": "margin_balance",
                "融资买入额": "margin_buy",
                "融资偿还额": "margin_repay",
                "融券余量": "short_balance",
                "融券卖出量": "short_sell",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(
                df,
                [
                    "margin_balance",
                    "margin_buy",
                    "margin_repay",
                    "short_balance",
                    "short_sell",
                ],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            log_api_error(f"get_margin_trading for {symbol}", e)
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
            fmt_date = self._normalize_date(date)
            df = ak.stock_lhb_detail_em(start_date=fmt_date, end_date=fmt_date)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "收盘价": "close",
                "涨跌幅": "change_pct",
                "换手率": "turnover_rate",
                "成交额": "amount",
                "龙虎榜净买额": "net_amount",
                "龙虎榜买入额": "buy_amount",
                "龙虎榜卖出额": "sell_amount",
                "上榜原因": "reason",
                "序号": "rank",
            }
            df = self._normalize_df_columns(df, col_map)
            return df
        except Exception as e:
            log_api_error(f"get_dragon_tiger_list for {date}", e)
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
                    df_buy = ak.stock_lhb_stock_detail_em(
                        symbol=symbol_code, date=date_str, flag="买入"
                    )
                    if df_buy is not None and not df_buy.empty:
                        df_buy["type"] = "买入"
                        df_buy["date"] = pd.to_datetime(date_str)
                        all_data.append(df_buy)
                    df_sell = ak.stock_lhb_stock_detail_em(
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
            log_api_error(f"get_dragon_tiger_summary for {symbol}", e)
            return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        """涨停股池

        东方财富页面: https://quote.eastmoney.com/ztb/detail#type=ztgc
        API: https://push2ex.eastmoney.com/getTopicZTPool
        """

        self._require_available()
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_em(date=fmt_date)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "连板数": "limit_times",
                "封板资金": "limit_amount",
                "首次封板时间": "first_limit_time",
                "最后封板时间": "last_limit_time",
                "涨停统计": "reason",
            }
            df = self._normalize_df_columns(df, col_map)
            return df
        except Exception as e:
            log_api_error(f"get_limit_up_pool for {date}", e)
            return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        """跌停股池

        东方财富页面: https://quote.eastmoney.com/ztb/detail#type=dtgc
        API: https://push2ex.eastmoney.com/getTopicDTPool
        """

        self._require_available()
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_dtgc_em(date=fmt_date)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "涨跌幅": "change_pct",
                "最新价": "close",
                "成交额": "amount",
                "流通市值": "float_market_cap",
                "总市值": "total_market_cap",
                "动态市盈率": "pe_ratio",
                "换手率": "turnover_rate",
                "封单资金": "block_fund",
                "最后封板时间": "limit_time",
                "板上成交额": "board_amount",
                "连续跌停": "limit_times",
                "开板次数": "open_times",
                "所属行业": "industry",
            }
            df = self._normalize_df_columns(df, col_map)
            return df
        except Exception as e:
            log_api_error(f"get_limit_down_pool for {date}", e)
            return pd.DataFrame()

    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """涨跌停统计

        东方财富页面: https://quote.eastmoney.com/ztb/detail#type=zrzt
        API: https://push2ex.eastmoney.com/getYesterdayZTPool
        """

        self._require_available()
        try:
            dt = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            fmt_date = (
                dt.replace("-", "") if isinstance(dt, str) else dt.strftime("%Y%m%d")
            )
            df = ak.stock_zt_pool_previous_em(date=fmt_date)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            log_api_error("get_limit_stats", e)
            return pd.DataFrame()

    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """涨跌停历史

        东方财富页面: https://quote.eastmoney.com/ztb/detail#type=ztgc
        API: https://push2ex.eastmoney.com/getTopicZTPool
        """

        self._require_available()
        try:
            if start_date and end_date:
                dates = self.get_trading_calendar(
                    start_date=start_date, end_date=end_date
                )
            else:
                end_approx = pd.Timestamp.today()
                start_approx = end_approx - pd.Timedelta(days=180)
                dates = self.get_trading_calendar(
                    start_date=start_approx.strftime("%Y-%m-%d"),
                    end_date=end_approx.strftime("%Y-%m-%d"),
                )
            if dates.empty:
                return pd.DataFrame()
            all_data = []
            filter_symbol = symbol is not None
            symbol_code = self._normalize_symbol(symbol) if filter_symbol else None

            def _fetch_date(d):
                date_str = d.strftime("%Y%m%d")
                results = []
                try:
                    df = ak.stock_zt_pool_em(date=date_str)
                    if df is not None and not df.empty:
                        if "代码" in df.columns:
                            if filter_symbol:
                                df = df[df["代码"] == symbol_code]
                            if not df.empty:
                                df["limit_type"] = "涨停"
                                results.append(df)
                    df_dt = ak.stock_zt_pool_dtgc_em(date=date_str)
                    if df_dt is not None and not df_dt.empty:
                        if "代码" in df_dt.columns:
                            if filter_symbol:
                                df_dt = df_dt[df_dt["代码"] == symbol_code]
                            if not df_dt.empty:
                                df_dt["limit_type"] = "跌停"
                                results.append(df_dt)
                except Exception as e:
                    logger.debug(
                        "get_limit_list: limit pool fetch failed for %s: %s",
                        date_str,
                        e,
                    )
                time.sleep(0.3)
                return results

            with ThreadPoolExecutor(max_workers=min(8, len(dates))) as pool:
                future_map = {}
                for d in dates:
                    future = pool.submit(_fetch_date, d)
                    if future is not None:
                        future_map[future] = d
                for future in as_completed(future_map):
                    try:
                        results = future.result(timeout=10)
                        all_data.extend(results)
                    except Exception as e:
                        logger.debug(
                            "get_limit_list: future failed for %s: %s",
                            future_map[future],
                            e,
                        )
            if not all_data:
                return pd.DataFrame()
            result = pd.concat(all_data, ignore_index=True)
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "连板数": "limit_times",
                "封板资金": "limit_amount",
                "首次封板时间": "first_limit_time",
                "最后封板时间": "last_limit_time",
            }
            result = self._normalize_df_columns(result, col_map)
            if "date" not in result.columns and "日期" in result.columns:
                result = result.rename(columns={"日期": "date"})
            if "date" in result.columns:
                result = result.set_index("date")
                result.index = pd.DatetimeIndex(result.index)
            result = self._to_numeric_cols(
                result, ["close", "change_pct", "limit_times", "limit_amount"]
            )
            return result.sort_index()
        except Exception as e:
            log_api_error(f"get_limit_list for {symbol}", e)
            return pd.DataFrame()

    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """大宗交易

        东方财富页面: https://data.eastmoney.com/dzjy/mrtj.html
        API: https://datacenter-web.eastmoney.com/api/data/v1/get
        """

        self._require_available()
        try:
            today = pd.Timestamp.today().strftime("%Y%m%d")
            sd = self._normalize_date(start_date) if start_date else today
            ed = self._normalize_date(end_date) if end_date else today
            df = ak.stock_dzjy_mrtj(start_date=sd, end_date=ed)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "交易日期": "date",
                "证券代码": "symbol",
                "证券简称": "name",
                "涨跌幅": "change_pct",
                "收盘价": "close",
                "成交价": "price",
                "折溢率": "premium_rate",
                "成交笔数": "trade_count",
                "成交总量": "volume",
                "成交总额": "amount",
                "成交总额/流通市值": "amount_to_float_ratio",
            }
            df = self._normalize_df_columns(df, col_map)
            if symbol is None:
                return df
            symbol_code = self._normalize_symbol(symbol)
            if "symbol" in df.columns:
                df = df[df["symbol"] == symbol_code]
            return df
        except Exception as e:
            log_api_error(f"get_block_deal for {symbol}", e)
            return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        """大宗交易汇总（按日期查询）

        东方财富页面: https://data.eastmoney.com/dzjy/dzjy_mrtj.html
        """

        self._require_available()
        try:
            date_fmt = date.replace("-", "")
            df = ak.stock_dzjy_mrtj(start_date=date_fmt, end_date=date_fmt)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            log_api_error(f"get_block_deal_summary for {date}", e)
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
            df = ak.stock_gpzy_individual_pledge_ratio_detail_em(symbol=ak_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "股票代码": "symbol",
                "股票简称": "name",
                "质押比例": "pledge_ratio",
                "质押股数": "pledge_shares",
                "质押市值": "pledge_value",
                "质押笔数": "pledge_count",
                "所属行业": "industry",
            }
            df = self._normalize_df_columns(df, col_map)
            return df
        except Exception as e:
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
            today = pd.Timestamp.today().strftime("%Y%m%d")
            sd = self._normalize_date(start_date) if start_date else today
            ed = self._normalize_date(end_date) if end_date else today
            df = ak.stock_restricted_release_detail_em(start_date=sd, end_date=ed)
            if df is None or df.empty:
                return pd.DataFrame()
            if symbol:
                symbol_code = self._normalize_symbol(symbol)
                if "股票代码" in df.columns:
                    df = df[df["股票代码"] == symbol_code]
                elif "代码" in df.columns:
                    df = df[df["代码"] == symbol_code]
            return df
        except Exception as e:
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
            report_date = self._to_report_date(end_date)
            df = ak.stock_sy_em(date=report_date) if report_date else ak.stock_sy_em()
            if df is None or df.empty:
                return pd.DataFrame()
            if symbol is None:
                return df
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            if df.empty:
                return pd.DataFrame()
            col_map = {
                "日期": "date",
                "报告期": "date",
                "公告日期": "date",
                "商誉": "goodwill",
                "商誉减值准备": "goodwill_impairment",
                "商誉占净资产比例": "goodwill_ratio",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            df = self._to_numeric_cols(
                df, ["goodwill", "goodwill_impairment", "goodwill_ratio"]
            )
            return df.sort_index()
        except Exception as e:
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
            # API returns all stocks' repurchase data, no symbol parameter supported
            df = ak.stock_repurchase_em()
            if df is None or df.empty:
                return pd.DataFrame()
            if symbol is None:
                return df
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            return df
        except Exception as e:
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
            if symbol is None:
                return df
            ak_symbol = self._normalize_symbol(symbol)
            if "symbol" in df.columns:
                df = df[df["symbol"] == ak_symbol]
            return df
        except Exception as e:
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
            report_date = self._to_report_date(end_date)
            df = (
                ak.stock_yjkb_em(date=report_date)
                if report_date
                else ak.stock_yjkb_em()
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if symbol is None:
                return df
            ak_symbol = self._normalize_symbol(symbol)
            if "股票代码" in df.columns:
                df = df[df["股票代码"] == ak_symbol]
            elif "代码" in df.columns:
                df = df[df["代码"] == ak_symbol]
            return df
        except Exception as e:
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
            from ..core.config import DEFAULT_EARLIEST_DATE_YMD

            date_str = (
                self._normalize_date(start_date)
                if start_date
                else DEFAULT_EARLIEST_DATE_YMD
            )
            df = ak.stock_jgdy_tj_em(date=date_str)
            if df is None or df.empty:
                return pd.DataFrame()
            if symbol is None:
                return df
            symbol_code = self._normalize_symbol(symbol)
            if "代码" in df.columns:
                df = df[df["代码"] == symbol_code]
            elif "SECURITY_CODE" in df.columns:
                df = df[df["SECURITY_CODE"] == symbol_code]
            return df
        except Exception as e:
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
            log_api_error(f"get_concept_constituents for {concept_code}", e)
            return pd.DataFrame()

    def get_stock_industry(self, symbol: str) -> dict:
        """个股行业信息"""
        info = self.get_stock_info(symbol)
        info["concept"] = []
        return info

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        """股票更名

        东方财富页面: https://data.eastmoney.com/gpzy/nameChange.aspx
        API: https://datacenter-web.eastmoney.com/api/data/v1/get

        当前实现：stock_rename_history_em 已从 akshare 中移除，
        改用 stock_info_sz_change_name（深市全量）和 stock_info_change_name（新浪）作为替代。
        """

        self._require_available()
        try:
            ak_symbol = self._normalize_symbol(symbol)
            code = symbol.rsplit(".", maxsplit=1)[-1] if "." in symbol else symbol
            code = code.zfill(6)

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
            log_api_error(f"get_name_history for {symbol}", e)
            return pd.DataFrame()

    def get_st_stocks(self) -> list[str]:
        """ST股票列表

        东方财富页面: https://quote.eastmoney.com/center/gridlist.html#hs_a_board
        API: https://82.push2.eastmoney.com/api/qt/clist/get
        """

        self._require_available()
        try:
            df = pd.DataFrame()
            with _network_timeout():
                df = ak.stock_zh_a_spot()
            if df is None or df.empty:
                return []
            name_col = None
            for col in df.columns:
                if "名称" in col:
                    name_col = col
                    break
            if name_col is None:
                return []
            st_df = df[df[name_col].str.contains("ST", na=False)]
            code_col = None
            for col in st_df.columns:
                if "代码" in col:
                    code_col = col
                    break
            if code_col is None:
                return []
            return st_df[code_col].tolist()
        except Exception as e:
            log_api_error("get_st_stocks", e)
            return []

    # ==================== 10. 基金与可转债 ====================

    def get_etf_list(self) -> pd.DataFrame:
        """ETF列表"""
        self._require_available()
        try:
            df = ak.fund_etf_category_sina()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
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
            sd = self._normalize_date(start_date) if start_date else "20200101"
            ed = self._normalize_date(end_date) if end_date else "20500101"
            df = ak.fund_etf_hist_em(
                symbol=ak_symbol,
                period="daily",
                start_date=sd,
                end_date=ed,
                adjust="qfq",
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
                "换手率": "turnover_rate",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                ["open", "high", "low", "close", "volume", "amount", "turnover_rate"],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)
            require_columns(df, "open", "high", "low", "close", "amount")
            vol_col = get_optional_columns(df, list(VOLUME_ALIASES))
            if vol_col is not None and vol_col != "volume":
                df = df.rename(columns={vol_col: "volume"})
            return df.sort_index()
        except Exception as e:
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
            df = ak.fund_etf_fund_info_em(fund=fund_code)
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
            log_api_error("get_convert_bond_list", e)
            return pd.DataFrame()

    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """可转债历史行情"""
        raise NotImplementedError("EastMoney does not support get_convert_bond_hist")

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        """基金持仓

        东方财富页面: https://fundf10.eastmoney.com/ccmx_000001.html
        API: https://fundf10.eastmoney.com/FundArchivesDatas.aspx
        """

        self._require_available()
        try:
            from ..core.config import DEFAULT_FUND_PORTFOLIO_YEAR

            df = ak.fund_portfolio_hold_em(
                symbol=fund_code, date=DEFAULT_FUND_PORTFOLIO_YEAR
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "季度": "quarter",
                "股票代码": "symbol",
                "股票名称": "name",
                "持仓占比": "hold_ratio",
                "持仓股数": "hold_shares",
                "持仓市值": "hold_amount",
            }
            df = self._normalize_df_columns(df, col_map)
            df = self._to_numeric_cols(df, ["hold_ratio", "hold_shares", "hold_amount"])
            return df
        except Exception as e:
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
            log_api_error("get_lof_list", e)
            return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        """全量公募基金列表（暂不支持）

        东方财富Adapter没有全量公募基金API支持。
        """
        logger.warning("EastMoney does not support get_fund_list (no public fund list API)")
        return pd.DataFrame()

    # ==================== 11. 宏观扩展 ====================

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return self.get_macro_indicator("cpi", start_date, end_date)

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.macro_china_ppi()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"月份": "date", "今月": "ppi_yoy", "去年同月": "ppi_base"}
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns and df["date"].dtype == object:
                df["date"] = (
                    df["date"]
                    .astype(str)
                    .str.replace("年", "-")
                    .str.replace("月份", "")
                    .str.strip()
                )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            log_api_error("get_ppi_data", e)
            return pd.DataFrame()

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.macro_china_pmi()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"月份": "date", "统计数据": "pmi"}
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns and df["date"].dtype == object:
                df["date"] = (
                    df["date"]
                    .astype(str)
                    .str.replace("年", "-")
                    .str.replace("月份", "")
                    .str.strip()
                )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            log_api_error("get_pmi_index", e)
            return pd.DataFrame()

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.macro_china_gdp()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {"季度": "date", "绝对值(亿元)": "gdp", "同比增长": "gdp_yoy"}
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns and df["date"].dtype == object:
                df["date"] = (
                    df["date"]
                    .astype(str)
                    .str.replace("年", "-")
                    .str.replace("季度", "")
                    .str.strip()
                )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            log_api_error("get_gdp", e)
            return pd.DataFrame()

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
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
            if "date" in df.columns and df["date"].dtype == object:
                df["date"] = (
                    df["date"]
                    .astype(str)
                    .str.replace("年", "-")
                    .str.replace("月份", "")
                    .str.strip()
                )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            log_api_error("get_m2_supply", e)
            return pd.DataFrame()

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """黄金价格 - 使用上海黄金交易所基准价"""
        self._require_available()
        try:
            df = ak.spot_golden_benchmark_sge()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "交易时间": "date",
                "晚盘价": "evening_price",
                "早盘价": "morning_price",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(df, ["evening_price", "morning_price"])
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            log_api_error("get_gold_price", e)
            return pd.DataFrame()
            log_api_error("get_gold_price", e)
            return pd.DataFrame()

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.energy_oil_hist()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "调整日期": "date",
                "汽油价格": "gasoline_price",
                "柴油价格": "diesel_price",
                "汽油涨跌": "gasoline_change",
                "柴油涨跌": "diesel_change",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(
                df,
                ["gasoline_price", "diesel_price", "gasoline_change", "diesel_change"],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            log_api_error("get_crude_oil", e)
            return pd.DataFrame()

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return self.get_macro_indicator("shibor", start_date, end_date)

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.macro_china_new_financial_credit()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "月份": "date",
                "社会融资规模": "social_financing",
                "人民币贷款": "rmb_loan",
                "外币贷款": "foreign_loan",
                "委托贷款": "entrusted_loan",
                "信托贷款": "trust_loan",
                "未贴现银行承兑汇票": "undiscounted_bill",
                "企业债券": "corp_bond",
                "非金融企业境内股票融资": "equity_financing",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns and df["date"].dtype == object:
                df["date"] = (
                    df["date"]
                    .astype(str)
                    .str.replace("年", "-")
                    .str.replace("月份", "")
                    .str.strip()
                )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error("get_social_financing", e)
            return pd.DataFrame()

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.macro_china_trade_balance()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "月份": "date",
                "当月": "current_month",
                "当月-同比增长": "yoy_growth",
                "当月-环比增长": "mom_growth",
                "累计": "cumulative",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns and df["date"].dtype == object:
                df["date"] = (
                    df["date"]
                    .astype(str)
                    .str.replace("年", "-")
                    .str.replace("月份", "")
                    .str.strip()
                )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            log_api_error("get_foreign_trade", e)
            return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = ak.currency_boc_sina()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "日期": "date",
                "中行汇买价": "buy_rate",
                "中行钞买价": "cash_buy_rate",
                "中行钞卖价/汇卖价": "sell_rate",
                "央行中间价": "middle_rate",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            df = self._to_numeric_cols(
                df, ["buy_rate", "cash_buy_rate", "sell_rate", "middle_rate"]
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            log_api_error("get_currency_exchange_rate", e)
            return pd.DataFrame()

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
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
            ak_symbol = self._normalize_symbol(symbol)
            # akshare stock_gdfx_top_10_em is broken (KeyError 'sdgd'),
            # call API directly
            cols = ",".join(
                [
                    "SECURITY_CODE",
                    "END_DATE",
                    "HOLDER_NAME",
                    "HOLD_NUM",
                    "HOLD_NUM_RATIO",
                    "HOLDER_MARKET_CAP",
                    "SHARES_TYPE",
                    "HOLDER_RANK",
                    "HOLD_NUM_CHANGE",
                ]
            )
            params = {
                "sortColumns": "HOLDER_RANK",
                "sortTypes": "1",
                "pageSize": 500,
                "pageNumber": 1,
                "reportName": "RPT_F10_EH_HOLDERS",
                "columns": cols,
                "source": "WEB",
                "client": "WEB",
                "filter": f'(SECURITY_CODE="{ak_symbol}")',
            }
            r = requests.get(
                "https://datacenter-web.eastmoney.com/api/data/v1/get",
                params=params,
                timeout=15,
            )
            data = r.json()
            if not data.get("success") or not data.get("result", {}).get("data"):
                return pd.DataFrame()
            rows = data["result"]["data"]
            df = pd.DataFrame(rows)
            if df.empty:
                return pd.DataFrame()
            col_map = {
                "END_DATE": "report_date",
                "HOLDER_NAME": "shareholder_name",
                "HOLD_NUM": "holding_shares",
                "HOLD_NUM_RATIO": "holding_ratio",
                "HOLDER_MARKET_CAP": "hold_amount",
                "SHARES_TYPE": "shareholder_type",
                "HOLDER_RANK": "rank",
                "HOLD_NUM_CHANGE": "change",
            }
            df = self._normalize_df_columns(df, col_map)
            if "report_date" in df.columns:
                df["report_date"] = pd.to_datetime(df["report_date"])
            if start_date:
                df = df[df["report_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["report_date"] <= pd.Timestamp(end_date)]
            df = self._to_numeric_cols(
                df, ["holding_shares", "holding_ratio", "hold_amount"]
            )
            return df.sort_values(by="report_date", ascending=False)
        except Exception as e:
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
            ak_symbol = self._normalize_symbol(symbol)
            df = ak.stock_gdfx_free_top_10_em(symbol=ak_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "截止日期": "date",
                "股东名称": "shareholder_name",
                "持股数量": "hold_shares",
                "持股比例": "hold_ratio",
                "持股市值": "hold_amount",
                "流通股东类型": "shareholder_type",
            }
            df = self._normalize_df_columns(df, col_map)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
            if start_date:
                df = df[df["date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["date"] <= pd.Timestamp(end_date)]
            df = self._to_numeric_cols(df, ["hold_shares", "hold_ratio", "hold_amount"])
            return df.sort_values(by="date", ascending=False)
        except Exception as e:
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
            ak_symbol = self._normalize_symbol(symbol)
            df = ak.stock_fund_stock_holder(symbol=ak_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            # 基金持仓明细聚合为机构持仓汇总
            if "截止日期" in df.columns:
                df["date"] = pd.to_datetime(df["截止日期"])
            elif "报告期" in df.columns:
                df["date"] = pd.to_datetime(df["报告期"])
            # 按日期聚合：统计机构数、汇总持股比例和持股数量
            agg_data = []
            for date_val, group in df.groupby("date"):
                agg_data.append(
                    {
                        "date": date_val,
                        "num_institutions": len(group),
                        "hold_ratio": group["占流通股比例"].sum()
                        if "占流通股比例" in group.columns
                        else None,
                        "hold_shares": group["持仓数量"].sum()
                        if "持仓数量" in group.columns
                        else None,
                    }
                )
            df = pd.DataFrame(agg_data)
            if df.empty:
                return pd.DataFrame()
            df = df.set_index("date")
            if start_date and not df.empty:
                df = df[pd.to_datetime(df.index) >= pd.Timestamp(start_date)]
            if end_date and not df.empty:
                df = df[pd.to_datetime(df.index) <= pd.Timestamp(end_date)]
            df = self._to_numeric_cols(
                df, ["num_institutions", "hold_ratio", "hold_shares"]
            )
            return df.sort_index()
        except Exception as e:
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
            if symbol is None:
                return pd.DataFrame()
            ak_symbol = self._normalize_symbol(symbol)
            df = ak.stock_shareholder_change_ths(symbol=ak_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            _cols = df.columns.tolist()
            col_map = {}
            if "公告日期" in df.columns:
                col_map["公告日期"] = "announce_date"
            elif "变动日期" in df.columns:
                col_map["变动日期"] = "announce_date"
            elif "日期" in df.columns:
                col_map["日期"] = "announce_date"
            if "变动股东" in df.columns:
                col_map["变动股东"] = "shareholder"
            elif "股东名称" in df.columns:
                col_map["股东名称"] = "shareholder"
            if "变动数量" in df.columns:
                col_map["变动数量"] = "change_shares_raw"
            if "剩余股份总数" in df.columns:
                col_map["剩余股份总数"] = "after_shares_raw"
            if not col_map:
                logger.warning(
                    "get_shareholder_changes: unexpected columns=%s, returning empty",
                    _cols,
                )
                return pd.DataFrame()
            df = self._normalize_df_columns(df, col_map)
            if "announce_date" in df.columns:
                df["announce_date"] = pd.to_datetime(df["announce_date"])
            if start_date:
                df = df[df["announce_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["announce_date"] <= pd.Timestamp(end_date)]
            if "变动途径" in df.columns:
                df["change_reason"] = df["变动途径"]
            df["change_shares"] = df["change_shares_raw"].apply(_parse_change_shares)
            df["after_shares"] = df["after_shares_raw"].apply(_parse_stock_count)
            df = self._to_numeric_cols(df, ["change_shares", "after_shares"])
            return df.sort_values(by="announce_date", ascending=False)
        except Exception as e:
            log_api_error(f"get_shareholder_changes for {symbol}", e)
            return pd.DataFrame()


def init_eastmoney_data_source() -> None:
    """初始化东方财富数据源"""
    from .abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(EastMoneyDataSource())


class DragonTigerDataProvider:
    """龙虎榜数据提供者

    基于 akshare 东方财富接口封装，提供龙虎榜上榜股票列表、席位明细、连板股票等数据。
    所有方法失败时返回空 DataFrame，不抛异常。
    """

    def __init__(self) -> None:
        self._logger = logger.getChild(self.__class__.__name__)

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        """获取指定日期龙虎榜上榜股票列表

        Args:
            date: 交易日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame 列: symbol, name, close, change_pct, turnover_rate,
                          amount, net_amount, buy_amount, sell_amount, reason, rank
        """
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_lhb_detail_em(start_date=fmt_date, end_date=fmt_date)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "收盘价": "close",
                "涨跌幅": "change_pct",
                "换手率": "turnover_rate",
                "成交额": "amount",
                "龙虎榜净买额": "net_amount",
                "龙虎榜买入额": "buy_amount",
                "龙虎榜卖出额": "sell_amount",
                "上榜原因": "reason",
                "序号": "rank",
            }
            df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
            numeric_cols = [
                "close", "change_pct", "turnover_rate", "amount",
                "net_amount", "buy_amount", "sell_amount",
            ]
            for col in numeric_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            return df
        except Exception as e:
            self._logger.warning("get_dragon_tiger_list(%s) failed: %s", date, e)
            return pd.DataFrame()

    def get_seat_detail(self, stock_code: str, date: str) -> pd.DataFrame:
        """获取指定股票在指定日期的龙虎榜席位明细

        Args:
            stock_code: 股票代码，如 "000001" 或 "000001.SZ"
            date: 交易日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame 列: broker, buy_amount, sell_amount, net_amount, type
        """
        try:
            code = stock_code.split(".", maxsplit=1)[0].zfill(6)
            fmt_date = date.replace("-", "")
            all_data: list[pd.DataFrame] = []
            for flag in ("买入", "卖出"):
                try:
                    df = ak.stock_lhb_stock_detail_em(
                        symbol=code, date=fmt_date, flag=flag
                    )
                    if df is not None and not df.empty:
                        df = df.copy()
                        df["type"] = flag
                        all_data.append(df)
                except Exception:
                    continue
            if not all_data:
                return pd.DataFrame()
            result = pd.concat(all_data, ignore_index=True)
            col_map = {
                "交易营业部名称": "broker",
                "买入金额": "buy_amount",
                "卖出金额": "sell_amount",
                "净额": "net_amount",
            }
            result = result.rename(
                columns={k: v for k, v in col_map.items() if k in result.columns}
            )
            for col in ("buy_amount", "sell_amount", "net_amount"):
                if col in result.columns:
                    result[col] = pd.to_numeric(result[col], errors="coerce")
            return result
        except Exception as e:
            self._logger.warning("get_seat_detail(%s, %s) failed: %s", stock_code, date, e)
            return pd.DataFrame()

    def get_consecutive_board(self, date: str) -> pd.DataFrame:
        """获取指定日期连板股票列表

        使用 akshare stock_zt_pool_strong_em 获取强势连板股池。

        Args:
            date: 交易日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame 列: symbol, name, close, change_pct, limit_times,
                          first_limit_time, last_limit_time, reason
        """
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_strong_em(date=fmt_date)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "代码": "symbol",
                "名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "连板数": "limit_times",
                "首次封板时间": "first_limit_time",
                "最后封板时间": "last_limit_time",
                "涨停统计": "reason",
            }
            df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
            for col in ("close", "change_pct", "limit_times"):
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            return df
        except Exception as e:
            self._logger.warning("get_consecutive_board(%s) failed: %s", date, e)
            return pd.DataFrame()


class MarketSentimentProvider:
    """市场情绪数据提供者

    基于 akshare 东方财富接口封装，提供涨停跌停家数、连板数、晋级率等情绪指标。
    所有方法失败时返回默认值，不抛异常。
    """

    def __init__(self) -> None:
        self._logger = logger.getChild(self.__class__.__name__)

    def get_limit_up_count(self, date: str) -> int:
        """获取当日涨停家数"""
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_em(date=fmt_date)
            if df is None or df.empty:
                return 0
            return len(df)
        except Exception as e:
            self._logger.warning("get_limit_up_count(%s) failed: %s", date, e)
            return 0

    def get_limit_down_count(self, date: str) -> int:
        """获取当日跌停家数"""
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_dtgc_em(date=fmt_date)
            if df is None or df.empty:
                return 0
            return len(df)
        except Exception as e:
            self._logger.warning("get_limit_down_count(%s) failed: %s", date, e)
            return 0

    def get_max_consecutive_boards(self, date: str) -> int:
        """获取当日最高连板数"""
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_strong_em(date=fmt_date)
            if df is None or df.empty:
                return 0
            col = None
            for name in ("连板数", "连续涨停", "板数"):
                if name in df.columns:
                    col = name
                    break
            if col is None:
                return 0
            series = pd.to_numeric(df[col], errors="coerce")
            return int(series.max()) if not series.isna().all() else 0
        except Exception as e:
            self._logger.warning("get_max_consecutive_boards(%s) failed: %s", date, e)
            return 0

    def get_promotion_rate(self, date: str) -> float:
        """获取晋级率（二板数 / 首板数）

        首板 = 连板数为 1 的股票数，二板 = 连板数为 2 的股票数。

        Args:
            date: 交易日期，格式 "YYYY-MM-DD"

        Returns:
            float: 晋级率（0-1），若无首板则返回 0.0
        """
        try:
            fmt_date = date.replace("-", "")
            df = ak.stock_zt_pool_em(date=fmt_date)
            if df is None or df.empty:
                return 0.0
            col = None
            for name in ("连板数", "连续涨停", "板数"):
                if name in df.columns:
                    col = name
                    break
            if col is None:
                return 0.0
            series = pd.to_numeric(df[col], errors="coerce")
            first_board = int((series == 1).sum())
            second_board = int((series == 2).sum())
            if first_board == 0:
                return 0.0
            return round(second_board / first_board, 4)
        except Exception as e:
            self._logger.warning("get_promotion_rate(%s) failed: %s", date, e)
            return 0.0


SOURCE_SPEC = SourceSpec(
    name="eastmoney",
    adapter_type=EastMoneyDataSource,
    bindings=(
        SourceBinding(contract="ah_premium", priority=1, method="get_ah_premium"),
        SourceBinding(contract="analyst_forecast", priority=1002, method="get_analyst_forecast", role="backup"),
        SourceBinding(contract="block_trade", priority=0, method="get_block_deal"),
        SourceBinding(contract="call_auction", priority=0, method="get_call_auction"),
        SourceBinding(contract="concept_list", priority=0, method="get_concept_list"),
        SourceBinding(contract="concept_member", priority=0, method="get_concept_constituents"),
        SourceBinding(contract="dragon_tiger", priority=0, method="get_dragon_tiger_list"),
        SourceBinding(contract="dragon_tiger_detail", priority=1, method="get_dragon_tiger_summary"),
        SourceBinding(contract="equity_pledge", priority=0, method="get_equity_pledge"),
        SourceBinding(contract="etf_hist", priority=0, method="get_etf_hist"),
        SourceBinding(contract="finance_indicators", priority=1000, method="get_finance_indicators", role="backup"),
        SourceBinding(contract="financial_balance", priority=1002, method="get_financial", role="backup"),
        SourceBinding(contract="financial_cashflow", priority=1002, method="get_financial", role="backup"),
        SourceBinding(contract="financial_income", priority=1002, method="get_financial", role="backup"),
        SourceBinding(contract="fund_list", priority=1, method="get_fund_list"),
        SourceBinding(contract="fund_nav", priority=0, method="get_fund_nav"),
        SourceBinding(contract="fund_portfolio", priority=1, method="get_fund_portfolio"),
        SourceBinding(contract="get_industry_list", priority=0),
        SourceBinding(contract="gold_price", priority=1, method="get_gold_price"),
        SourceBinding(contract="goodwill", priority=0, method="get_goodwill_data"),
        SourceBinding(contract="index_components", priority=0, method="get_index_components"),
        SourceBinding(contract="index_daily", priority=0, method="get_index_daily"),
        SourceBinding(contract="index_minute", priority=1, method="get_index_minute"),
        SourceBinding(contract="index_spot", priority=0, method="get_index_spot"),
        SourceBinding(contract="index_valuation", priority=2, method="get_index_valuation"),
        SourceBinding(contract="industry_daily", priority=0, method="get_industry_daily"),
        SourceBinding(contract="institution_holdings", priority=0, method="get_institution_holdings"),
        SourceBinding(contract="institutional_research", priority=0, method="get_institutional_research"),
        SourceBinding(contract="limit_data", priority=0, method="get_limit_list"),
        SourceBinding(contract="limit_down_pool", priority=0, method="get_limit_down_pool"),
        SourceBinding(contract="limit_up_pool", priority=0, method="get_limit_up_pool"),
        SourceBinding(contract="macro_series", priority=0, method="get_macro_series"),
        SourceBinding(contract="margin_trading", priority=1, method="get_margin_trading"),
        SourceBinding(contract="money_flow", priority=0, method="get_money_flow"),
        SourceBinding(contract="name_history", priority=1, method="get_name_history"),
        SourceBinding(contract="north_holdings", priority=1000, method="get_north_money_holdings", role="backup"),
        SourceBinding(contract="north_money", priority=0, method="get_north_money"),
        SourceBinding(contract="restricted_release", priority=0, method="get_restricted_release"),
        SourceBinding(contract="shareholder_changes", priority=0, method="get_shareholder_changes"),
        SourceBinding(contract="st_history", priority=1, method="get_st_stocks"),
        SourceBinding(contract="stock_daily", priority=2, method="get_stock_daily"),
        SourceBinding(contract="stock_info", priority=0, method="get_stock_info"),
        SourceBinding(contract="stock_minute", priority=0, method="get_stock_minute"),
        SourceBinding(contract="stock_valuation", priority=1, method="get_valuation"),
        SourceBinding(contract="top_shareholders", priority=0, method="get_top_shareholders"),
        SourceBinding(contract="trading_calendar", priority=0, method="get_trading_calendar"),
    ),
)


def create_source() -> EastMoneyDataSource:
    return EastMoneyDataSource()
