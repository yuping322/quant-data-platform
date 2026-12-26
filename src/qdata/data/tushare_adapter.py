"""Tushare Pro 数据源实现

通过 Tushare Pro API 提供数据。
需要配置环境变量 ANALYSIS_TUSHARE_TOKEN。
"""

from __future__ import annotations

from typing import ClassVar

import logging
import os
import time
from datetime import datetime

import pandas as pd

from ..core.config import TUSHARE_TOKEN
from ..core.date_utils import tushare_date
from ._registry import SourceBinding, SourceSpec
from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)
from .normalize import OutputNormalizer
from .router import ErrorType, classify_error

logger = logging.getLogger(__name__)


class _RetryingProApi:
    """透明代理 tushare pro_api 实例，让每次方法调用自动带限流重试。

    tushare pro_api 的方法都是远程调用，容易撞 "频率超限(500次/分钟)"。
    在这个代理出现之前，全文件只有 4 处调用点手动走 ``_call_pro_with_retry``，
    其余 120+ 处都是裸的 ``self._pro.method(...)``，完全没有重试保护——
    包括最热的 ``get_stock_daily`` / ``get_adj_factor``，以及被当作回调传给
    tushare SDK 自己的 ``pro_bar()``（如 ``self._ts.pro_bar(api=self._pro, ...)``）
    内部触发的调用。把重试下沉到属性访问这一层，可以透明覆盖所有这些路径，
    不需要逐个调用点手动改造成 ``_call_pro_with_retry("method", ...)``。
    """

    def __init__(
        self,
        pro: object,
        patterns: tuple[str, ...],
        sleep_sec: float,
        max_retries: int,
    ) -> None:
        self._pro = pro
        self._patterns = patterns
        self._sleep_sec = sleep_sec
        self._max_retries = max_retries

    def __getattr__(self, name: str):
        attr = getattr(self._pro, name)
        if not callable(attr):
            return attr

        def _wrapped(*args, **kwargs):
            last_exc: Exception | None = None
            for attempt in range(self._max_retries + 1):
                try:
                    return attr(*args, **kwargs)
                except Exception as e:
                    last_exc = e
                    msg = str(e)
                    if not any(p in msg for p in self._patterns):
                        raise
                    if attempt < self._max_retries:
                        logger.debug(
                            "  tushare %s rate-limited, sleep %.1fs and retry (attempt %d/%d)",
                            name, self._sleep_sec, attempt + 1, self._max_retries,
                        )
                        time.sleep(self._sleep_sec)
                        continue
                    raise
            raise last_exc  # type: ignore[misc]

        return _wrapped


class TushareDataSource(AbstractDataSource):
    """Tushare Pro 数据源实现"""

    def __init__(self):
        self._token = os.environ.get("ANALYSIS_TUSHARE_TOKEN") or TUSHARE_TOKEN
        self._pro = None
        self._ts = None
        self._available = bool(self._token)

    def _ensure_pro(self):
        if self._pro is not None:
            return
        if not self._token:
            raise RuntimeError("TUSHARE_TOKEN 环境变量未设置")
        try:
            import tushare as ts

            self._ts = ts
            ts.set_token(self._token)
            raw_pro = ts.pro_api(timeout=30)
            # SDK 硬编码走 http://api.waditu.com/dataapi；部分网络出口只放行 https，
            # 会被 403 静默吞成空 DataFrame（DataApi.query 的 `if res: ... else: return
            # pd.DataFrame()`）。强制 https 是 http 的严格超集，两种网络环境都兼容。
            raw_pro._DataApi__http_url = "https://api.waditu.com/dataapi"
            # self._pro 从此是自动重试代理（见 _RetryingProApi），本文件里
            # 全部 self._pro.<method>() 调用都会透明获得限流重试。
            self._pro = _RetryingProApi(
                raw_pro,
                patterns=self._RATE_LIMIT_PATTERNS,
                sleep_sec=self._RATE_LIMIT_SLEEP_SEC,
                max_retries=self._RATE_LIMIT_MAX_RETRIES,
            )
        except ImportError as exc:
            raise RuntimeError(
                f"tushare 导入失败 ({exc})。运行: pip install tushare six"
            ) from exc

    _RATE_LIMIT_PATTERNS = ("频率超限", "rate limit", "Too Many Requests")
    _RATE_LIMIT_SLEEP_SEC = 1.2
    _RATE_LIMIT_MAX_RETRIES = 1

    def _call_pro_with_retry(self, api_name: str, **kwargs):
        """调用 pro API，遇到 rate-limit 自动 sleep 1.2s + 重试 1 次。

        Tushare "频率超限(500次/分钟)" 是按 IP/token 计的滑动窗口，
        sleep 1.2s 足以让最早一次请求滑出窗口。重试 1 次足够覆盖
        per-symbol fallback 模式下偶发撞限流的场景；持续撞限流说明
        上游并发过高，应由调用方降低并发（--workers 1）。

        self._pro 在生产环境下已经是 _RetryingProApi 代理（见 _ensure_pro），
        这里特意拿代理内部包的原始 pro 对象来调，避免代理自己的重试逻辑
        和这里的重试逻辑相互嵌套（等价于 2×2 次尝试）。测试里 self._pro
        通常是裸 MagicMock，直接用它本身——不能用
        ``getattr(self._pro, "_pro", self._pro)``，因为 MagicMock 会把
        ``_pro`` 当成任意属性自动生成一个新的子 mock 而不是抛
        AttributeError，那样会悄悄拿到一个测试没配置过的假对象。
        """
        raw_pro = (
            self._pro._pro if isinstance(self._pro, _RetryingProApi) else self._pro
        )
        api = getattr(raw_pro, api_name)
        last_exc: Exception | None = None
        for attempt in range(self._RATE_LIMIT_MAX_RETRIES + 1):
            try:
                return api(**kwargs)
            except Exception as e:
                last_exc = e
                msg = str(e)
                if not any(p in msg for p in self._RATE_LIMIT_PATTERNS):
                    raise
                if attempt < self._RATE_LIMIT_MAX_RETRIES:
                    logger.debug(
                        "  tushare %s rate-limited, sleep %.1fs and retry (attempt %d/%d)",
                        api_name, self._RATE_LIMIT_SLEEP_SEC,
                        attempt + 1, self._RATE_LIMIT_MAX_RETRIES,
                    )
                    time.sleep(self._RATE_LIMIT_SLEEP_SEC)
                    continue
                raise
        # 不可达，但静态检查需要
        raise last_exc  # type: ignore[misc]

    def is_available(self) -> bool:
        """检查 Tushare Pro 是否可用"""
        if not self._token:
            return False
        try:
            import tushare

            return True
        except ImportError:
            return False

    def _normalize_symbol(self, symbol: str) -> str:
        """转为 Tushare 格式: 600000.SH / 000001.SZ

        入参可为多种形态（依赖 core.field_mapping.normalize_symbol canonical 化）：
        - 000001 / 000001.SZ / sz000001 / sh.600000 / 000001.XSHE / 600000.XSHG 等
        """
        from ..core.field_mapping import normalize_symbol

        canonical = normalize_symbol(symbol)  # 000001.SZ 形态
        return canonical

    def _normalize_date(self, date: str) -> str:
        return tushare_date(date)

    # ==================== 1. 行情数据 ====================

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            # 使用 pro.daily(trade_date=...) 批量获取（一个 API 调用返回全部股票）
            if start_date and start_date == end_date:
                try:
                    self._ensure_pro()
                    ts_date = self._normalize_date(start_date)
                    batch = self._pro.daily(trade_date=ts_date)
                    if batch is not None and not batch.empty:
                        return self._process_batch_daily(
                            batch, symbol, start_date, adjust, count
                        )
                except Exception:
                    logger.debug("Batch download failed, falling back to per-symbol")
            # 回退：逐个股票获取（较慢）
            result = {}
            for s in symbol:
                result[s] = self.get_stock_daily(s, start_date, end_date, count, adjust)
                time.sleep(0.5)
            return result
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            adj_map = {"qfq": "qfq", "hfq": "hfq", "none": ""}
            adj = adj_map.get(adjust, "qfq")

            # 先尝试 pro_bar（兼容旧版 tushare）
            try:
                df = self._ts.pro_bar(
                    ts_code=ts_symbol,
                    start_date=self._normalize_date(start_date) if start_date else None,
                    end_date=self._normalize_date(end_date) if end_date else None,
                    adj=adj,
                )
            except Exception as e:
                # pro_bar 失败，回退到 daily + adj_factor
                logger.debug(
                    "pro_bar failed for %s, falling back to daily+adj_factor: %s",
                    ts_symbol,
                    e,
                )
                df = self._pro.daily(
                    ts_code=ts_symbol,
                    start_date=self._normalize_date(start_date) if start_date else None,
                    end_date=self._normalize_date(end_date) if end_date else None,
                )
                if df is not None and not df.empty and adj in ("qfq", "hfq"):
                    try:
                        adj_df = self._pro.adj_factor(
                            ts_code=ts_symbol,
                            start_date=self._normalize_date(start_date)
                            if start_date
                            else None,
                            end_date=self._normalize_date(end_date)
                            if end_date
                            else None,
                        )
                        if adj_df is not None and not adj_df.empty:
                            df = df.merge(
                                adj_df[["trade_date", "adj_factor"]],
                                on="trade_date",
                                how="left",
                            )
                            df["adj_factor"] = df["adj_factor"].astype(float)
                            if adj == "qfq":
                                # tushare pro.daily() 按 trade_date 倒序返回（最新在
                                # 前）；merge 保留左表（df）顺序，所以合并后仍是倒序。
                                # 原来的 iloc[-1] 拿到的其实是本次请求窗口里最旧的
                                # 一天，导致 qfq 锚点用反、整段价格缩放系数错误。
                                # 显式按 trade_date 排序后取最新一行，
                                # 与 tushare 官方 pro_bar() 的 qfq 锚点定义
                                # （fcts['adj_factor'][0]，即请求窗口内最新一天）一致。
                                latest_factor = df.sort_values(
                                    "trade_date", ascending=False
                                )["adj_factor"].iloc[0]
                                for col in ["open", "high", "low", "close"]:
                                    if col in df.columns:
                                        df[col] = (
                                            df[col].astype(float)
                                            * df["adj_factor"]
                                            / latest_factor
                                        )
                            else:  # hfq
                                for col in ["open", "high", "low", "close"]:
                                    if col in df.columns:
                                        df[col] = (
                                            df[col].astype(float) * df["adj_factor"]
                                        )
                    except Exception as adj_e:
                        logger.debug("adj_factor failed for %s: %s", ts_symbol, adj_e)

            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "trade_date": "date",
                    "vol": "volume",
                    "pct_chg": "change_pct",
                }
            )
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            for col in ["open", "high", "low", "close", "volume", "amount"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            # Tushare 的 amount 单位为千元，统一转换为元
            if "amount" in df.columns:
                df["amount"] = df["amount"] * 1000
            # Tushare 的 vol 单位为手（100股），统一转换为股
            if "volume" in df.columns:
                df["volume"] = df["volume"] * 100
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_daily for {symbol}: {e}")
            return pd.DataFrame()

    def _process_batch_daily(
        self,
        batch_df: pd.DataFrame,
        symbols: list[str],
        date: str,
        adjust: AdjustType = "qfq",
        count: int | None = None,
    ) -> dict[str, pd.DataFrame]:
        """批量下载结果处理：将 pro.daily(trade_date=...) 结果拆分为每股票一个 DataFrame"""
        import pandas as pd

        _pd = pd
        # 列映射
        col_map = {"trade_date": "date", "vol": "volume", "pct_chg": "change_pct"}
        batch_df = batch_df.rename(
            columns={k: v for k, v in col_map.items() if k in batch_df.columns}
        )
        batch_df["date"] = _pd.to_datetime(batch_df["date"])
        # ts_code -> symbol: 000001.SZ -> 000001.SZ (大写以匹配 _read_all_symbols_txt)
        batch_df["symbol"] = batch_df["ts_code"].apply(
            lambda x: f"{x.split('.')[0].upper()}.{x.split('.')[1].upper()}"
        )
        # 复权处理（单日批次锚到当日 = 最新交易日：qfq OHLC == raw OHLC，无需多拉一次 adj_factor）
        if adjust == "hfq":
            adj_df = self._pro.adj_factor(trade_date=self._normalize_date(date))
            if adj_df is None or adj_df.empty:
                raise RuntimeError(
                    f"Tushare adj_factor returned empty for trade_date={date}; "
                    "refusing to return unadjusted prices as hfq"
                )
            batch_df = batch_df.merge(
                adj_df[["ts_code", "adj_factor"]], on="ts_code", how="left"
            )
            batch_df["adj_factor"] = _pd.to_numeric(
                batch_df["adj_factor"], errors="coerce"
            )
            for col in ["open", "high", "low", "close"]:
                batch_df[col] = (
                    _pd.to_numeric(batch_df[col], errors="coerce")
                    * batch_df["adj_factor"]
                )
            batch_df = batch_df.drop(columns=["adj_factor"])
        # 数值列类型转换
        for col in ["open", "high", "low", "close", "volume", "amount"]:
            if col in batch_df.columns:
                batch_df[col] = _pd.to_numeric(batch_df[col], errors="coerce")
        # 单位转换
        if "amount" in batch_df.columns:
            batch_df["amount"] = batch_df["amount"] * 1000
        if "volume" in batch_df.columns:
            batch_df["volume"] = batch_df["volume"] * 100
        # 预先排序、设置索引并删列一次，避免 5500 次重复 pandas 索引构建触发路由 10s 超时
        batch_df = batch_df.sort_values("date", kind="mergesort")
        sym_arr = batch_df["symbol"].tolist()
        indexed = batch_df.drop(
            columns=["ts_code", "symbol"], errors="ignore"
        ).set_index("date")
        indexed.index = _pd.DatetimeIndex(indexed.index)
        pos_map: dict[str, list[int]] = {}
        for idx_i, sym_val in enumerate(sym_arr):
            pos_map.setdefault(sym_val, []).append(idx_i)
        result = {}
        for s in symbols:
            positions = pos_map.get(self._normalize_symbol(s))
            if not positions:
                continue
            if count is not None and len(positions) > count:
                positions = positions[-count:]
            result[s] = indexed.iloc[positions]
        return result

    def get_stock_minute(
        self, symbol: str, date: str, freq: MinuteFreq = "5min"
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            freq_map = {
                "1min": "1",
                "5min": "5",
                "15min": "15",
                "30min": "30",
                "60min": "60",
            }
            period = freq_map.get(freq, "5")
            df = self._pro.stk_mins(
                ts_code=ts_symbol,
                start_date=self._normalize_date(date),
                end_date=self._normalize_date(date),
                period=period,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "trade_time": "date",
                    "vol": "volume",
                }
            )
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_minute for {symbol}: {e}")
            return pd.DataFrame()

    def get_call_auction(self, symbol: str, date: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.stk_auction(
                ts_code=ts_symbol, trade_date=self._normalize_date(date)
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_call_auction for {symbol}: {e}")
            return pd.DataFrame()

    # ==================== 2. 估值数据 ====================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            # 使用 pro.daily_basic(trade_date=...) 批量获取（单次 API 调用返回全市场）
            if start_date and start_date == end_date:
                try:
                    self._ensure_pro()
                    ts_date = self._normalize_date(start_date)
                    batch = self._call_pro_with_retry(
                        "daily_basic",
                        trade_date=ts_date,
                        # ts_code 必须显式请求：tushare 只返回 fields 里列出的列，
                        # 少了它下面 batch["ts_code"] 直接 KeyError，这个 bulk 优化
                        # 从未真正生效过，静默 fallback 回了 per-symbol 循环。
                        # pcf_ttm 不是 daily_basic 的合法字段（该接口没有这一列），
                        # 请求它没有意义，pcf_ratio 由 compute_derived_columns.py
                        # 从 operating_cf TTM 另算。
                        fields="ts_code,trade_date,pe,pe_ttm,pb,ps,ps_ttm,total_mv,circ_mv,turnover_rate,dv_ratio,dv_ttm",
                    )
                    if batch is not None and not batch.empty:
                        ts_symbols = {self._normalize_symbol(s): s for s in symbol}
                        batch = batch[batch["ts_code"].isin(ts_symbols)].copy()
                        if not batch.empty:
                            # 与 per-symbol 路径保持同一列名/单位/索引契约
                            batch = batch.rename(
                                columns={
                                    "trade_date": "date",
                                    "turnover_rate": "turnover_ratio",
                                    "pe": "pe_ratio_static",
                                    "pe_ttm": "pe_ratio",
                                    "pb": "pb_ratio",
                                    "ps": "ps_ratio_static",
                                    "ps_ttm": "ps_ratio",
                                    "total_mv": "market_cap",
                                    "circ_mv": "circulating_market_cap",
                                }
                            )
                            for col in ("market_cap", "circulating_market_cap"):
                                if col in batch.columns:
                                    batch[col] = batch[col] * 10000  # 万→元
                            if "turnover_ratio" in batch.columns:
                                # daily_basic returns percentage points; the
                                # canonical valuation contract stores a ratio.
                                batch["turnover_ratio"] = batch["turnover_ratio"] / 100.0
                            if "pe_ratio" in batch.columns:
                                # tushare 的 pe_ttm 就是 TTM 市盈率，pe_ratio 已经是
                                # 该值；pe_ttm 是 schema 独立列，两者取值理应相同。
                                batch["pe_ttm"] = batch["pe_ratio"]
                            batch["date"] = pd.to_datetime(batch["date"])
                            batch["_source"] = "tushare"

                            # 丢弃与 per-symbol 路径不一致的多余列（防止 schema 漂移）
                            expected_cols = {
                                "date", "pe_ratio_static", "pe_ratio", "pe_ttm", "pb_ratio",
                                "ps_ratio_static", "ps_ratio", "market_cap",
                                "circulating_market_cap", "dv_ratio", "dv_ttm", "turnover_ratio",
                                "_source", "ts_code",
                            }
                            extra = set(batch.columns) - expected_cols
                            if extra:
                                batch = batch.drop(columns=list(extra))

                            result = {}
                            for ts_code, grp in batch.groupby("ts_code"):
                                grp = grp.drop(columns=["ts_code"]).set_index("date")
                                result[ts_symbols[ts_code]] = grp.sort_index()
                            if result:
                                return result
                except Exception:
                    logger.debug(
                        "Batch get_valuation failed, falling back to per-symbol"
                    )
            return {s: self.get_valuation(s, start_date, end_date) for s in symbol}
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._call_pro_with_retry(
                "daily_basic",
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
                fields="trade_date,pe,pe_ttm,pb,ps,ps_ttm,total_mv,circ_mv,turnover_rate,dv_ratio,dv_ttm",
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "trade_date": "date",
                    "pe": "pe_ratio_static",
                    "pe_ttm": "pe_ratio",
                    "pb": "pb_ratio",
                    "ps": "ps_ratio_static",
                    "ps_ttm": "ps_ratio",
                    "total_mv": "market_cap",
                    "circ_mv": "circulating_market_cap",
                    "turnover_rate": "turnover_ratio",
                    "dv_ratio": "dv_ratio",
                    "dv_ttm": "dv_ttm",
                }
            )
            if "market_cap" in df.columns:
                df["market_cap"] = df["market_cap"] * 10000
            if "circulating_market_cap" in df.columns:
                df["circulating_market_cap"] = df["circulating_market_cap"] * 10000
            if "turnover_ratio" in df.columns:
                # daily_basic returns percentage points; the canonical
                # valuation contract stores a ratio.
                df["turnover_ratio"] = df["turnover_ratio"] / 100.0
            if "pe_ratio" in df.columns:
                # tushare pe_ttm 就是 TTM 市盈率，pe_ratio 已经是该值；
                # pe_ttm 是 schema 独立列，两者取值理应相同。
                df["pe_ttm"] = df["pe_ratio"]
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_valuation for {symbol}: {e}")
            return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(index_symbol)
            df = self._pro.index_dailybasic(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_valuation for {index_symbol}: {e}")
            return pd.DataFrame()

    # ==================== 3. 财务数据 ====================

    # 标准列名映射 - income表
    # 标准列名映射 - income 表
    #
    # 之前这里的 key 是 JoinQuant/东财风格（revenue/net_profit_parent/
    # sale_expense 等），不是 tushare income() 接口的真实字段名（tushare
    # 是 n_income/n_income_attr_p/sell_exp 这一套），rename 从未命中过任何
    # 列，keep_cols 过滤后基本只剩 pub_date。这里改成 tushare 官方文档字段名。
    _INCOME_COL_MAP: ClassVar[dict[str, str]] = {
        "revenue": "operating_revenue",
        "total_revenue": "total_revenue",
        "oper_cost": "operating_cost",
        "total_cogs": "total_operating_cost",
        "operate_profit": "operating_profit",
        "total_profit": "total_profit",
        "n_income": "net_profit",
        "n_income_attr_p": "net_profit_parent",
        "net_after_nr_lp_correct": "adjusted_net_profit",
        "sell_exp": "sale_expense",
        "admin_exp": "admin_expense",
        "fin_exp": "financial_expense",
        "rd_exp": "research_expense",
        "invest_income": "invest_income",
        "basic_eps": "eps",
        "diluted_eps": "diluted_eps",
        "income_tax": "income_tax_expense",
    }

    # 标准列名映射 - balancesheet 表
    _BALANCE_COL_MAP: ClassVar[dict[str, str]] = {
        "total_assets": "total_assets",
        "total_liab": "total_liabilities",
        "total_hldr_eqy_inc_min_int": "total_equity",
        "total_hldr_eqy_exc_min_int": "equity_parent",
        "total_cur_assets": "current_assets",
        "total_cur_liab": "current_liabilities",
        "total_nca": "non_current_assets",
        "total_ncl": "non_current_liabilities",
        "inventories": "inventory",
        "accounts_receiv": "accounts_receivable",
        "acct_payable": "accounts_payable",
        "money_cap": "cash_equivalents",
        "fix_assets": "fixed_assets",
        "intan_assets": "intangible_assets",
        "total_share": "total_shares",
    }

    # 标准列名映射 - cashflow 表
    _CASHFLOW_COL_MAP: ClassVar[dict[str, str]] = {
        "n_cashflow_act": "operating_cf",
        "c_fr_sale_sg": "goods_service_cash",
        "n_cashflow_inv_act": "investing_cf",
        "n_cash_flows_fnc_act": "financing_cf",
        "n_incr_cash_cash_equ": "net_increase_cash",
    }

    # 财务指标列名映射 - fina_indicator 表
    #
    # roe/roa/current_ratio/quick_ratio/eps/bps 本来就是 tushare 真实字段名，
    # 之前没错；错的是下面这几个：tushare 字段名和 schema 目标名撞了同一个
    # key（如 "roa" 既是 tushare 字段又恰好是目标名，纯属巧合），
    # gross_profit_margin/net_profit_margin/debt_to_asset/asset_turnover/
    # inventory_turnover/receivables_turnover 这几个 key 全部不存在于
    # fina_indicator（真实字段少一个下划线或叫别的名字），revenue/net_profit
    # 这两个绝对值字段 fina_indicator 根本不提供（它是比率+每股指标表，
    # 绝对值请走 get_financial 的 income 表），一并删除避免误导。
    _INDICATOR_COL_MAP: ClassVar[dict[str, str]] = {
        "roe": "roe",
        "roe_waa": "roe",
        "roa": "roa",
        "grossprofit_margin": "gross_profit_margin",
        "netprofit_margin": "net_profit_margin",
        "debt_to_assets": "debt_to_asset",
        "current_ratio": "current_ratio",
        "quick_ratio": "quick_ratio",
        "assets_turn": "asset_turnover",
        "inv_turn": "inventory_turnover",
        "ar_turn": "receivables_turnover",
        "eps": "eps",
        "bps": "bps",
    }

    # 报表期区间过滤：Q1/H1/9M/FY 按 end_date 月份判断，annual 只留 12 月，
    # ttm 取最近 4 期。与 akshare get_financial 的 period 语义保持一致。
    def _filter_by_period(self, df: pd.DataFrame, period: ReportPeriod) -> pd.DataFrame:
        if period == "annual":
            return df[df.index.month == 12]
        if period == "ttm":
            return df.tail(4)
        return df

    def get_financial(
        self, symbol: str, table: FinancialTable, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        """获取单只股票的财务三大报表（合并报表口径）。

        report_type='1' 过滤合并报表：tushare income/balancesheet/cashflow
        默认对同一 end_date 会返回多种 report_type（合并/母公司/调整前/
        调整后等），不过滤会导致同一 end_date 出现多行、下游 set_index
        后产生重复索引。'1' 是 tushare 官方文档定义的"合并报表"，
        与 get_finance_indicators／akshare get_financial 的默认口径一致。
        """
        api_name = {"income": "income", "balance": "balancesheet", "cashflow": "cashflow"}.get(table)
        if api_name is None:
            return pd.DataFrame()
        col_map = {
            "income": self._INCOME_COL_MAP,
            "balance": self._BALANCE_COL_MAP,
            "cashflow": self._CASHFLOW_COL_MAP,
        }[table]
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = getattr(self._pro, api_name)(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()

            if "report_type" in df.columns:
                df = df[df["report_type"].astype(str) == "1"]
            if df.empty:
                return pd.DataFrame()

            # 选择性映射：只转换存在的列
            rename_dict = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=rename_dict)

            df = OutputNormalizer.resolve_date_column(df)
            if "ann_date" in df.columns:
                df = df.rename(columns={"ann_date": "pub_date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            df = df[~df.index.duplicated(keep="last")]
            df = self._filter_by_period(df, period)
            if df.empty:
                return pd.DataFrame()
            # 只保留映射后的标准列 + pub_date
            canonical_cols = set(v for v in rename_dict.values())
            canonical_cols.add("pub_date")
            keep_cols = [c for c in df.columns if c in canonical_cols]
            df = df[keep_cols]
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_financial for {symbol}, table={table}: {e}")
            return pd.DataFrame()

    def get_finance_indicators(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fina_indicator(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()

            rename_dict = {
                k: v for k, v in self._INDICATOR_COL_MAP.items() if k in df.columns
            }
            df = df.rename(columns=rename_dict)

            df = OutputNormalizer.resolve_date_column(df)
            if "ann_date" in df.columns:
                df = df.rename(columns={"ann_date": "pub_date"})
            elif "f_ann_date" in df.columns:
                df = df.rename(columns={"f_ann_date": "pub_date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            # 同一 end_date 可能有多次修订（初次披露/更正），保留公告日最新的一条，
            # 避免下游按 date 索引时拿到重复行。
            df = df[~df.index.duplicated(keep="last")]
            # 只保留映射后的标准列 + pub_date
            canonical_cols = set(v for v in rename_dict.values())
            canonical_cols.add("pub_date")
            keep_cols = [c for c in df.columns if c in canonical_cols]
            df = df[keep_cols]
            df = df.sort_index()

            pct_cols = [
                "roe",
                "roa",
                "gross_profit_margin",
                "net_profit_margin",
                "debt_to_asset",
            ]
            for col in pct_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce") / 100.0

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_finance_indicators for {symbol}: {e}")
            return pd.DataFrame()

    def get_dividend(self, symbol: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.dividend(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "ex_date": "ex_date",
                "div_listed_date": "ex_date",
                "pay_date": "pay_date",
                "cash_dividend": "cash_dividend",
                "stock_dividend": "stock_dividend",
                "stock_split": "stock_split",
                "stk_ew_ratio": "stock_dividend",
                "stk_coverage": "stock_split",
            }
            rename_dict = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=rename_dict)

            if "ex_date" in df.columns:
                df["ex_date"] = pd.to_datetime(df["ex_date"])
                df = df.set_index("ex_date")
                df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_dividend for {symbol}: {e}")
            return pd.DataFrame()

    # ==================== 4. 指数与行业 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.index_daily(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date", "vol": "volume"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_daily for {symbol}: {e}")
            return pd.DataFrame()

    def get_index_components(self, index_symbol: str, date: str) -> list[str]:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(index_symbol)
            df = self._pro.index_weight(
                index_code=ts_symbol,
                start_date=self._normalize_date(date),
                end_date=self._normalize_date(date),
            )
            if df is None or df.empty:
                return []
            return df["con_code"].tolist()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_components for {index_symbol}: {e}")
            return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.sw_daily(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            # tushare sw_daily 返回字段:
            #   ts_code, trade_date, name, open, low, high, close,
            #   change, pct_change, vol, amount, pe, pb, float_mv, total_mv
            # schema industry_daily 字段:
            #   industry_code, industry_name, date, open, high, low, close,
            #   volume, amount, change_pct, _source
            df = df.rename(
                columns={
                    "trade_date": "date",
                    "ts_code": "industry_code",
                    "name": "industry_name",
                    "pct_change": "change_pct",
                    "vol": "volume",
                }
            )
            # 丢弃 schema 外的字段（pe/pb/float_mv/total_mv/change/symbol/...）
            schema_cols = {
                "industry_code", "industry_name", "date", "open", "high", "low",
                "close", "volume", "amount", "change_pct", "_source",
            }
            extra = [c for c in df.columns if c not in schema_cols]
            if extra:
                df = df.drop(columns=extra)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_industry_daily for {industry_name}: {e}")
            return pd.DataFrame()

    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        try:
            self._ensure_pro()
            df = self._pro.index_classify(level=level.split("_")[0].upper())
            if df is None or df.empty:
                return []
            return df["index_code"].tolist()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_industry_list: {e}")
            return []

    def get_industry_classification(
        self, symbols: list[str], level: IndustryLevel = "sw_l1"
    ) -> pd.DataFrame:
        """股票 → 申万行业映射。

        优先使用 ``index_member_all(ts_code=..., is_new='Y')`` 得到 L1/L2/L3 名称与代码；
        不可用或单行失败时退回 ``stock_basic`` 的行业字段（通常对应申万一级名称）。
        与 ``abstract_data_source`` / 缓存表 ``industry`` 对齐，不再误用 ``index_classify``。
        """
        try:
            if isinstance(symbols, str):
                symbols = [symbols]
            if not symbols:
                return pd.DataFrame()
            self._ensure_pro()
            level_primary = {
                "sw_l1": "industry_l1",
                "sw_l2": "industry_l2",
                "sw_l3": "industry_l3",
            }
            code_primary = {"sw_l1": "l1_code", "sw_l2": "l2_code", "sw_l3": "l3_code"}
            member_fn = getattr(self._pro, "index_member_all", None)
            rows: list[dict] = []
            for symbol in symbols:
                ts_code = self._normalize_symbol(symbol)
                row = {
                    "symbol": symbol,
                    "industry": None,
                    "industry_code": None,
                    "industry_l1": pd.NA,
                    "industry_l2": pd.NA,
                    "industry_l3": pd.NA,
                    "source": "tushare",
                }
                ok = False
                if callable(member_fn):
                    try:
                        memb = member_fn(ts_code=ts_code, is_new="Y")
                        if memb is not None and not memb.empty:
                            if "out_date" in memb.columns:
                                active = memb[memb["out_date"].isna()]
                                if not active.empty:
                                    memb = active
                            sort_cols = [
                                c
                                for c in ("in_date", "l3_code", "ts_code")
                                if c in memb.columns
                            ]
                            memb = memb.sort_values(sort_cols) if sort_cols else memb
                            memb = (
                                memb.drop_duplicates(subset=["ts_code"], keep="last")
                                if "ts_code" in memb.columns
                                else memb
                            )
                            rec = memb.iloc[0]
                            if pd.notna(rec.get("l1_name")):
                                row["industry_l1"] = rec.get("l1_name")
                            if pd.notna(rec.get("l2_name")):
                                row["industry_l2"] = rec.get("l2_name")
                            if pd.notna(rec.get("l3_name")):
                                row["industry_l3"] = rec.get("l3_name")
                            pcol = level_primary.get(level, "industry_l1")
                            ccol = code_primary.get(level, "l1_code")
                            pname = {
                                "industry_l1": "l1_name",
                                "industry_l2": "l2_name",
                                "industry_l3": "l3_name",
                            }.get(pcol)
                            row["industry"] = (
                                rec.get(pname) if pname else row.get("industry_l1")
                            )
                            row["industry_code"] = rec.get(ccol)
                            ok = True
                    except Exception as inner:
                        logger.debug("index_member_all for %s: %s", ts_code, inner)
                if not ok:
                    try:
                        basic = self._pro.stock_basic(
                            ts_code=ts_code, fields="ts_code,industry"
                        )
                        if basic is not None and not basic.empty:
                            ind = basic.iloc[0].get("industry")
                            if ind is not None and str(ind).strip():
                                row["industry_l1"] = ind
                                row["industry"] = ind
                                row["industry_code"] = pd.NA
                                row["source"] = "tushare_stock_basic"
                                ok = True
                    except Exception as inner:
                        logger.debug("stock_basic industry for %s: %s", ts_code, inner)
                rows.append(row)
                if callable(member_fn) and ok and row["source"] == "tushare":
                    time.sleep(0.05)
            return pd.DataFrame(rows)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_industry_classification: {e}")
            return pd.DataFrame()

    # ==================== 5. 宏观与情绪 ====================

    def get_bond_yield(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.cb_rate(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_bond_yield: {e}")
            return pd.DataFrame()

    def get_market_spot(self, date: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.daily(trade_date=self._normalize_date(date))
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_market_spot for {date}: {e}")
            return pd.DataFrame()

    def get_money_flow(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """个股日度分级资金流向。

        **与东财数据源的区别**：此处使用 TuShare ``moneyflow``（特大/大/中/小单买卖额，
        与 ``abstract_data_source`` / 缓存 ``money_flow`` 表语义一致）。
        不再使用 ``moneyflow_hsgt``（个股维度下偏沪深港通通道，与大中小单含义不同）。
        金额单位为 **元**：tushare moneyflow 接口官方文档固定单位是"万元"，
        无条件乘 ``1e4``（不按数值量级猜测——超大盘股单日资金流可能就超过
        50 亿元，用量级判断会误判成"已经是元"而漏乘）。

        输出列（向后兼容）：
            - 净额（已有）：``net_inflow``, ``super_large_net_inflow``, ``large_net_inflow``,
              ``medium_net_inflow``, ``small_net_inflow``
            - 原始买卖额（新增，筹码 HHI 因子必需，参见
              ``docs/factors/factor_gap_full.md`` §7.2 筹码 #6/#7）：
              ``buy_lg_amount``, ``sell_lg_amount``, ``buy_sm_amount``, ``sell_sm_amount``,
              ``buy_elg_amount``, ``sell_elg_amount``
        """
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            mf = getattr(self._pro, "moneyflow", None)
            if not callable(mf):
                logger.warning("Tushare pro has no moneyflow API")
                return pd.DataFrame()
            df = mf(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                dt = pd.to_datetime(df["trade_date"], errors="coerce")
            elif "date" in df.columns:
                dt = pd.to_datetime(df["date"], errors="coerce")
            else:
                return pd.DataFrame()

            tier_specs = (
                ("elg", "super_large_net_inflow"),
                ("lg", "large_net_inflow"),
                ("md", "medium_net_inflow"),
                ("sm", "small_net_inflow"),
            )
            out = pd.DataFrame(index=pd.RangeIndex(len(df)))
            out["date"] = dt
            tier_cols: list[str] = []
            # 原始买卖额列名（保留供筹码 #6/#7 HHI 因子使用）
            raw_amount_cols: list[str] = []
            for tag, dst in tier_specs:
                bcol = scol = None
                for b in (f"buy_{tag}_amount", f"buy_{tag}_amt"):
                    if b in df.columns:
                        bcol = b
                        break
                for s in (f"sell_{tag}_amount", f"sell_{tag}_amt"):
                    if s in df.columns:
                        scol = s
                        break
                if bcol and scol:
                    buy_s = pd.to_numeric(df[bcol], errors="coerce")
                    sell_s = pd.to_numeric(df[scol], errors="coerce")
                    out[dst] = buy_s - sell_s
                    tier_cols.append(dst)
                    # 保留原始买卖额 6 列（lg/sm/elg 三档），筹码 HHI 必需
                    buy_col_name = bcol if bcol.startswith("buy_") else f"buy_{tag}_amount"
                    sell_col_name = scol if scol.startswith("sell_") else f"sell_{tag}_amount"
                    out[buy_col_name] = buy_s
                    out[sell_col_name] = sell_s
                    raw_amount_cols.extend((buy_col_name, sell_col_name))
                else:
                    out[dst] = pd.NA

            if "net_mf_amount" in df.columns:
                out["net_inflow"] = pd.to_numeric(df["net_mf_amount"], errors="coerce")
            elif tier_cols:
                out["net_inflow"] = out[tier_cols].fillna(0).sum(axis=1)
            else:
                out["net_inflow"] = pd.NA

            # tushare moneyflow 接口的金额字段官方文档固定单位是"万元"
            # （buy_*_amount / sell_*_amount / net_mf_amount 均是），不是按数值
            # 量级猜的。之前用 "abs(max) < 5e5 才当作万元" 的启发式：
            # 1) 超大盘股单日资金流可能就超过 50 亿元（5e5 万元），会被误判成
            #    "已经是元" 而漏乘 1e4，少算 10000 倍；
            # 2) MoneyFlowLoader._normalize_units 对同一份数据又做了一次几乎
            #    相同的猜测式缩放，两层叠加会把同一个值放大 1e8 倍
            #    （该 loader 侧的启发式已在这版删除，这里改成无条件缩放，
            #    从根上保证只缩放一次）。
            money_cols = ["net_inflow"] + [d for _, d in tier_specs] + raw_amount_cols
            for c in money_cols:
                if c in out.columns:
                    out[c] = pd.to_numeric(out[c], errors="coerce") * 1e4

            out = out.dropna(subset=["date"]).sort_values("date").copy()
            out = out.set_index(pd.DatetimeIndex(out["date"], name="date"))
            out = out.drop(columns=["date"])
            return out.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_money_flow for {symbol}: {e}")
            return pd.DataFrame()

    def get_north_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.moneyflow_hsgt(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()

            # Map distinct source columns to distinct targets to avoid duplicate columns
            col_map = {
                "trade_date": "date",
                "hgt_netbuy": "sh_north_net_inflow",
                "sgt_netbuy": "sz_north_net_inflow",
                "north_netbuy": "net_inflow",
                "north_money": "north_net_inflow",
                "south_netbuy": "south_net_inflow",
                "south_money": "south_net_inflow",
            }
            rename_dict = {k: v for k, v in col_map.items() if k in df.columns}
            df = df.rename(columns=rename_dict)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_north_money: {e}")
            return pd.DataFrame()

    def get_south_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """南向资金（港股通）日度净流入，与东方财富适配器返回值形态一致：`DatetimeIndex` + 列 ``net_inflow``。

        数据来源于 ``moneyflow_hsgt`` 中的南向口径列（合并 ``ggt_*`` / ``south_money`` 等）。
        """
        try:
            self._ensure_pro()
            df = self._pro.moneyflow_hsgt(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            td_col = "trade_date" if "trade_date" in df.columns else None
            if td_col is None:
                return pd.DataFrame()
            dt_idx = pd.to_datetime(df[td_col], errors="coerce")

            vals: pd.Series | None = None
            for nm in ("south_money", "south_netbuy"):
                if nm in df.columns:
                    vals = pd.to_numeric(df[nm], errors="coerce")
                    break
            if vals is None:
                cand = []
                for c in df.columns:
                    if not isinstance(c, str):
                        continue
                    lc = c.lower()
                    if lc.startswith("ggt") and ("net" in lc or "buy" in lc):
                        cand.append(c)
                if cand:
                    vals = (
                        df[cand]
                        .apply(pd.to_numeric, errors="coerce")
                        .fillna(0.0)
                        .sum(axis=1)
                    )
            if vals is None:
                return pd.DataFrame()

            resp = pd.DataFrame(
                {"net_inflow": vals}, index=pd.DatetimeIndex(dt_idx, name="date")
            )
            resp = resp[~resp.index.isna()].sort_index()
            return resp[~resp.index.duplicated(keep="last")]
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_south_money: {e}")
            return pd.DataFrame()

    def get_north_money_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            # HK 代码直接使用,不通过 _normalize_symbol (它仅支持 A 股 SH/SZ/BJ)
            if symbol.upper().endswith(".HK"):
                ts_symbol = symbol.upper()
            else:
                ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.hk_hold(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            # hk_hold 返回列: [code, trade_date, ts_code, name, vol, ratio, exchange]
            # end_date 分支胜出时丢弃 ann_date（与历史链式代码语义一致）
            used_end = "trade_date" not in df.columns and "end_date" in df.columns
            df = OutputNormalizer.resolve_date_column(
                df, prefer=("trade_date", "end_date", "ann_date")
            )
            if used_end and "ann_date" in df.columns:
                df = df.drop(columns=["ann_date"])
            rename = {}
            if "vol" in df.columns:
                rename["vol"] = "hold_shares"
            if "amount" in df.columns:
                rename["amount"] = "hold_amount"
            # hk_hold 返回 ratio; 字段对齐 schema 的 holding_ratio (经别名映射)
            if "ratio" in df.columns and "hold_ratio" not in df.columns:
                rename["ratio"] = "hold_ratio"
            if rename:
                df = df.rename(columns=rename)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            if isinstance(e, (TypeError, AttributeError)):
                logger.debug("get_north_money_holdings for %s: %s (expected for non-HK symbols)", symbol, e)
            else:
                logger.error(f"get_north_money_holdings for {symbol}: {e}")
            return pd.DataFrame()

    def get_analyst_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            norm_start = self._normalize_date(start_date) if start_date else None
            norm_end = self._normalize_date(end_date) if end_date else None
            try:
                df = self._pro.consensus(
                    ts_code=ts_symbol, start_date=norm_start, end_date=norm_end
                )
                if df is not None and not df.empty:
                    # trade_date 存在: ann_date→announce_date 另存; 否则 ann_date→date
                    # （原 col_map 写法靠 dict 键覆盖实现同一语义，晦涩易错）
                    if "trade_date" in df.columns:
                        df = df.rename(
                            columns={
                                k: v
                                for k, v in {
                                    "trade_date": "date",
                                    "end_date": "report_date",
                                    "ann_date": "announce_date",
                                }.items()
                                if k in df.columns
                            }
                        )
                    else:
                        df = OutputNormalizer.resolve_date_column(
                            df, prefer=("ann_date",)
                        )
                        if "end_date" in df.columns:
                            df = df.rename(columns={"end_date": "report_date"})
                    if "date" in df.columns:
                        df["date"] = pd.to_datetime(df["date"])
                        df = df.set_index("date")
                        df.index = pd.DatetimeIndex(df.index)
                    return df.sort_index()
            except NotImplementedError:
                raise
            except Exception as e:
                err = classify_error(e)
                if err is ErrorType.RETRYABLE:
                    raise
                raise NotImplementedError(f"Tushare consensus API failed: {e}") from e
            msg = (
                "Tushare get_analyst_forecast requires pro license for "
                "consensus API; forecast() returns 业绩预告 (performance guidance) "
                "which is semantically different and won't be silently substituted."
            )
            raise NotImplementedError(msg)
        except NotImplementedError:
            raise
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_analyst_forecast for {symbol}: {e}")
            return pd.DataFrame()

    def get_shareholder_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.stk_holdernumber(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "trade_date": "date",
                "holder_num": "shareholder_count",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "ann_date" in df.columns and "date" not in df.columns:
                df = df.rename(columns={"ann_date": "date"})
            elif "ann_date" in df.columns:
                df = df.drop(columns=["ann_date"], errors="ignore")
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_shareholder_data for {symbol}: {e}")
            return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            indicator_map = {
                "cpi": "cpi",
                "ppi": "ppi",
                "pmi": "pmi",
                "shibor": "shibor",
                "gdp": "gdp",
                "m2": "m2",
                "social_financing": "tfinancing",
                "gold": "gold",
                "crude_oil": "crude_oil",
                "currency": "currency",
            }
            api_field = indicator_map.get(indicator_type.lower(), indicator_type)
            if api_field == "cpi":
                df = self._pro.cn_cpi(
                    start_month=self._normalize_date(start_date)[:6]
                    if start_date
                    else None,
                    end_month=self._normalize_date(end_date)[:6] if end_date else None,
                )
            elif api_field == "ppi":
                df = self._pro.cn_ppi(
                    start_month=self._normalize_date(start_date)[:6]
                    if start_date
                    else None,
                    end_month=self._normalize_date(end_date)[:6] if end_date else None,
                )
            elif api_field == "pmi":
                df = self._pro.cn_pmi(
                    start_month=self._normalize_date(start_date)[:6]
                    if start_date
                    else None,
                    end_month=self._normalize_date(end_date)[:6] if end_date else None,
                )
            elif api_field == "shibor":
                df = self._pro.shibor(
                    start_date=self._normalize_date(start_date),
                    end_date=self._normalize_date(end_date),
                )
            elif api_field == "gdp":
                df = self._pro.cn_gdp(
                    start_year=self._normalize_date(start_date)[:4]
                    if start_date
                    else None,
                    end_year=self._normalize_date(end_date)[:4] if end_date else None,
                )
            elif api_field == "m2":
                df = self._pro.cn_m(
                    start_month=self._normalize_date(start_date)[:6]
                    if start_date
                    else None,
                    end_month=self._normalize_date(end_date)[:6] if end_date else None,
                )
            elif api_field == "tfinancing":
                df = self._pro.sf_month(
                    start_month=self._normalize_date(start_date)[:6]
                    if start_date
                    else None,
                    end_month=self._normalize_date(end_date)[:6] if end_date else None,
                )
            elif api_field == "gold":
                df = self._pro.sge_daily(
                    start_date=self._normalize_date(start_date),
                    end_date=self._normalize_date(end_date),
                )
            elif api_field == "crude_oil":
                df = self._pro.crude_oil(
                    start_date=self._normalize_date(start_date),
                    end_date=self._normalize_date(end_date),
                )
            elif api_field == "currency":
                df = self._pro.fx_daily(
                    start_date=self._normalize_date(start_date),
                    end_date=self._normalize_date(end_date),
                )
            else:
                return pd.DataFrame()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_macro_indicator for {indicator_type}: {e}")
            return pd.DataFrame()

    # ==================== 6. 辅助数据 ====================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        try:
            self._ensure_pro()
            df = self._pro.trade_cal(
                exchange="SSE",
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DatetimeIndex([])
            trading_days = df[pd.to_numeric(df["is_open"], errors="coerce") == 1]["cal_date"]
            dates = pd.to_datetime(trading_days)
            dates = dates.sort_values()
            if count is not None:
                dates = dates[-count:]
            return pd.DatetimeIndex(dates)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_trading_calendar: {e}")
            return pd.DatetimeIndex([])

    def get_stock_info(self, symbol: str) -> dict:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.stock_basic(
                ts_code=ts_symbol, fields="ts_code,name,industry,list_date,delist_date"
            )
            if df is None or df.empty:
                return {}
            row = df.iloc[0]
            return {
                "name": row.get("name"),
                "industry": row.get("industry"),
                "list_date": row.get("list_date"),
                "delist_date": row.get("delist_date", None),
                "special_name": None,
            }
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_info for {symbol}: {e}")
            return {}

    def get_ah_premium(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            if symbol is None:
                logger.warning(
                    "get_ah_premium: Tushare does not support market-wide AH premium"
                )
                return pd.DataFrame()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.ah_daily(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_ah_premium for {symbol}: {e}")
            return pd.DataFrame()

    def get_margin_trading(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.margin(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                # tushare margin API 返回字段:
                #   trade_date, ts_code, rzye, rzmre, rzche, rqyl, rqmcl, rqmc,
                #   rqye, rzrqye, exchange_id
                # schema margin_trading 字段:
                #   symbol, date, margin_balance, margin_buy, margin_repay,
                #   short_balance, short_sell, _source
                # Mapping:
                #   rzye  → margin_balance   (融资余额)
                #   rzmre → margin_buy       (融资买入额)
                #   rzche → margin_repay     (融资偿还额)
                #   rqyl  → short_balance     (融券余额)
                #   rqmc  → short_sell        (融券卖出量)
                #   trade_date → date
                #   exchange_id → symbol (归一 SSE/SZSE → SSE.SH/SZSE.SZ)
                # 不在 schema 的字段（rqmcl 融券偿还 / rqye 融券余量 / rzrqye 融资融券余额）
                # 通过 schema 集合差集丢弃，避免 schema drift。
                df = df.rename(
                    columns={
                        "trade_date": "date",
                        "rzye": "margin_balance",
                        "rzmre": "margin_buy",
                        "rzche": "margin_repay",
                        "rqyl": "short_balance",
                        "rqmc": "short_sell",
                        "exchange_id": "symbol",
                    }
                )
                # 把 'SSE'/'SZSE' 归一为 symbol 风格 'SSE.SH'/'SZSE.SZ'
                if "symbol" in df.columns:
                    df["symbol"] = df["symbol"].map(
                        lambda x: {"SSE": "SSE.SH", "SZSE": "SZSE.SZ"}.get(str(x).upper(), str(x))
                    )
                # 丢弃 schema 外的 tushare 原列（rqmcl / rqye / rzrqye）
                schema_cols = {
                    "symbol", "date", "margin_balance", "margin_buy",
                    "margin_repay", "short_balance", "short_sell", "_source",
                }
                extra = [c for c in df.columns if c not in schema_cols]
                if extra:
                    df = df.drop(columns=extra)
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_margin_trading for {symbol}: {e}")
            return pd.DataFrame()

    # ==================== 7-12. 扩展方法 ====================

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            norm_date = self._normalize_date(date)
            if not norm_date:
                return pd.DataFrame()
            df = self._pro.top_list(trade_date=norm_date)
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(
                    columns={
                        "trade_date": "date",
                        "ts_code": "symbol",
                        "pct_chg": "change_pct",
                        "buy": "buy_amount",
                        "sell": "sell_amount",
                    }
                )
                df["date"] = pd.to_datetime(df["date"])
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_dragon_tiger_list for {date}: {e}")
            return pd.DataFrame()

    def get_dragon_tiger_summary(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            norm_start = self._normalize_date(start_date) if start_date else None
            norm_end = self._normalize_date(end_date) if end_date else None
            df = self._pro.top_list(
                ts_code=ts_symbol, start_date=norm_start, end_date=norm_end
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(
                    columns={
                        "trade_date": "date",
                        "ts_code": "symbol",
                        "pct_chg": "change_pct",
                        "buy": "buy_amount",
                        "sell": "sell_amount",
                    }
                )
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date").sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_dragon_tiger_summary for {symbol}: {e}")
            return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        try:
            self._ensure_pro()
            norm_date = self._normalize_date(date)
            if not norm_date:
                return pd.DataFrame()
            df = self._pro.limit_list_d(trade_date=norm_date)
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_limit_up_pool for {date}: {e}")
            return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            norm_date = self._normalize_date(date)
            if not norm_date:
                return pd.DataFrame()
            df = self._pro.limit_list_d(trade_date=norm_date)
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_limit_down_pool for {date}: {e}")
            return pd.DataFrame()

    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            norm_start = self._normalize_date(start_date) if start_date else None
            norm_end = self._normalize_date(end_date) if end_date else None
            df = self._pro.limit_list_d(start_date=norm_start, end_date=norm_end)
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date").sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_limit_stats for {start_date}-{end_date}: {e}")
            return pd.DataFrame()

    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            # stk_limit 为单日接口：按 end_date 查询（管线始终以 start==end 调用）
            norm_end = self._normalize_date(end_date) if end_date else None
            df = self._pro.stk_limit(trade_date=norm_end)
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date").sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_limit_list for {symbol}: {e}")
            return pd.DataFrame()

    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_equity_pledge(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.pledge_detail(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_equity_pledge for {symbol}: {e}")
            return pd.DataFrame()

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            if symbol is not None:
                ts_symbol = self._normalize_symbol(symbol)
                df = self._pro.share_float(
                    ts_code=ts_symbol,
                    start_date=self._normalize_date(start_date),
                    end_date=self._normalize_date(end_date),
                )
            else:
                df = self._pro.share_float(
                    start_date=self._normalize_date(start_date),
                    end_date=self._normalize_date(end_date),
                )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_restricted_release for {symbol}: {e}")
            return pd.DataFrame()

    def get_goodwill_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fina_indicator(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            if "goodwill" in df.columns:
                df = df[df["goodwill"].notna()]
            if df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df)
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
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
            logger.error(f"get_goodwill_data for {symbol}: {e}")
            return pd.DataFrame()

    def get_repurchase_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.repurchase(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_repurchase_data for {symbol}: {e}")
            return pd.DataFrame()

    def get_performance_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.forecast(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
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
            logger.error(f"get_performance_forecast for {symbol}: {e}")
            return pd.DataFrame()

    def get_performance_express(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.express(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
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
            logger.error(f"get_performance_express for {symbol}: {e}")
            return pd.DataFrame()

    def get_institutional_research(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            norm_start = self._normalize_date(start_date) if start_date else None
            norm_end = self._normalize_date(end_date) if end_date else None
            df = self._pro.stk_surv(
                ts_code=ts_symbol, start_date=norm_start, end_date=norm_end
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_institutional_research for {symbol}: {e}")
            return pd.DataFrame()

    def get_broker_recommend(self, report_date: str | None = None) -> pd.DataFrame:
        try:
            self._ensure_pro()
            norm_month = self._normalize_date(report_date)[:6] if report_date else None
            df = self._pro.broker_recommend(month=norm_month)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_broker_recommend for {report_date}: {e}")
            return pd.DataFrame()

    def get_chip_distribution(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            norm_start = self._normalize_date(start_date) if start_date else None
            norm_end = self._normalize_date(end_date) if end_date else None
            df = self._pro.cyq_chips(
                ts_code=ts_symbol, start_date=norm_start, end_date=norm_end
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_chip_distribution for {symbol}: {e}")
            return pd.DataFrame()

    def get_concept_list(self) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.ths_index()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_concept_list: {e}")
            return pd.DataFrame()

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.ths_member(ts_code=concept_code)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_concept_constituents for {concept_code}: {e}")
            return pd.DataFrame()

    def get_concept_detail(self, date: str) -> pd.DataFrame:
        """Point-in-time concept member snapshot for one trading date.

        Uses tushare ``concept_detail`` (同花顺概念), which returns all concept
        members effective on ``date``. Output schema (after column rename):
          - concept_code: 概念代码 (700xxx.TI for 同花顺 / 8xxxxx.TI for 东方财富)
          - concept_name: 概念名称
          - symbol: 个股 ts_code (e.g. 000001.SZ)
          - name: 个股名称

        Used by ``scripts/data/backfill_concept_pit.py`` for historical PIT.
        """
        try:
            self._ensure_pro()
            df = self._pro.concept_detail(trade_date=self._normalize_date(date))
            if df is None or df.empty:
                return pd.DataFrame()
            # Normalize columns: tushare returns [id, concept_name, ts_code,
            # name, in_date, out_date, ...]. We need (concept_code, symbol, name).
            rename = {}
            if "ts_code" in df.columns and "symbol" not in df.columns:
                rename["ts_code"] = "symbol"
            if "concept_code" not in df.columns:
                # tushare uses 'id' as concept_code (e.g. 'TS2', 'TI700301')
                if "id" in df.columns:
                    rename["id"] = "concept_code"
            if rename:
                df = df.rename(columns=rename)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_concept_detail for {date}: {e}")
            return pd.DataFrame()

    def get_stock_industry(self, symbol: str) -> dict:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.stock_basic(
                ts_code=ts_symbol, fields="ts_code,name,industry"
            )
            if df is None or df.empty:
                return {}
            row = df.iloc[0]
            return {
                "symbol": symbol,
                "industry": row.get("industry"),
            }
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_industry for {symbol}: {e}")
            return {}

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.namechange(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_name_history for {symbol}: {e}")
            return pd.DataFrame()

    def get_stock_list(self) -> list[str]:
        """全市场上市股票代码列表（list_status=L，格式 000001.SZ）。"""
        try:
            self._ensure_pro()
            df = self._pro.stock_basic(list_status="L", fields="ts_code")
            if df is None or df.empty:
                return []
            return sorted(c for c in df["ts_code"].dropna().unique() if c)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_list: {e}")
            return []

    def get_st_stocks(self) -> list[str]:
        try:
            self._ensure_pro()
            df = self._pro.stock_basic(list_status="L")
            if df is None or df.empty:
                return []
            st_df = df[df["name"].str.contains("ST", na=False)]
            codes = st_df["ts_code"].tolist()
            return [self._normalize_symbol(c) for c in codes if c]
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_st_stocks: {e}")
            return []

    def get_hk_stock_connect(self, hs_type: str = "SH") -> list[str]:
        try:
            self._ensure_pro()
            df = self._pro.hs_const(hs_type=hs_type)
            if df is None or df.empty:
                return []
            codes = df["ts_code"].tolist()
            return [self._normalize_symbol(c) for c in codes if c]
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_hk_stock_connect: {e}")
            return []

    def get_etf_list(self) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.fund_basic(market="E")
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_etf_list: {e}")
            return pd.DataFrame()

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fund_daily(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_etf_hist for {symbol}: {e}")
            return pd.DataFrame()

    def get_fund_nav(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fund_nav(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "nav_date" in df.columns:
                df = df.rename(columns={"nav_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_fund_nav for {symbol}: {e}")
            return pd.DataFrame()

    def get_fund_share(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """ETF/基金 份额变化 (D10 申赎数据源)。

        Returns:
            DataFrame 索引 date, 列 ts_code/fd_share/fund_type/_source。
            empty if API 未配置或无数据。
        """
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fund_share(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns and "date" not in df.columns:
                df = df.rename(columns={"trade_date": "date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_fund_share for {symbol}: {e}")
            return pd.DataFrame()

    def get_option_list(self, exchange: str = "SSE") -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.opt_basic(exchange=exchange)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_option_list: {e}")
            return pd.DataFrame()

    def get_option_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.opt_daily(
                ts_code=symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_option_hist for {symbol}: {e}")
            return pd.DataFrame()

    def get_convert_bond_list(self) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.cb_basic()
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_convert_bond_list: {e}")
            return pd.DataFrame()

    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.cb_daily(
                ts_code=symbol or None,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_convert_bond_hist for {symbol}: {e}")
            return pd.DataFrame()

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(fund_code)
            df = self._pro.fund_portfolio(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            # Tushare pro.fund_portfolio 返回列:
            # ts_code, ann_date, end_date, symbol, mkv, amount, stk_mkv_ratio
            col_map = {
                "ann_date": "date",
                "mkv": "market_value",
                "amount": "shares",
                "stk_mkv_ratio": "weight",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "ts_code" in df.columns:
                df = df.rename(columns={"ts_code": "fund_code"})
            # tushare 已返回 stock symbol，不需要从 fund_code 推导
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
                df = df.sort_index()
            keep_cols = ["fund_code", "symbol", "weight", "shares", "market_value"]
            keep_cols = [c for c in keep_cols if c in df.columns]
            df = df[keep_cols]
            df["_source"] = "tushare"
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_fund_portfolio for {fund_code}: {e}")
            return pd.DataFrame()

    def get_lof_list(self) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.fund_basic(market="O")
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_lof_list: {e}")
            return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.fund_basic()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "ts_code": "fund_code",
                "name": "name",
                "management": "management",
                "custodian": "custodian",
                "issue_date": "issue_date",
                "found_date": "found_date",
                "invest_type": "invest_type",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "type" in df.columns and "fund_type" not in df.columns:
                df["fund_type"] = df["type"]
            keep = [
                "fund_code",
                "name",
                "fund_type",
                "management",
                "custodian",
                "issue_date",
                "found_date",
                "invest_type",
            ]
            keep = [c for c in keep if c in df.columns]
            df = df[keep]
            df["_source"] = "tushare"
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_fund_list: {e}")
            return pd.DataFrame()

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            start_month = self._normalize_date(start_date)[:6] if start_date else None
            end_month = self._normalize_date(end_date)[:6] if end_date else None
            df = self._pro.cn_cpi(start_month=start_month, end_month=end_month)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_cpi_data: {e}")
            return pd.DataFrame()

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            start_month = self._normalize_date(start_date)[:6] if start_date else None
            end_month = self._normalize_date(end_date)[:6] if end_date else None
            df = self._pro.cn_ppi(start_month=start_month, end_month=end_month)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_ppi_data: {e}")
            return pd.DataFrame()

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            start_month = self._normalize_date(start_date)[:6] if start_date else None
            end_month = self._normalize_date(end_date)[:6] if end_date else None
            df = self._pro.cn_pmi(start_month=start_month, end_month=end_month)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_pmi_index: {e}")
            return pd.DataFrame()

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            start_month = self._normalize_date(start_date)[:6] if start_date else None
            end_month = self._normalize_date(end_date)[:6] if end_date else None
            df = self._pro.cn_m(start_month=start_month, end_month=end_month)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_m2_supply: {e}")
            return pd.DataFrame()

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            start_year = self._normalize_date(start_date)[:4] if start_date else None
            end_year = self._normalize_date(end_date)[:4] if end_date else None
            df = self._pro.cn_gdp(start_year=start_year, end_year=end_year)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_gdp: {e}")
            return pd.DataFrame()

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.sge_daily(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_gold_price: {e}")
            return pd.DataFrame()

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.crude_oil(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_crude_oil: {e}")
            return pd.DataFrame()

    def get_commodity_futures_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """国内商品期货日线数据

        Tushare: pro.futures_daily
        symbol 格式: ts_code 如 "RB9999.XDCE", "CU9999.XSGE"
        """
        try:
            self._ensure_pro()
            df = self._pro.fut_daily(
                ts_code=symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "trade_date": "date",
                    "vol": "volume",
                    "oi": "open_interest",
                }
            )
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"])
            df = df.set_index("date").sort_index()
            df.index = pd.DatetimeIndex(df.index)
            schema_cols = ["open", "high", "low", "close", "volume", "open_interest"]
            existing = [c for c in schema_cols if c in df.columns]
            df = self._to_numeric_cols(df, existing)
            result = df[existing]
            if start_date:
                result = result[result.index >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result.index <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_commodity_futures_daily({symbol}): {e}")
            return pd.DataFrame()

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.shibor(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_shibor_rate: {e}")
            return pd.DataFrame()

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            start_month = self._normalize_date(start_date)[:6] if start_date else None
            end_month = self._normalize_date(end_date)[:6] if end_date else None
            df = self._pro.sf_month(start_month=start_month, end_month=end_month)
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_social_financing: {e}")
            return pd.DataFrame()

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.external(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_foreign_trade: {e}")
            return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.fx_daily(
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_currency_exchange_rate: {e}")
            return pd.DataFrame()

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            results = []
            for indicator in indicators:
                indicator_lower = indicator.lower()
                if indicator_lower == "cpi":
                    df = self._pro.cn_cpi(
                        start_month=self._normalize_date(start_date)[:6]
                        if start_date
                        else None,
                        end_month=self._normalize_date(end_date)[:6]
                        if end_date
                        else None,
                    )
                elif indicator_lower == "ppi":
                    df = self._pro.cn_ppi(
                        start_month=self._normalize_date(start_date)[:6]
                        if start_date
                        else None,
                        end_month=self._normalize_date(end_date)[:6]
                        if end_date
                        else None,
                    )
                elif indicator_lower == "pmi":
                    df = self._pro.cn_pmi(
                        start_month=self._normalize_date(start_date)[:6]
                        if start_date
                        else None,
                        end_month=self._normalize_date(end_date)[:6]
                        if end_date
                        else None,
                    )
                elif indicator_lower == "m2":
                    df = self._pro.cn_m(
                        start_month=self._normalize_date(start_date)[:6]
                        if start_date
                        else None,
                        end_month=self._normalize_date(end_date)[:6]
                        if end_date
                        else None,
                    )
                elif indicator_lower == "gdp":
                    df = self._pro.cn_gdp(
                        start_year=self._normalize_date(start_date)[:4]
                        if start_date
                        else None,
                        end_year=self._normalize_date(end_date)[:4]
                        if end_date
                        else None,
                    )
                elif indicator_lower == "gold":
                    df = self._pro.sge_daily(
                        start_date=self._normalize_date(start_date),
                        end_date=self._normalize_date(end_date),
                    )
                elif indicator_lower == "crude_oil":
                    df = self._pro.crude_oil(
                        start_date=self._normalize_date(start_date),
                        end_date=self._normalize_date(end_date),
                    )
                elif indicator_lower == "shibor":
                    df = self._pro.shibor(
                        start_date=self._normalize_date(start_date),
                        end_date=self._normalize_date(end_date),
                    )
                elif indicator_lower == "social_financing":
                    df = self._pro.sf_month(
                        start_month=self._normalize_date(start_date)[:6]
                        if start_date
                        else None,
                        end_month=self._normalize_date(end_date)[:6]
                        if end_date
                        else None,
                    )
                elif indicator_lower == "foreign_trade":
                    df = self._pro.external(
                        start_date=self._normalize_date(start_date),
                        end_date=self._normalize_date(end_date),
                    )
                elif indicator_lower == "currency":
                    df = self._pro.fx_daily(
                        start_date=self._normalize_date(start_date),
                        end_date=self._normalize_date(end_date),
                    )
                else:
                    continue
                if df is not None and not df.empty:
                    df["indicator"] = indicator
                    results.append(df)
            if not results:
                return pd.DataFrame()
            return pd.concat(results, ignore_index=True)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_macro_series: {e}")
            return pd.DataFrame()

    def get_top_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.top10_holders(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_top_shareholders for {symbol}: {e}")
            return pd.DataFrame()

    def get_top10_float_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.top10_floatholders(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_top10_float_shareholders for {symbol}: {e}")
            return pd.DataFrame()

    def get_institution_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.institution_holding(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_institution_holdings for {symbol}: {e}")
            return pd.DataFrame()

    def get_shareholder_changes(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.stk_holdernumber(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_shareholder_changes for {symbol}: {e}")
            return pd.DataFrame()

    # ==================== 13. 补充方法 ====================

    def get_stock_weekly(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {
                s: self.get_stock_weekly(s, start_date, end_date, count, adjust)
                for s in symbol
            }
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._bar_with_adjust(
                ts_symbol, "W", adjust, start_date, end_date, self._pro.weekly
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date", "vol": "volume"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_weekly for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def _bar_with_adjust(
        self,
        ts_symbol: str,
        freq: str,
        adjust: str,
        start_date: str | None,
        end_date: str | None,
        raw_api,
    ) -> pd.DataFrame | None:
        """周/月 K 线带复权：pro_bar(adj=...) 优先，失败退回原始 API（不复权）。

        旧实现直接调 pro.weekly/monthly，adjust 参数被静默忽略，
        qfq/hfq 请求实际返回不复权价。
        """
        norm_start = self._normalize_date(start_date) if start_date else None
        norm_end = self._normalize_date(end_date) if end_date else None
        adj = {"qfq": "qfq", "hfq": "hfq"}.get(adjust)
        if adj is not None:
            try:
                df = self._ts.pro_bar(
                    ts_code=ts_symbol,
                    api=self._pro,
                    freq=freq,
                    adj=adj,
                    start_date=norm_start,
                    end_date=norm_end,
                )
                if df is not None and not df.empty:
                    return df
                logger.warning(
                    "pro_bar(freq=%s, adj=%s) empty for %s — "
                    "falling back to UNADJUSTED bars",
                    freq,
                    adj,
                    ts_symbol,
                )
            except Exception as e:
                logger.warning(
                    "pro_bar(freq=%s, adj=%s) failed for %s (%s) — "
                    "falling back to UNADJUSTED bars",
                    freq,
                    adj,
                    ts_symbol,
                    e,
                )
        return raw_api(ts_code=ts_symbol, start_date=norm_start, end_date=norm_end)

    def get_stock_monthly(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {
                s: self.get_stock_monthly(s, start_date, end_date, count, adjust)
                for s in symbol
            }
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._bar_with_adjust(
                ts_symbol, "M", adjust, start_date, end_date, self._pro.monthly
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date", "vol": "volume"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_stock_monthly for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_index_weekly(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.index_weekly(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date", "vol": "volume"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_weekly for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_index_monthly(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.index_monthly(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date", "vol": "volume"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_monthly for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_daily_basic(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取每日基础指标（全量 19 列：PE/PB/PS/PCF/MV/换手率/流通股等）。

        与原 get_valuation() 不同：后者仅提取 PE/PB/MV 子集并做单位换算；
        本方法返回 tushare daily_basic API 的原始字段，
        用于 compute_derived_columns.py 的 post-sync 补全流水线。

        字段说明（对照 tushare daily_basic 官方文档）：
        - 请求的是 float_share（流通股本），不是 circulating_shares——
          后者不是 daily_basic 的合法字段名，请求它不会报错但永远拿不到值，
          回传后统一 rename 为 schema 用的 circulating_shares。
        - pcf_ttm 在 daily_basic 上根本不存在，之前请求它纯属无效字段，
          pcf_ratio 由 compute_derived_columns.py 从 operating_cf TTM 另算。
        - turnover_rate / turnover_rate_f：tushare 原始返回是百分数点
          （如 1.23 表示 1.23%）。但 stock_daily.turnover_rate 这一列的
          既定单位是"小数"（如 0.0123）——baostock/akshare/eastmoney 三个
          独立 adapter 对同一语义字段全部除以 100，是这条列已经确立的约定。
          compute_derived_columns.py 会用 COALESCE(stock_daily.turnover_rate,
          daily_basic.turnover_rate_f) 把两边拼进同一列，这里不除以 100 会
          让同一列里混进 100 倍单位差的数据。
        """
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._call_pro_with_retry(
                "daily_basic",
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
                fields="trade_date,pe_ttm,pb,ps_ttm,total_mv,circ_mv,turnover_rate,turnover_rate_f,volume_ratio,total_share,float_share,free_share,dv_ratio,dv_ttm",
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={"trade_date": "date", "float_share": "circulating_shares"}
            )
            for col in ("turnover_rate", "turnover_rate_f"):
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce") / 100.0
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            # 丢弃不在 schema 中的多余列（防止 close / change_pct 等泄漏）
            from qdata.schemas import get_table_schema
            schema_def = get_table_schema("daily_basic")
            if schema_def and schema_def.schema:
                expected = set(schema_def.schema.keys()) | {"date", "symbol"}
                extra = set(df.columns) - expected
                if extra:
                    logger.debug("  get_daily_basic: dropping extra columns: %s", extra)
                    df = df.drop(columns=list(extra))
            df["_source"] = "tushare"
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_daily_basic for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_adj_factor(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            if start_date and start_date == end_date:
                try:
                    self._ensure_pro()
                    batch = self._pro.adj_factor(
                        trade_date=self._normalize_date(start_date)
                    )
                    if batch is not None and not batch.empty:
                        batch = batch.rename(columns={"trade_date": "date"})
                        batch["date"] = pd.to_datetime(batch["date"])
                        batch["symbol"] = batch["ts_code"].apply(
                            lambda x: f"{x.split('.')[0].upper()}.{x.split('.')[1].upper()}"
                        )
                        batch = batch.sort_values("date", kind="mergesort")
                        sym_arr = batch["symbol"].tolist()
                        indexed = batch.drop(
                            columns=["ts_code", "symbol"], errors="ignore"
                        ).set_index("date")
                        indexed.index = pd.DatetimeIndex(indexed.index)
                        pos_map: dict[str, list[int]] = {}
                        for idx_i, sym_val in enumerate(sym_arr):
                            pos_map.setdefault(sym_val, []).append(idx_i)
                        result: dict[str, pd.DataFrame] = {}
                        for s in symbol:
                            key = self._normalize_symbol(s)
                            positions = pos_map.get(key)
                            if not positions:
                                continue
                            result[s] = indexed.iloc[positions]
                        return result
                except Exception as e:
                    if classify_error(e) is ErrorType.RETRYABLE:
                        raise
                    logger.debug(
                        "Batch get_adj_factor failed, falling back to per-symbol: %s",
                        e,
                    )
            return {
                s: self.get_adj_factor(s, start_date, end_date) for s in symbol
            }
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.adj_factor(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_adj_factor for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_index_weight(
        self, index_symbol: str, date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(index_symbol)
            if date and date > "2000-01-01":
                start = end = self._normalize_date(date)
            else:
                start = "20000101"
                end = self._normalize_date(datetime.now().strftime("%Y-%m-%d"))
            df = self._pro.index_weight(
                index_code=ts_symbol,
                start_date=start,
                end_date=end,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_date" in df.columns:
                df = df.rename(columns={"trade_date": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_weight for {index_symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_audit_opinion(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fina_audit(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_audit_opinion for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_disclosure_date(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.disclosure_date(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_disclosure_date for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_dividend_plan(
        self, symbol: str | None = None, year: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            if symbol:
                ts_symbol = self._normalize_symbol(symbol)
                df = self._pro.dividend(ts_code=ts_symbol)
            else:
                df = self._pro.dividend()
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "ex_date" in df.columns:
                df["ex_date"] = pd.to_datetime(df["ex_date"])
            if "record_date" in df.columns:
                df["record_date"] = pd.to_datetime(df["record_date"])
            if "cash_dvd_per_share" in df.columns:
                df = df.rename(columns={"cash_dvd_per_share": "cash_dividend"})
            if "stk_dvd_ratio" in df.columns:
                df = df.rename(columns={"stk_dvd_ratio": "stock_dividend"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_dividend_plan for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_management_holdings(self, symbol: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.stk_holdertrade(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df, drop=("ann_date",))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_management_holdings for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_revenue_composition(
        self, symbol: str, report_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fina_mainbz(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            df = OutputNormalizer.resolve_date_column(df)
            if "bz_item" in df.columns:
                df = df.rename(columns={"bz_item": "segment_name"})
            if "bz_type" in df.columns:
                df = df.rename(columns={"bz_type": "segment_type"})
            if "revenue" in df.columns:
                df = df.rename(columns={"revenue": "revenue"})
            if "cost" in df.columns:
                df = df.rename(columns={"cost": "cost"})
            if "profit" in df.columns:
                df = df.rename(columns={"profit": "profit"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_revenue_composition for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_share_structure(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        # 股本结构: Tushare Pro 无对应接口, 若未安装可选 akshare 则静默跳过
        try:
            import akshare as ak
        except ImportError:
            logger.debug("get_share_structure skipped: optional akshare not installed")
            return pd.DataFrame()
        try:

            code = symbol.split(".", maxsplit=1)[0]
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
                frames.append(
                    pd.DataFrame(
                        {
                            "symbol": symbol,
                            "fetch_date": pd.to_datetime(
                                df["变动日期"], errors="coerce"
                            ),
                            "share_type": share_type,
                            "share_count": count,
                            "share_ratio": count / total,
                        }
                    )
                )
            result = pd.concat(frames, ignore_index=True)
            result = result.dropna(subset=["fetch_date", "share_count"])
            result["_source"] = "tushare"
            if start_date:
                result = result[result["fetch_date"] >= pd.Timestamp(start_date)]
            if end_date:
                result = result[result["fetch_date"] <= pd.Timestamp(end_date)]
            return result
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_share_structure for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_new_high_low_stat(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("get_new_high_low_stat not available in Tushare Pro")
        return pd.DataFrame()

    def get_below_net_asset_stat(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("get_below_net_asset_stat not available in Tushare Pro")
        return pd.DataFrame()

    def get_stock_comment(
        self, symbol: str | None = None, date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("get_stock_comment not available in Tushare Pro")
        return pd.DataFrame()

    def get_technical_ranking(self, ranking_type: str = "cxg") -> pd.DataFrame:
        logger.warning("get_technical_ranking not available in Tushare Pro")
        return pd.DataFrame()

    def get_peer_comparison(
        self, symbol: str, comparison_type: str = "growth"
    ) -> pd.DataFrame:
        logger.warning("get_peer_comparison not available in Tushare Pro")
        return pd.DataFrame()

    def get_esg_rating(
        self,
        source: str = "sina",
        symbol: str | None = None,
        date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("get_esg_rating not available in Tushare Pro")
        return pd.DataFrame()

    def get_market_anomalies(self) -> pd.DataFrame:
        logger.warning("get_market_anomalies not available in Tushare Pro")
        return pd.DataFrame()

    def get_news_sources(self) -> pd.DataFrame:
        logger.warning("get_news_sources not available in Tushare Pro")
        return pd.DataFrame()

    def get_news_data(
        self,
        source_id: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("get_news_data not available in Tushare Pro")
        return pd.DataFrame()

    def get_index_spot(self, symbol: str | None = None) -> pd.DataFrame:
        try:
            self._ensure_pro()
            if symbol:
                df = self._pro.index_daily(ts_code=self._normalize_symbol(symbol))
            else:
                df = self._pro.index_daily()
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(columns={"trade_date": "date", "pct_change": "change_pct"})
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"])
                latest = df["date"].max()
                df = df[df["date"] == latest]
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index).sort_values()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_spot: {e}", exc_info=True)
            return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        try:
            self._ensure_pro()
            df = self._pro.block_trade(
                start_date=self._normalize_date(date),
                end_date=self._normalize_date(date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            summary = pd.DataFrame(
                {
                    "date": [pd.Timestamp(date)],
                    "total_count": [len(df)],
                    "total_amount": [
                        pd.to_numeric(df.get("amount", 0), errors="coerce").sum()
                    ],
                    "total_volume": [
                        pd.to_numeric(df.get("volume", 0), errors="coerce").sum()
                    ],
                }
            )
            return summary
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_block_deal_summary for {date}: {e}", exc_info=True)
            return pd.DataFrame()

    def get_block_trade(self, date: str) -> pd.DataFrame:
        """大宗交易明细（按日期，每条交易一行；区别于 block_deal_summary 的日汇总）"""
        try:
            self._ensure_pro()
            df = self._pro.block_trade(
                start_date=self._normalize_date(date),
                end_date=self._normalize_date(date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            err_msg = f"get_block_trade for {date}: {e}"
            logger.error(err_msg, exc_info=True)
            return pd.DataFrame()

    def get_index_minute(
        self,
        symbol: str,
        freq: str = "5min",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            freq_map = {
                "1min": "1",
                "5min": "5",
                "15min": "15",
                "30min": "30",
                "60min": "60",
            }
            period = freq_map.get(freq, "5")
            df = self._pro.stk_mins(
                ts_code=ts_symbol,
                period=period,
                start_date=self._normalize_date(start_date),
                end_date=self._normalize_date(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            if "trade_time" in df.columns:
                df = df.rename(columns={"trade_time": "date"})
                df["date"] = pd.to_datetime(df["date"])
                df = df.set_index("date")
            df.index = pd.DatetimeIndex(df.index)
            df = df.sort_index()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_index_minute for {symbol}: {e}", exc_info=True)
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 新闻与事件数据 (NewsEventMixin) — 需要单独权限
    # ══════════════════════════════════════════════════════════════

    def get_news_flash(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        sources: list[str] | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            src = sources[0] if sources and len(sources) > 0 else "sina"
            ts_src_map = {
                "sina": "sina",
                "wallstreetcn": "wallstreetcn",
                "cls": "cls",
                "eastmoney": "eastmoney",
                "10jqka": "10jqka",
                "yuncaijing": "yuncaijing",
                "fenghuang": "fenghuang",
                "jinrongjie": "jinrongjie",
                "yicai": "yicai",
            }
            api_src = ts_src_map.get(src, src)
            if start_date and end_date:
                df = self._pro.news(
                    src=api_src, start_date=start_date, end_date=end_date
                )
            else:
                df = self._pro.news(src=api_src)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "datetime": "pub_time",
                "content": "content",
                "title": "title",
                "channels": "source_id",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "pub_time" in df.columns:
                df["pub_date"] = pd.to_datetime(
                    df["pub_time"], errors="coerce"
                ).dt.normalize()
            if "title" not in df.columns and "content" in df.columns:
                df["title"] = df["content"].str[:80]
            df["source_id"] = api_src
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.warning(f"get_news_flash (tushare): {e}")
            return pd.DataFrame()

    def get_analyst_report(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            params = {}
            if symbol:
                params["ts_code"] = symbol
            if start_date:
                params["start_date"] = start_date.replace("-", "")
            if end_date:
                params["end_date"] = end_date.replace("-", "")
            df = self._pro.research_report(**params)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "trade_date": "pub_date",
                "title": "title",
                "abstr": "title",
                "report_type": "report_type",
                "author": "author",
                "name": "name",
                "ts_code": "symbol",
                "inst_csname": "broker",
                "url": "url",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "pub_date" in df.columns:
                df["pub_date"] = pd.to_datetime(df["pub_date"], errors="coerce")
            return df.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.warning(f"get_analyst_report (tushare): {e}")
            return pd.DataFrame()

    def get_insider_trade(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("get_insider_trade not available in Tushare Pro; use AKShare")
        return pd.DataFrame()

    def get_major_contract(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("get_major_contract not available in Tushare Pro; use AKShare")
        return pd.DataFrame()

    def get_interactive_qa(self, symbol: str, limit: int = 100) -> pd.DataFrame:
        try:
            self._ensure_pro()
            sym = symbol.replace(".XSHE", ".SZ").replace(".XSHG", ".SH")
            frames = []
            try:
                df_sh = self._pro.irm_qa_sh(ts_code=sym)
                if df_sh is not None and not df_sh.empty:
                    df_sh = df_sh.rename(
                        columns={
                            "ts_code": "symbol",
                            "q": "question",
                            "a": "answer",
                            "pub_time": "q_date",
                        }
                    )
                    df_sh["source"] = "sse"
                    frames.append(df_sh)
            except Exception as e:
                logger.debug("get_interactive_qa SSE fallback: %s", e)
            try:
                df_sz = self._pro.irm_qa_sz(ts_code=sym)
                if df_sz is not None and not df_sz.empty:
                    df_sz = df_sz.rename(
                        columns={
                            "ts_code": "symbol",
                            "q": "question",
                            "a": "answer",
                            "pub_time": "q_date",
                        }
                    )
                    df_sz["source"] = "szse"
                    frames.append(df_sz)
            except Exception as e:
                logger.debug("get_interactive_qa SZSE fallback: %s", e)
            if not frames:
                return pd.DataFrame()
            result = pd.concat(frames, ignore_index=True)
            result["q_date"] = pd.to_datetime(result["q_date"], errors="coerce")
            result = result.dropna(subset=["question"])
            return result.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.warning(f"get_interactive_qa (tushare): {e}")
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
            self._ensure_pro()
            params = {}
            if symbol:
                params["ts_code"] = symbol
            if start_date:
                params["start_date"] = start_date.replace("-", "")
            if end_date:
                params["end_date"] = end_date.replace("-", "")
            df = self._pro.anns_d(**params)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "ts_code": "symbol",
                "name": "name",
                "title": "title",
                "ann_date": "announce_date",
                "url": "url",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "announce_date" in df.columns:
                df["announce_date"] = pd.to_datetime(
                    df["announce_date"], errors="coerce"
                )
            if category and "category" not in df.columns:
                pass
            return df.head(limit)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.warning(f"get_stock_announcement (tushare): {e}")
            return pd.DataFrame()

    def get_eco_calendar(
        self, date: str | None = None, country: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            params = {}
            if date:
                params["date"] = date.replace("-", "")
            if country:
                params["country"] = country
            df = self._pro.eco_cal(**params)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "date": "date",
                "time": "time",
                "currency": "currency",
                "country": "country",
                "event": "event",
                "value": "value",
                "pre_value": "pre_value",
                "fore_value": "fore_value",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
            for col in ["value", "pre_value", "fore_value"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.warning(f"get_eco_calendar (tushare): {e}")
            return pd.DataFrame()

    def get_policy_news(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            params = {}
            if start_date:
                params["start_date"] = start_date.replace("-", "")
            if end_date:
                params["end_date"] = end_date.replace("-", "")
            df = self._pro.npr(**params)
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "pubtime": "pub_date",
                "title": "title",
                "url": "url",
                "puborg": "org",
                "ptype": "ptype",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "pub_date" in df.columns:
                df["pub_date"] = pd.to_datetime(
                    df["pub_date"], errors="coerce"
                ).dt.normalize()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.warning(f"get_policy_news (tushare): {e}")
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
        logger.warning("get_realtime_news not available in Tushare; use NewsNow")
        return pd.DataFrame()

    def get_realtime_hot(self) -> pd.DataFrame:
        logger.warning("get_realtime_hot not available in Tushare; use AKShare")
        return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 财务指标补充数据 (fina_indicator)
    # Tushare API: pro.fina_indicator()
    # ══════════════════════════════════════════════════════════════

    def get_fina_indicator(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            df = self._pro.fina_indicator(
                ts_code=ts_symbol,
                start_date=self._normalize_date(start_date) if start_date else None,
                end_date=self._normalize_date(end_date) if end_date else None,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_fina_indicator for {symbol}: {e}")
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 分红送转明细 (dividend_detail)
    # Tushare API: pro.dividend()
    # ══════════════════════════════════════════════════════════════

    def get_dividend_detail(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            ts_start = self._normalize_date(start_date) if start_date else None
            ts_end = self._normalize_date(end_date) if end_date else None
            df = self._pro.dividend(
                ts_code=ts_symbol,
                start_date=ts_start,
                end_date=ts_end,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "stk_div": "stock_div",
                "stk_bo_rate": "transfer_div",
                "stk_co_rate": "bonus_distribution",
                "div_proc": "div_describe",
                "cash_div": "cash_div",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "ts_code" in df.columns:
                df["symbol"] = df["ts_code"].apply(self._normalize_symbol)
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_dividend_detail for {symbol}: {e}")
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 股权质押明细 (stock_pledge_detail)
    # Tushare API: pro.pledge_detail()
    # ══════════════════════════════════════════════════════════════

    def get_pledge_detail(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            # tushare pledge_detail 的 start_date/end_date 参数实际不限制 ann_date
            # 范围（接口 bug，传 date 偶发返空）。直接拉全量 ts_code，再在前端按
            # announce_date 过滤。
            df = self._pro.pledge_detail(ts_code=ts_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            # pledge_detail 字段: ts_code, ann_date, holder_name(股东/出质人),
            # pledge_amount(本次质押/万股), start_date, end_date, is_release,
            # release_date, pledgor(质权方), holding_amount(持股总数/万股),
            # pledged_amount(累计质押/万股), p_total_ratio, h_total_ratio, is_buyback
            col_map = {
                "ts_code": "symbol",
                "ann_date": "announce_date",
                "holder_name": "pledgor",
                "pledgor": "pledgee",
                "pledged_amount": "total_shares_pledged",
                "pledge_amount": "pledge_shares",
                "holding_amount": "total_shares",
                "p_total_ratio": "pledge_ratio",
                # end_date 是质押结束日，不是 report_date 的别名；
                # 使用独立列名以避开 store/normalize.py:72 的 end_date→report_date 别名
                "end_date": "pledge_end_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df["announce_date"] = pd.to_datetime(
                df["announce_date"], format="%Y%m%d", errors="coerce"
            )
            df = df.dropna(subset=["announce_date"])
            if start_date:
                df = df[df["announce_date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["announce_date"] <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_pledge_detail for {symbol}: {e}")
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 主题列表 (theme_meta)
    # 使用 ThemeLocalProvider
    # ══════════════════════════════════════════════════════════════

    def get_theme_list(self) -> pd.DataFrame:
        try:
            from .theme_provider import ThemeLocalProvider

            provider = ThemeLocalProvider()
            themes = provider.get_themes()
            if not themes:
                return pd.DataFrame()
            df = pd.DataFrame(themes)
            if "symbols" in df.columns:
                df = df.drop(columns=["symbols"])
            return df
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_theme_list: {e}")
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 主题成分股 (theme_stock)
    # 使用 ThemeLocalProvider
    # ══════════════════════════════════════════════════════════════

    def get_theme_basket(self, theme_name: str) -> pd.DataFrame:
        try:
            from .theme_provider import ThemeLocalProvider

            provider = ThemeLocalProvider()
            baskets = provider.get_theme_baskets()
            symbols = baskets.get(theme_name, [])
            if not symbols:
                return pd.DataFrame()
            rows = [
                {"theme_name": theme_name, "symbol": sym, "weight": 1.0}
                for sym in symbols
            ]
            return pd.DataFrame(rows)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error(f"get_theme_basket for {theme_name}: {e}")
            return pd.DataFrame()

    # ══════════════════════════════════════════════════════════════
    # 股票热度排名 (stock_hot_rank)
    # ══════════════════════════════════════════════════════════════

    def get_stock_hot_rank(self, date: str | None = None) -> pd.DataFrame:
        raise NotImplementedError

    # ══════════════════════════════════════════════════════════════
    # 个股新闻 (stock_news)
    # ══════════════════════════════════════════════════════════════

    def get_stock_news(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> pd.DataFrame:
        raise NotImplementedError


    def get_limit_price(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股每日涨跌停价格 (Tushare Pro stk_limit)。"""
        try:
            self._ensure_pro()
            ts_symbol = self._normalize_symbol(symbol)
            kwargs: dict[str, str] = {"ts_code": ts_symbol}
            if start_date:
                kwargs["start_date"] = self._normalize_date(start_date)
            if end_date:
                kwargs["end_date"] = self._normalize_date(end_date)
            df = self._call_pro_with_retry("stk_limit", **kwargs)
            if df is None or df.empty:
                return pd.DataFrame()
            out = pd.DataFrame(
                {
                    "symbol": df["ts_code"].astype(str).str.upper()
                    if "ts_code" in df.columns
                    else ts_symbol,
                    "date": pd.to_datetime(df["trade_date"], errors="coerce"),
                    "limit_up_price": pd.to_numeric(df.get("up_limit"), errors="coerce"),
                    "limit_down_price": pd.to_numeric(
                        df.get("down_limit"), errors="coerce"
                    ),
                    "_source": "tushare",
                }
            )
            return out.dropna(subset=["date"]).sort_values("date").reset_index(drop=True)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error("get_limit_price for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_daily_basic(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取大盘指数每日指标 (Tushare Pro index_dailybasic)。"""
        try:
            self._ensure_pro()
            ts_code = self._normalize_symbol(index_symbol)
            kwargs: dict[str, str] = {"ts_code": ts_code}
            if start_date:
                kwargs["start_date"] = self._normalize_date(start_date)
            if end_date:
                kwargs["end_date"] = self._normalize_date(end_date)
            df = self._call_pro_with_retry("index_dailybasic", **kwargs)
            if df is None or df.empty:
                return pd.DataFrame()
            out = pd.DataFrame(
                {
                    "index_code": df["ts_code"].astype(str).str.upper()
                    if "ts_code" in df.columns
                    else ts_code,
                    "date": pd.to_datetime(df["trade_date"], errors="coerce"),
                    "pe": pd.to_numeric(df.get("pe"), errors="coerce"),
                    "pb": pd.to_numeric(df.get("pb"), errors="coerce"),
                    "total_mv": pd.to_numeric(df.get("total_mv"), errors="coerce"),
                    "float_mv": pd.to_numeric(df.get("float_mv"), errors="coerce"),
                    "turnover_rate": pd.to_numeric(
                        df.get("turnover_rate"), errors="coerce"
                    ),
                    "volume_ratio": pd.to_numeric(
                        df.get("volume_ratio"), errors="coerce"
                    )
                    if "volume_ratio" in df.columns
                    else float("nan"),
                }
            )
            return out.dropna(subset=["date"]).sort_values("date").reset_index(drop=True)
        except Exception as e:
            if classify_error(e) is ErrorType.RETRYABLE:
                raise
            logger.error("get_index_daily_basic for %s: %s", index_symbol, e)
            return pd.DataFrame()


def init_tushare_data_source() -> None:
    from .abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(TushareDataSource())


SOURCE_SPEC = SourceSpec(
    name="tushare",
    adapter_type=TushareDataSource,
    bindings=(
        SourceBinding(contract="adj_factor", priority=0, method="get_adj_factor"),
        SourceBinding(contract="stk_limit_price", priority=0, method="get_limit_price"),
        SourceBinding(contract="index_daily_basic", priority=0, method="get_index_daily_basic"),
        SourceBinding(contract="ah_premium", priority=0, method="get_ah_premium"),
        SourceBinding(contract="analyst_forecast", priority=1000, method="get_analyst_forecast", role="backup"),
        SourceBinding(contract="analyst_report", priority=1, method="get_analyst_report"),
        SourceBinding(contract="audit_opinion", priority=0, method="get_audit_opinion"),
        SourceBinding(contract="block_deal_summary", priority=0, method="get_block_deal_summary"),
        SourceBinding(contract="block_trade", priority=0, method="get_block_deal"),
        SourceBinding(contract="bond_yield", priority=0, method="get_bond_yield"),
        SourceBinding(contract="broker_recommend", priority=0, method="get_broker_recommend"),
        SourceBinding(contract="chip_distribution", priority=0, method="get_chip_distribution"),
        SourceBinding(contract="option_list", priority=0, method="get_option_list"),
        SourceBinding(contract="option_daily", priority=0, method="get_option_hist"),
        SourceBinding(contract="call_auction", priority=1, method="get_call_auction"),
        SourceBinding(contract="commodity_futures_daily", priority=1, method="get_commodity_futures_daily"),
        SourceBinding(contract="concept_list", priority=0, method="get_concept_list"),
        SourceBinding(contract="concept_member", priority=0, method="get_concept_constituents"),
        SourceBinding(contract="concept_sentiment", priority=0, method="get_concept_sentiment"),
        SourceBinding(contract="convert_bond_hist", priority=0, method="get_convert_bond_hist"),
        SourceBinding(contract="convert_bond_list", priority=0, method="get_convert_bond_list"),
        SourceBinding(contract="cpi_data", priority=0, method="get_cpi_data"),
        SourceBinding(contract="crude_oil", priority=0, method="get_crude_oil"),
        SourceBinding(contract="currency_exchange_rate", priority=0, method="get_currency_exchange_rate"),
        SourceBinding(contract="daily_basic", priority=0, method="get_daily_basic"),
        SourceBinding(contract="disclosure_date", priority=0, method="get_disclosure_date"),
        SourceBinding(contract="dividend", priority=0, method="get_dividend"),
        SourceBinding(contract="dividend_detail", priority=0, method="get_dividend_detail"),
        SourceBinding(contract="dragon_tiger", priority=0, method="get_dragon_tiger_list"),
        SourceBinding(contract="dragon_tiger_detail", priority=0, method="get_dragon_tiger_summary"),
        SourceBinding(contract="eco_calendar", priority=0, method="get_eco_calendar"),
        SourceBinding(contract="equity_pledge", priority=0, method="get_equity_pledge"),
        SourceBinding(contract="etf_hist", priority=1, method="get_etf_hist"),
        SourceBinding(contract="etf_list", priority=0, method="get_etf_list"),
        SourceBinding(contract="fina_indicator", priority=0, method="get_fina_indicator"),
        SourceBinding(contract="finance_indicators", priority=0, method="get_finance_indicators"),
        SourceBinding(contract="financial_balance", priority=1000, method="get_financial", role="backup"),
        SourceBinding(contract="financial_cashflow", priority=1000, method="get_financial", role="backup"),
        SourceBinding(contract="financial_income", priority=1000, method="get_financial", role="backup"),
        SourceBinding(contract="foreign_trade", priority=0, method="get_foreign_trade"),
        SourceBinding(contract="fund_list", priority=0, method="get_fund_list"),
        SourceBinding(contract="fund_nav", priority=1, method="get_fund_nav"),
        SourceBinding(contract="fund_portfolio", priority=0, method="get_fund_portfolio"),
        SourceBinding(contract="gdp_data", priority=0, method="get_gdp"),
        SourceBinding(contract="get_below_net_asset_stat", priority=0),
        SourceBinding(contract="get_block_trade", priority=0),
        SourceBinding(contract="get_dividend_plan", priority=0),
        SourceBinding(contract="get_esg_rating", priority=0),
        SourceBinding(contract="get_fund_share", priority=0),
        SourceBinding(contract="get_industry_list", priority=0),
        SourceBinding(contract="get_interactive_qa", priority=1),
        SourceBinding(contract="get_management_holdings", priority=0),
        SourceBinding(contract="get_market_anomalies", priority=0),
        SourceBinding(contract="get_new_high_low_stat", priority=0),
        SourceBinding(contract="get_news_data", priority=0),
        SourceBinding(contract="get_peer_comparison", priority=0),
        SourceBinding(contract="get_policy_news", priority=0),
        SourceBinding(contract="get_realtime_hot", priority=0),
        SourceBinding(contract="get_realtime_news", priority=0),
        SourceBinding(contract="get_stock_comment", priority=0),
        SourceBinding(contract="get_stock_industry", priority=0),
        SourceBinding(contract="get_stock_list", priority=0),
        SourceBinding(contract="get_technical_ranking", priority=0),
        SourceBinding(contract="gold_price", priority=2, method="get_gold_price"),
        SourceBinding(contract="goodwill", priority=0, method="get_goodwill_data"),
        SourceBinding(contract="index_components", priority=2, method="get_index_components"),
        SourceBinding(contract="index_daily", priority=0, method="get_index_daily"),
        SourceBinding(contract="index_minute", priority=0, method="get_index_minute"),
        SourceBinding(contract="index_monthly", priority=0, method="get_index_monthly"),
        SourceBinding(contract="index_spot", priority=0, method="get_index_spot"),
        SourceBinding(contract="index_valuation", priority=0, method="get_index_valuation"),
        SourceBinding(contract="index_weekly", priority=0, method="get_index_weekly"),
        SourceBinding(contract="index_weight", priority=0, method="get_index_weight"),
        SourceBinding(contract="industry", priority=0, method="get_industry_classification"),
        SourceBinding(contract="industry_daily", priority=0, method="get_industry_daily"),
        SourceBinding(contract="industry_news_sentiment", priority=0, method="get_industry_news_sentiment"),
        SourceBinding(contract="insider_trade", priority=0, method="get_insider_trade"),
        SourceBinding(contract="institution_holdings", priority=0, method="get_institution_holdings"),
        SourceBinding(contract="institutional_research", priority=0, method="get_institutional_research"),
        SourceBinding(contract="is_available", priority=0),
        SourceBinding(contract="limit_data", priority=0, method="get_limit_list"),
        SourceBinding(contract="limit_down_pool", priority=0, method="get_limit_down_pool"),
        SourceBinding(contract="limit_stats", priority=0, method="get_limit_stats"),
        SourceBinding(contract="limit_up_pool", priority=0, method="get_limit_up_pool"),
        SourceBinding(contract="lof_list", priority=0, method="get_lof_list"),
        SourceBinding(contract="m2_supply", priority=0, method="get_m2_supply"),
        SourceBinding(contract="macro_indicator", priority=0, method="get_macro_indicator"),
        SourceBinding(contract="macro_series", priority=1, method="get_macro_series"),
        SourceBinding(contract="major_contract", priority=0, method="get_major_contract"),
        SourceBinding(contract="margin_trading", priority=0, method="get_margin_trading"),
        SourceBinding(contract="market_spot", priority=0, method="get_market_spot"),
        SourceBinding(contract="money_flow", priority=1000, method="get_money_flow", role="backup"),
        SourceBinding(contract="name_history", priority=0, method="get_name_history"),
        SourceBinding(contract="news_flash", priority=1, method="get_news_flash"),
        SourceBinding(contract="news_sentiment_daily", priority=0, method="get_news_sentiment_daily"),
        SourceBinding(contract="news_sources", priority=0, method="get_news_sources"),
        SourceBinding(contract="north_holdings", priority=0, method="get_north_money_holdings"),
        SourceBinding(contract="north_money", priority=0, method="get_north_money"),
        SourceBinding(contract="performance_express", priority=0, method="get_performance_express"),
        SourceBinding(contract="performance_forecast", priority=0, method="get_performance_forecast"),
        SourceBinding(contract="pmi_index", priority=0, method="get_pmi_index"),
        SourceBinding(contract="ppi_data", priority=0, method="get_ppi_data"),
        SourceBinding(contract="repurchase", priority=0, method="get_repurchase_data"),
        SourceBinding(contract="restricted_release", priority=0, method="get_restricted_release"),
        SourceBinding(contract="revenue_composition", priority=0, method="get_revenue_composition"),
        SourceBinding(contract="share_structure", priority=1, method="get_share_structure"),
        SourceBinding(contract="shareholder", priority=0, method="get_shareholder_data"),
        SourceBinding(contract="shareholder_changes", priority=0, method="get_shareholder_changes"),
        SourceBinding(contract="shibor_rate", priority=0, method="get_shibor_rate"),
        SourceBinding(contract="social_financing", priority=0, method="get_social_financing"),
        SourceBinding(contract="st_history", priority=0, method="get_st_stocks"),
        SourceBinding(contract="stock_announcement", priority=1, method="get_stock_announcement"),
        SourceBinding(contract="stock_daily", priority=1, method="get_stock_daily"),
        SourceBinding(contract="stock_info", priority=0, method="get_stock_info"),
        SourceBinding(contract="stock_minute", priority=0, method="get_stock_minute"),
        SourceBinding(contract="stock_monthly", priority=0, method="get_stock_monthly"),
        SourceBinding(contract="stock_pledge_detail", priority=0, method="get_pledge_detail"),
        SourceBinding(contract="stock_valuation", priority=1001, method="get_valuation", role="backup"),
        SourceBinding(contract="stock_weekly", priority=0, method="get_stock_weekly"),
        SourceBinding(contract="theme_meta", priority=0, method="get_theme_list"),
        SourceBinding(contract="theme_stock", priority=0, method="get_theme_basket"),
        SourceBinding(contract="top10_float_shareholders", priority=0, method="get_top10_float_shareholders"),
        SourceBinding(contract="top_shareholders", priority=0, method="get_top_shareholders"),
        SourceBinding(contract="trading_calendar", priority=0, method="get_trading_calendar"),
    ),
)

def create_source() -> TushareDataSource:
    return TushareDataSource()
