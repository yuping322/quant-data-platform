"""TickFlow 数据源实现

基于 TickFlow Python SDK 的数据源适配器，
对接 TickFlow A 股、期货、美股、港股等多市场数据。

需要安装 tickflow: pip install tickflow
需要设置环境变量 TICKFLOW_API_KEY 或在 qdata/core/config.py 中配置 TICKFLOW_API_KEY。
"""

from __future__ import annotations

import logging
import time

import pandas as pd

from ..core.config import TICKFLOW_API_KEY
from ..core.field_mapping import VOLUME_ALIASES, get_optional_columns, require_columns
from ._registry import SourceBinding, SourceSpec
from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)

# ===========================================================================
# TickFlow 会员级别与速率限制
# ===========================================================================


class TickFlowTier:
    FREE = "free"
    BASIC = "basic"
    PRO = "pro"
    EXPERT = "expert"


TICKFLOW_RATE_LIMITS = {
    TickFlowTier.FREE: 0.5,
    TickFlowTier.BASIC: 0.2,
    TickFlowTier.PRO: 0.1,
    TickFlowTier.EXPERT: 0.05,
}

TICKFLOW_TIER = TickFlowTier.FREE


class TieredRateLimiter:
    def __init__(self, tier: str | None = None):
        self.tier = tier or TICKFLOW_TIER
        self.delay = TICKFLOW_RATE_LIMITS.get(self.tier, 0.1)

    def wait(self):
        time.sleep(self.delay)


logger = logging.getLogger(__name__)


# ===========================================================================
# TickFlowClient - API 客户端
# ===========================================================================


class TickFlowClient:
    """TickFlow API 客户端（单例模式）

    管理认证和 SDK 实例。
    """

    _instance: TickFlowClient | None = None

    def __new__(cls) -> TickFlowClient:
        if cls._instance is None:
            instance = super().__new__(cls)
            instance._init()
            cls._instance = instance
        return cls._instance

    def _init(self):
        try:
            from tickflow import TickFlow

            if TICKFLOW_API_KEY:
                self._tf = TickFlow(api_key=TICKFLOW_API_KEY)
                self._use_free = False
            else:
                self._tf = TickFlow.free()
                self._use_free = True
            self._available = True
        except ImportError:
            logger.debug("tickflow package not installed. Run: pip install tickflow")
            self._tf = None
            self._use_free = True
            self._available = False
        self._rate_limiter = TieredRateLimiter()

    @property
    def tf(self):
        return self._tf

    @property
    def is_available(self) -> bool:
        return self._available

    @property
    def is_free(self) -> bool:
        return self._use_free

    @property
    def rate_limiter(self) -> TieredRateLimiter:
        return self._rate_limiter

    def set_tier(self, tier: str):
        self._rate_limiter = TieredRateLimiter(tier)


# ===========================================================================
# Symbol 转换工具
# ===========================================================================


def _symbol_to_tickflow(symbol: str) -> str:
    """将内部 symbol 格式转换为 TickFlow 格式

    内部格式: "000001" 或 "000001.XSHE" 或 "000001.SZ"
    TickFlow 格式: "000001.SZ" 或 "000001.SH" 或 "600000.SH"

    规则:
    - 带后缀: 直接映射 (XSHE->SZ, XSHG->SH)
    - 纯数字:
      - 6开头 = SH (沪市股票)
      - 0开头 = SZ (深市股票，包括000001平安银行)
      - 3开头 = SZ (创业板)
      - 8/4/9开头 = BJ (北交所)
      - 399开头 = SZ (深证指数，如399006创业板指)
    """
    if "." in symbol:
        parts = symbol.split(".")
        code = parts[0]
        suffix = parts[1].upper()
        # 映射内部交易所后缀到 TickFlow 后缀
        suffix_map = {
            "XSHE": "SZ",
            "XSHG": "SH",
            "SH": "SH",
            "SZ": "SZ",
            "BJ": "BJ",
        }
        return f"{code}.{suffix_map.get(suffix, suffix)}"
    # 纯数字代码，根据首字符判断
    code = symbol
    # 深证指数: 399xxx = SZ
    if code.startswith("399"):
        return f"{code}.SZ"
    # 沪市股票: 6xxxxx = SH
    if code.startswith("6"):
        return f"{code}.SH"
    # 深市股票: 0xxxxx = SZ (包括000001平安银行)
    if code.startswith("0") or code.startswith("3"):
        return f"{code}.SZ"
    # 北交所: 8/4/9xxxxx = BJ
    if code.startswith("8") or code.startswith("4") or code.startswith("9"):
        return f"{code}.BJ"
    return f"{code}.SZ"


def _symbol_from_tickflow(symbol: str) -> str:
    """将 TickFlow symbol 格式转换为内部格式"""
    if "." in symbol:
        return symbol
    return symbol


# ===========================================================================
# TickFlowDataSource - 数据源实现
# ===========================================================================


class TickFlowDataSource(AbstractDataSource):
    """TickFlow 数据源实现

    通过 TickFlow SDK 获取 A 股、期货、美股、港股等行情、财务、估值数据。
    """

    def __init__(self, api_key: str | None = None):
        self._client = TickFlowClient()
        self._available = self._client.is_available
        self._max_workers = 5

    def is_available(self) -> bool:
        return self._available

    def _require_available(self):
        if not self._available:
            raise RuntimeError(
                "TickFlow SDK 未安装或不可用，请运行: pip install tickflow"
            )

    def _to_tickflow_symbol(self, symbol: str, is_index: bool = False) -> str:
        """转换为 TickFlow 格式的 symbol

        Args:
            symbol: 内部符号
            is_index: 是否为指数代码（指数000xxx=SH，股票000xxx=SZ）
        """
        if "." in symbol:
            return _symbol_to_tickflow(symbol)
        code = symbol
        if is_index:
            # 指数: 000xxx=SH, 399xxx=SZ
            if code.startswith("000"):
                return f"{code}.SH"
            if code.startswith("399"):
                return f"{code}.SZ"
            return _symbol_to_tickflow(symbol)
        return _symbol_to_tickflow(symbol)

    def _adjust_to_tickflow(self, adjust: AdjustType) -> str:
        """将内部复权类型映射到 TickFlow 复权类型"""
        adjust_map = {
            "qfq": "forward",
            "hfq": "backward",
            "none": "none",
        }
        return adjust_map.get(adjust, "forward")

    # =========================================================================
    # 1. 行情数据
    # =========================================================================

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        self._require_available()
        if isinstance(symbol, list):
            tf_symbols = [self._to_tickflow_symbol(s) for s in symbol]
            tf_adjust = self._adjust_to_tickflow(adjust)
            kwargs = {"period": "1d", "adjust": tf_adjust, "as_dataframe": True}
            if count is not None and start_date is None and end_date is None:
                kwargs["count"] = count
            else:
                if start_date:
                    kwargs["start_time"] = int(
                        pd.Timestamp(start_date).timestamp() * 1000
                    )
                if end_date:
                    kwargs["end_time"] = int(pd.Timestamp(end_date).timestamp() * 1000)
                if count is not None:
                    kwargs["count"] = count
            result_dict = self._client.tf.klines.batch(tf_symbols, **kwargs)
            symbol_map = {self._to_tickflow_symbol(s): s for s in symbol}
            result = {}
            for tf_sym, df in result_dict.items():
                orig_sym = symbol_map.get(tf_sym, tf_sym)
                if df is not None and not df.empty:
                    col_map = {
                        "open": "open",
                        "high": "high",
                        "low": "low",
                        "close": "close",
                        "volume": "volume",
                        "amount": "amount",
                        "trade_date": "date",
                    }
                    df = df.rename(
                        columns={k: v for k, v in col_map.items() if k in df.columns}
                    )
                    if "date" not in df.columns and "trade_date" in df.columns:
                        df["date"] = df["trade_date"]
                    if "date" in df.columns:
                        df = self._set_datetime_index(df, "date")
                    result[orig_sym] = df
                else:
                    result[orig_sym] = pd.DataFrame()
            for s in symbol:
                if s not in result:
                    result[s] = pd.DataFrame()
            return result
        try:
            tf_symbol = self._to_tickflow_symbol(symbol)
            tf_adjust = self._adjust_to_tickflow(adjust)

            # 如果只有 count，转换为 start_time/end_time
            if count is not None and start_date is None and end_date is None:
                df = self._client.tf.klines.get(
                    tf_symbol,
                    period="1d",
                    count=count,
                    adjust=tf_adjust,
                    as_dataframe=True,
                )
            else:
                # 使用 start_time / end_time (毫秒时间戳)
                kwargs = {
                    "period": "1d",
                    "adjust": tf_adjust,
                    "as_dataframe": True,
                }
                if start_date:
                    kwargs["start_time"] = int(
                        pd.Timestamp(start_date).timestamp() * 1000
                    )
                if end_date:
                    kwargs["end_time"] = int(pd.Timestamp(end_date).timestamp() * 1000)
                if count is not None:
                    kwargs["count"] = count

                df = self._client.tf.klines.get(tf_symbol, **kwargs)

            if df is None or df.empty:
                return pd.DataFrame()

            # TickFlow 返回列: symbol, name, timestamp, trade_date, trade_time, open, high, low, close, volume, amount
            col_map = {
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
                "trade_date": "date",
                "timestamp": "timestamp",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            # 确保必要列存在
            if "date" not in df.columns and "trade_date" in df.columns:
                df["date"] = df["trade_date"]

            if "date" not in df.columns:
                # 从 timestamp 推导
                if "timestamp" in df.columns:
                    df["date"] = pd.to_datetime(df["timestamp"], unit="ms")
                else:
                    return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )

            require_columns(df, "open", "high", "low", "close", "amount")
            vol_col = get_optional_columns(df, list(VOLUME_ALIASES))
            if vol_col is not None and vol_col != "volume":
                df = df.rename(columns={vol_col: "volume"})

            return df
        except Exception as e:
            logger.error("get_stock_daily failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        """获取单只股票的分时行情数据

        使用 TickFlow klines.intraday() 接口获取当日分钟线。
        """
        self._require_available()
        try:
            tf_symbol = self._to_tickflow_symbol(symbol)

            # TickFlow 分钟频率映射
            freq_map = {
                "1min": "1m",
                "5min": "5m",
                "15min": "15m",
                "30min": "30m",
                "60min": "60m",
            }
            tf_period = freq_map.get(freq, "5m")

            df = self._client.tf.klines.intraday(
                tf_symbol,
                period=tf_period,
                as_dataframe=True,
            )

            if df is None or df.empty:
                return pd.DataFrame()

            # 过滤指定日期
            date_ts = pd.Timestamp(date)
            if "trade_date" in df.columns:
                df = df[df["trade_date"] == date_ts.strftime("%Y-%m-%d")]
            elif "timestamp" in df.columns:
                df["date"] = pd.to_datetime(df["timestamp"], unit="ms")
                df = df[df["date"].dt.date == date_ts.date()]

            col_map = {
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
                "trade_date": "date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns and "timestamp" in df.columns:
                df["date"] = pd.to_datetime(df["timestamp"], unit="ms")

            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(
                    df, ["open", "high", "low", "close", "volume", "amount"]
                )

            return df
        except Exception as e:
            logger.error("get_stock_minute failed for %s on %s: %s", symbol, date, e)
            return pd.DataFrame()

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """获取单只股票的集合竞价数据

        Note: TickFlow 不支持集合竞价数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support call auction data")
        return pd.DataFrame()

    # =========================================================================
    # 2. 估值数据
    # =========================================================================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取单只股票的估值数据

        使用 TickFlow financials.metrics() 接口。
        """
        self._require_available()
        if isinstance(symbol, list):
            result = {}
            for s in symbol:
                try:
                    result[s] = self.get_valuation(s, start_date, end_date)
                    self._client.rate_limiter.wait()
                except Exception as e:
                    logger.error("get_valuation_batch failed for %s: %s", s, e)
                    result[s] = pd.DataFrame()
            return result
        try:
            tf_symbol = self._to_tickflow_symbol(symbol)

            df = self._client.tf.financials.metrics(
                [tf_symbol],
                as_dataframe=True,
            )

            if df is None or df.empty:
                return pd.DataFrame()

            # 过滤指定股票
            if "symbol" in df.columns:
                df = df[df["symbol"] == tf_symbol]

            if df.empty:
                return pd.DataFrame()

            # 字段映射: TickFlow financials.metrics 返回 eps_basic, roe_diluted, revenue_yoy 等
            # 我们需要 pe_ratio, pb_ratio, ps_ratio, pcf_ratio, market_cap, circulating_market_cap
            # 但 TickFlow 的 metrics 接口主要返回财务指标，估值数据需要从其他途径获取
            # 这里尝试映射可用字段
            col_map = {
                "period_end": "date",
                "roe_diluted": "roe",
                "eps_basic": "eps",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_valuation failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数的估值数据

        Note: TickFlow 不直接提供指数估值，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support index valuation directly")
        return pd.DataFrame()

    # =========================================================================
    # 3. 财务数据
    # =========================================================================

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        """获取单只股票的财务报表数据

        使用 TickFlow financials.income / balance_sheet / cash_flow() 接口。
        """
        self._require_available()
        try:
            tf_symbol = self._to_tickflow_symbol(symbol)

            if table == "income":
                df = self._client.tf.financials.income(
                    [tf_symbol],
                    as_dataframe=True,
                )
            elif table == "balance":
                df = self._client.tf.financials.balance_sheet(
                    [tf_symbol],
                    as_dataframe=True,
                )
            elif table == "cashflow":
                df = self._client.tf.financials.cash_flow(
                    [tf_symbol],
                    as_dataframe=True,
                )
            else:
                logger.error("Unknown financial table: %s", table)
                return pd.DataFrame()

            if df is None or df.empty:
                return pd.DataFrame()

            # 过滤指定股票
            if "symbol" in df.columns:
                df = df[df["symbol"] == tf_symbol]

            if df.empty:
                return pd.DataFrame()

            # 字段映射
            col_map = {
                "period_end": "date",
                "revenue": "total_revenue",
                "net_income": "net_profit",
                "total_assets": "total_assets",
                "total_liabilities": "total_liabilities",
                "net_operate_cash_flow": "net_operate_cash_flow",
                "net_invest_cash_flow": "net_invest_cash_flow",
                "net_financing_cash_flow": "net_finance_cash_flow",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")

            # 根据 period 过滤
            if period == "annual":
                df = df[df.index.month == 12]
            elif period == "ttm":
                df = df.tail(4)

            # 转换数值类型
            numeric_cols = [
                c for c in df.columns if c not in {"symbol", "date", "announce_date"}
            ]
            df = self._to_numeric_cols(df, numeric_cols)

            return df.sort_index()
        except Exception as e:
            logger.error("get_financial failed for %s, table=%s: %s", symbol, table, e)
            return pd.DataFrame()

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的财务指标数据

        使用 TickFlow financials.metrics() 接口。
        """
        self._require_available()
        try:
            tf_symbol = self._to_tickflow_symbol(symbol)

            df = self._client.tf.financials.metrics(
                [tf_symbol],
                as_dataframe=True,
            )

            if df is None or df.empty:
                return pd.DataFrame()

            if "symbol" in df.columns:
                df = df[df["symbol"] == tf_symbol]

            if df.empty:
                return pd.DataFrame()

            # TickFlow metrics 返回: eps_basic, roe_diluted, debt_to_asset_ratio 等
            col_map = {
                "period_end": "date",
                "eps_basic": "eps",
                "roe_diluted": "roe",
                "debt_to_asset_ratio": "debt_to_asset",
                "revenue_yoy": "revenue_yoy",
                "net_income_yoy": "net_income_yoy",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            numeric_cols = [
                c for c in df.columns if c not in {"symbol", "date", "announce_date"}
            ]
            df = self._to_numeric_cols(df, numeric_cols)

            return df.sort_index()
        except Exception as e:
            logger.error("get_finance_indicators failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取单只股票的分红送转数据

        Note: TickFlow 不直接提供分红数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support dividend data directly")
        return pd.DataFrame()

    # =========================================================================
    # 4. 指数与行业数据
    # =========================================================================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数的日线行情数据

        使用 TickFlow klines.get() 接口，指数也使用相同接口。
        """
        self._require_available()
        try:
            tf_symbol = self._to_tickflow_symbol(symbol, is_index=True)

            kwargs = {
                "period": "1d",
                "as_dataframe": True,
            }
            if count is not None and start_date is None and end_date is None:
                kwargs["count"] = count
            else:
                if start_date:
                    kwargs["start_time"] = int(
                        pd.Timestamp(start_date).timestamp() * 1000
                    )
                if end_date:
                    kwargs["end_time"] = int(pd.Timestamp(end_date).timestamp() * 1000)
                if count is not None:
                    kwargs["count"] = count

            df = self._client.tf.klines.get(tf_symbol, **kwargs)

            if df is None or df.empty:
                return pd.DataFrame()

            col_map = {
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
                "trade_date": "date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns and "timestamp" in df.columns:
                df["date"] = pd.to_datetime(df["timestamp"], unit="ms")

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)

            return df
        except Exception as e:
            logger.error("get_index_daily failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        """获取指数在指定日期的成分股列表

        Note: TickFlow 不直接提供指数成分股，返回空列表。
        """
        logger.warning("TickFlow does not support index components directly")
        return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取行业指数的日线行情数据

        Note: TickFlow 不直接提供行业指数日线，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support industry daily data directly")
        return pd.DataFrame()

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        """获取行业分类列表

        Note: TickFlow 不提供行业分类列表，返回空列表。
        """
        logger.warning("TickFlow does not provide industry list endpoint")
        return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        """获取股票的行业分类信息

        Note: TickFlow 不提供行业分类信息，返回空 DataFrame。
        """
        logger.warning("TickFlow does not provide industry classification")
        return pd.DataFrame(
            {
                "symbol": symbols,
                "industry": [None] * len(symbols),
                "industry_code": [None] * len(symbols),
            }
        )

    # =========================================================================
    # 5. 宏观与情绪数据
    # =========================================================================

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国债收益率曲线数据

        Note: TickFlow 不提供国债收益率数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support bond yield data")
        return pd.DataFrame()

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的全市场行情快照

        使用 TickFlow quotes.get() 接口，按标的池获取。
        """
        self._require_available()
        try:
            # 尝试获取 A 股全市场行情
            df = self._client.tf.quotes.get(
                universes=["CN_Equity_A"],
                as_dataframe=True,
            )

            if df is None or df.empty:
                return pd.DataFrame()

            # 字段映射
            col_map = {
                "symbol": "symbol",
                "last_price": "close",
                "open": "open",
                "high": "high",
                "low": "low",
                "prev_close": "pre_close",
                "volume": "volume",
                "amount": "amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            # 从 ext 字段提取额外信息
            if "ext.name" in df.columns:
                df["name"] = df["ext.name"]
            if "ext.change_pct" in df.columns:
                df["change_pct"] = df["ext.change_pct"]
            if "ext.turnover_rate" in df.columns:
                df["turnover_rate"] = df["ext.turnover_rate"]

            if "symbol" in df.columns:
                df = df.set_index("symbol")

            return df
        except Exception as e:
            logger.error("get_market_spot failed for %s: %s", date, e)
            return pd.DataFrame()

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的资金流向数据

        Note: TickFlow 不提供资金流向数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support money flow data")
        return pd.DataFrame()

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金（沪深股通）的每日净流入数据

        Note: TickFlow 不提供北向资金数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support north money data")
        return pd.DataFrame()

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金对单只股票的持仓数据

        Note: TickFlow 不提供北向资金持仓数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support north money holdings")
        return pd.DataFrame()

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取分析师盈利预测数据

        Note: TickFlow 不提供分析师预测数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support analyst forecast data")
        return pd.DataFrame()

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取股东人数及户均持股数据

        Note: TickFlow 不提供股东数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support shareholder data")
        return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取宏观经济指标数据

        Note: TickFlow 不提供宏观经济数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support macro indicator data")
        return pd.DataFrame()

    # =========================================================================
    # 6. 辅助数据
    # =========================================================================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        """获取交易日历

        通过获取沪深300指数日K线日期推导交易日。
        """
        self._require_available()
        try:
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
            if not start_date:
                start_date = (pd.Timestamp(end_date) - pd.Timedelta(days=365)).strftime(
                    "%Y-%m-%d"
                )

            df = self._client.tf.klines.get(
                "000300.SH",
                period="1d",
                start_time=int(pd.Timestamp(start_date).timestamp() * 1000),
                end_time=int(pd.Timestamp(end_date).timestamp() * 1000),
                as_dataframe=True,
            )

            if df is None or df.empty:
                return pd.DatetimeIndex([])

            if "trade_date" in df.columns:
                dates = pd.to_datetime(df["trade_date"]).sort_values()
            elif "timestamp" in df.columns:
                dates = pd.to_datetime(df["timestamp"], unit="ms").sort_values()
            else:
                return pd.DatetimeIndex([])

            return pd.DatetimeIndex(dates)
        except Exception as e:
            logger.error("get_trading_calendar failed: %s", e)
            return pd.DatetimeIndex([])

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        """获取单只股票的基本信息

        使用 TickFlow instruments.get() 接口。
        """
        self._require_available()
        try:
            tf_symbol = self._to_tickflow_symbol(symbol)

            inst = self._client.tf.instruments.get(tf_symbol)

            if inst is None:
                return {}

            # TickFlow instruments 返回: symbol, name, exchange, type, ext (含 listing_date 等)
            ext = inst.get("ext", {}) if isinstance(inst, dict) else {}

            return {
                "name": inst.get("name") if isinstance(inst, dict) else None,
                "industry": ext.get("industry") if isinstance(ext, dict) else None,
                "list_date": ext.get("listing_date") if isinstance(ext, dict) else None,
                "delist_date": ext.get("delisting_date")
                if isinstance(ext, dict)
                else None,
                "special_name": ext.get("special_treatment")
                if isinstance(ext, dict)
                else None,
                "exchange": inst.get("exchange") if isinstance(inst, dict) else None,
                "type": inst.get("type") if isinstance(inst, dict) else None,
            }
        except Exception as e:
            logger.error("get_stock_info failed for %s: %s", symbol, e)
            return {}

    def get_ah_premium(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取AH股溢价数据

        Note: TickFlow 不提供AH股溢价数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support AH premium data")
        return pd.DataFrame()

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的融资融券数据

        Note: TickFlow 不提供融资融券数据，返回空 DataFrame。
        """
        logger.warning("TickFlow does not support margin trading data")
        return pd.DataFrame()

    # =========================================================================
    # 7. 交易事件
    # =========================================================================

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        logger.warning("TickFlow does not support dragon tiger list")
        return pd.DataFrame()

    def get_dragon_tiger_summary(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support dragon tiger summary")
        return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        logger.warning("TickFlow does not support limit up pool")
        return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        logger.warning("TickFlow does not support limit down pool")
        return pd.DataFrame()

    def get_limit_stats(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support limit stats")
        return pd.DataFrame()

    def get_limit_list(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support limit list")
        return pd.DataFrame()

    def get_block_deal(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support block deal data")
        return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        logger.warning("TickFlow does not support block deal summary")
        return pd.DataFrame()

    # =========================================================================
    # 8. 公司事件
    # =========================================================================

    def get_equity_pledge(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support equity pledge data")
        return pd.DataFrame()

    def get_restricted_release(
        self, symbol=None, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support restricted release data")
        return pd.DataFrame()

    def get_goodwill_data(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support goodwill data")
        return pd.DataFrame()

    def get_repurchase_data(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support repurchase data")
        return pd.DataFrame()

    def get_performance_forecast(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support performance forecast data")
        return pd.DataFrame()

    def get_performance_express(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support performance express data")
        return pd.DataFrame()

    def get_institutional_research(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support institutional research data")
        return pd.DataFrame()

    # =========================================================================
    # 9. 板块与概念
    # =========================================================================

    def get_concept_list(self) -> pd.DataFrame:
        logger.warning("TickFlow does not support concept list")
        return pd.DataFrame()

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        logger.warning("TickFlow does not support concept constituents")
        return pd.DataFrame()

    def get_stock_industry(self, symbol: str) -> dict:
        logger.warning("TickFlow does not support stock industry info")
        return {}

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        logger.warning("TickFlow does not support name history")
        return pd.DataFrame()

    def get_st_stocks(self) -> list[str]:
        logger.warning("TickFlow does not support ST stocks list")
        return []

    # =========================================================================
    # 10. 基金与可转债
    # =========================================================================

    def get_etf_list(self) -> pd.DataFrame:
        logger.warning("TickFlow does not support ETF list directly")
        return pd.DataFrame()

    def get_etf_hist(
        self, symbol, start_date=None, end_date=None, count=None
    ) -> pd.DataFrame:
        """获取ETF历史行情，复用 get_stock_daily 逻辑"""
        return self.get_stock_daily(symbol, start_date, end_date, count)

    def get_fund_nav(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support fund NAV data")
        return pd.DataFrame()

    def get_convert_bond_list(self) -> pd.DataFrame:
        logger.warning("TickFlow does not support convertible bond list")
        return pd.DataFrame()

    def get_convert_bond_hist(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        """获取可转债历史行情，复用 get_stock_daily 逻辑"""
        return self.get_stock_daily(symbol, start_date, end_date)

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        logger.warning("TickFlow does not support fund portfolio data")
        return pd.DataFrame()

    def get_lof_list(self) -> pd.DataFrame:
        logger.warning("TickFlow does not support LOF list")
        return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        logger.warning("TickFlow does not support fund list")
        return pd.DataFrame()

    # =========================================================================
    # 11. 宏观扩展
    # =========================================================================

    def get_cpi_data(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support CPI data")
        return pd.DataFrame()

    def get_ppi_data(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support PPI data")
        return pd.DataFrame()

    def get_pmi_index(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support PMI data")
        return pd.DataFrame()

    def get_m2_supply(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support M2 data")
        return pd.DataFrame()

    def get_gdp(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support GDP data")
        return pd.DataFrame()

    def get_gold_price(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support gold price data")
        return pd.DataFrame()

    def get_crude_oil(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support crude oil data")
        return pd.DataFrame()

    def get_shibor_rate(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support Shibor data")
        return pd.DataFrame()

    def get_social_financing(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support social financing data")
        return pd.DataFrame()

    def get_foreign_trade(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("TickFlow does not support foreign trade data")
        return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support currency exchange rate data")
        return pd.DataFrame()

    def get_macro_series(
        self, indicators, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support macro series data")
        return pd.DataFrame()

    # =========================================================================
    # 12. 股东深度
    # =========================================================================

    def get_top_shareholders(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support top shareholders data")
        return pd.DataFrame()

    def get_top10_float_shareholders(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support top10 float shareholders data")
        return pd.DataFrame()

    def get_institution_holdings(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support institution holdings data")
        return pd.DataFrame()

    def get_shareholder_changes(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("TickFlow does not support shareholder changes data")
        return pd.DataFrame()


SOURCE_SPEC = SourceSpec(
    name="tickflow",
    adapter_type=TickFlowDataSource,
    bindings=(
        SourceBinding(contract="stock_daily", priority=1000, method="get_stock_daily", role="backup"),
    ),
)


def create_source() -> TickFlowDataSource:
    return TickFlowDataSource()
