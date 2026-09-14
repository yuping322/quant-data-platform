"""eFinance 数据源实现

通过 eFinance 库提供数据，侧重：实时行情、快速数据获取。
"""

from __future__ import annotations

import logging
import socket
import time

import pandas as pd

from ._registry import SourceBinding, SourceSpec
from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)

logger = logging.getLogger(__name__)


class EFinanceDataSource(AbstractDataSource):
    """eFinance 数据源实现"""

    def __init__(self):
        self._efinance = None
        self._available = self._check_import()
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0

    @staticmethod
    def _check_import() -> bool:
        try:
            import efinance  # noqa: F401
            return True
        except ImportError:
            return False

    def _ensure_efinance(self):
        if self._efinance is not None:
            return
        try:
            import efinance as ef

            socket.setdefaulttimeout(15)
            self._efinance = ef
        except ImportError:
            raise RuntimeError("efinance 未安装。运行: pip install efinance")

    def is_available(self) -> bool:
        """Check if efinance package is available (import-level)."""
        return self._available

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
            result = {}
            for s in symbol:
                result[s] = self.get_stock_daily(s, start_date, end_date, count, adjust)
                time.sleep(0.1)
            return result
        try:
            self._ensure_efinance()
            ak_symbol = self._normalize_symbol(symbol)
            qfq_map = {"qfq": "1", "hfq": "2", "none": "0"}
            klt = 101  # daily
            df = self._efinance.stock.get_quote_history(
                ak_symbol, klt=klt, klt_type=int(qfq_map.get(adjust, "1"))
            )
            if df is None or df.empty:
                return pd.DataFrame()
            drop_cols = [col for col in ["股票名称", "股票代码"] if col in df.columns]
            df = df.drop(columns=drop_cols)
            col_map = {
                "日期": "date",
                "开盘": "open",
                "最高": "high",
                "最低": "low",
                "收盘": "close",
                "成交量": "volume",
                "成交额": "amount",
                "振幅": "amplitude",
                "涨跌幅": "change_pct",
                "涨跌额": "change",
                "换手率": "turnover_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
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
                    "amplitude",
                    "change_pct",
                    "change",
                    "turnover_rate",
                ],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            logger.error(f"get_stock_daily for {symbol}: {e}")
            return pd.DataFrame()

    def get_stock_minute(
        self, symbol: str, date: str, freq: MinuteFreq = "5min"
    ) -> pd.DataFrame:
        try:
            self._ensure_efinance()
            code = self._normalize_symbol(symbol)
            freq_map = {"1min": 1, "5min": 5, "15min": 15, "30min": 30, "60min": 60}
            klt = freq_map.get(freq, 5)
            df = self._efinance.stock.get_quote_history(code, klt=klt)
            if df is None or df.empty:
                return pd.DataFrame()
            drop_cols = [col for col in ["股票名称", "股票代码"] if col in df.columns]
            df = df.drop(columns=drop_cols)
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
            if "date" in df.columns:
                date_ts = pd.Timestamp(date)
                df = df[
                    df["date"].astype(str).str.startswith(date_ts.strftime("%Y-%m-%d"))
                ]
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )
            return df
        except Exception as e:
            logger.error(f"get_stock_minute for {symbol}: {e}")
            return pd.DataFrame()

    def get_call_auction(self, symbol: str, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    # ==================== 2. 估值数据 ====================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {s: pd.DataFrame() for s in symbol}
        raise NotImplementedError("eFinance does not support get_valuation")

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_index_valuation")

    # ==================== 3. 财务数据 ====================

    def get_financial(
        self, symbol: str, table: FinancialTable, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_financial")

    def get_finance_indicators(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_finance_indicators")

    def get_dividend(self, symbol: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_dividend")

    # ==================== 4. 指数与行业 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        try:
            self._ensure_efinance()
            ak_symbol = self._normalize_symbol(symbol)
            df = self._efinance.stock.get_quote_history(
                ak_symbol, klt=101, is_index=True
            )
            if df is None or df.empty:
                return pd.DataFrame()
            drop_cols = [col for col in ["股票名称", "股票代码"] if col in df.columns]
            df = df.drop(columns=drop_cols)
            col_map = {
                "日期": "date",
                "开盘": "open",
                "最高": "high",
                "最低": "low",
                "收盘": "close",
                "成交量": "volume",
                "成交额": "amount",
                "振幅": "amplitude",
                "涨跌幅": "change_pct",
                "涨跌额": "change",
                "换手率": "turnover_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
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
                    "amplitude",
                    "change_pct",
                    "change",
                    "turnover_rate",
                ],
            )
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            logger.error(f"get_index_daily for {symbol}: {e}")
            return pd.DataFrame()

    def get_index_components(self, index_symbol: str, date: str) -> list[str]:
        raise NotImplementedError("eFinance does not support get_index_components")

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_industry_daily")

    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        raise NotImplementedError("eFinance does not support get_industry_list")

    def get_industry_classification(
        self, symbols: list[str], level: IndustryLevel = "sw_l1"
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "eFinance does not support get_industry_classification"
        )

    # ==================== 5. 宏观与情绪 ====================

    def get_bond_yield(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_bond_yield")

    def get_market_spot(self, date: str) -> pd.DataFrame:
        try:
            self._ensure_efinance()
            df = self._efinance.stock.get_realtime_quotes()
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "股票代码": "symbol",
                "股票名称": "name",
                "最新价": "close",
                "涨跌幅": "change_pct",
                "成交量": "volume",
                "成交额": "amount",
                "总市值": "market_cap",
                "动态市盈率": "pe_ratio",
                "换手率": "turnover_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            keep_cols = [
                "symbol",
                "name",
                "close",
                "change_pct",
                "volume",
                "amount",
                "market_cap",
                "pe_ratio",
                "turnover_rate",
            ]
            df = df[[c for c in keep_cols if c in df.columns]]
            df = self._to_numeric_cols(
                df,
                [
                    "close",
                    "change_pct",
                    "volume",
                    "amount",
                    "market_cap",
                    "pe_ratio",
                    "turnover_rate",
                ],
            )
            if "symbol" in df.columns:
                df = df.set_index("symbol")
            return df
        except Exception as e:
            logger.error(f"get_market_spot: {e}")
            return pd.DataFrame()

    def get_money_flow(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_money_flow")

    def get_north_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_north_money")

    def get_north_money_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_north_money_holdings")

    def get_analyst_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_analyst_forecast")

    def get_shareholder_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_shareholder_data")

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_macro_indicator")

    # ==================== 6. 辅助数据 ====================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        raise NotImplementedError("eFinance does not support get_trading_calendar")

    def get_stock_info(self, symbol: str) -> dict:
        raise NotImplementedError("eFinance does not support get_stock_info")

    def get_ah_premium(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_ah_premium")

    def get_margin_trading(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_margin_trading")

    # ==================== 7-12. 扩展方法 ====================

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_dragon_tiger_list")

    def get_dragon_tiger_summary(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_dragon_tiger_summary")

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_limit_up_pool")

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_limit_down_pool")

    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_limit_stats")

    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_limit_list")

    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_block_deal")

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_block_deal_summary")

    def get_equity_pledge(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_equity_pledge")

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_restricted_release")

    def get_goodwill_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_goodwill_data")

    def get_repurchase_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_repurchase_data")

    def get_performance_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_performance_forecast")

    def get_performance_express(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_performance_express")

    def get_institutional_research(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "eFinance does not support get_institutional_research"
        )

    def get_concept_list(self) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_concept_list")

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_concept_constituents")

    def get_stock_industry(self, symbol: str) -> dict:
        raise NotImplementedError("eFinance does not support get_stock_industry")

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_name_history")

    def get_st_stocks(self) -> list[str]:
        raise NotImplementedError("eFinance does not support get_st_stocks")

    def get_etf_list(self) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_etf_list")

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_etf_hist")

    def get_fund_nav(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_fund_nav")

    def get_convert_bond_list(self) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_convert_bond_list")

    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_convert_bond_hist")

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_fund_portfolio")

    def get_lof_list(self) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_lof_list")

    def get_fund_list(self) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_fund_list")

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_cpi_data")

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_ppi_data")

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_pmi_index")

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_m2_supply")

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_gdp")

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_gold_price")

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_crude_oil")

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_shibor_rate")

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_social_financing")

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_foreign_trade")

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "eFinance does not support get_currency_exchange_rate"
        )

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_macro_series")

    def get_top_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_top_shareholders")

    def get_top10_float_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "eFinance does not support get_top10_float_shareholders"
        )

    def get_institution_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_institution_holdings")

    def get_shareholder_changes(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("eFinance does not support get_shareholder_changes")


def init_efinance_data_source() -> None:
    from .abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(EFinanceDataSource())


SOURCE_SPEC = SourceSpec(
    name="efinance",
    adapter_type=EFinanceDataSource,
    bindings=(
        SourceBinding(contract="stock_daily", priority=1001, method="get_stock_daily", role="backup"),
    ),
)


def create_source() -> EFinanceDataSource:
    return EFinanceDataSource()
