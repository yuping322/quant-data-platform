"""
数据源适配器 - 对接 jk2bt.data

此模块是 qdata 唯一依赖 jk2bt.data 的地方，
其他模块通过 DataSource 接口使用数据。

职责:
- 实现 DataSource 抽象接口的所有方法
- 将 jk2bt.data 的各种 API 映射到统一接口
- 处理数据格式标准化（列名、日期、单位）
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal


def _str_to_datetime(s: str | None) -> str | None:
    if s is None:
        return None
    if isinstance(s, datetime):
        return s
    return datetime.strptime(s, "%Y-%m-%d")


import logging
import warnings

import pandas as pd

logger = logging.getLogger(__name__)

from ..core.field_mapping import (
    VOLUME_ALIASES,
    get_optional_columns,
    require_columns,
)
from .abstract_data_source import AbstractDataSource, FinancialTable, ReportPeriod


class Jk2btDataAdapter(AbstractDataSource):
    """聚宽风格数据适配器"""

    def __init__(self):
        """初始化适配器，延迟导入 jk2bt.data"""
        try:
            from jk2bt.data.sources import get_adapter

            self._adapter = get_adapter()
            self._available = True
        except ImportError:
            self._adapter = None
            self._available = False

    def is_available(self) -> bool:
        """检查数据源是否可用"""
        return self._available

    def _require_available(self):
        """检查数据源是否可用，不可用则抛出异常"""
        if not self._available:
            raise RuntimeError(
                "jk2bt.data is not available (ImportError during initialization)"
            )

    # ==================== 1. 行情数据 ====================

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: Literal["qfq", "hfq", "none"] = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {
                s: self.get_stock_daily(s, start_date, end_date, count, adjust)
                for s in symbol
            }
        """获取股票日线行情数据"""
        self._require_available()

        from jk2bt.data.market.stock import get_stock_daily

        # jk2bt 底层总是返回 qfq 数据，adjust="none" 会触发重复警告
        # 统一转换为 qfq 以避免冗余日志
        effective_adjust = adjust
        if adjust == "none":
            effective_adjust = "qfq"

        df = get_stock_daily(
            symbol,
            start=_str_to_datetime(start_date),
            end=_str_to_datetime(end_date),
            count=count,
            adjust=effective_adjust,
        )
        return self._normalize_ohlcv(df)

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: Literal["1min", "5min", "15min", "30min", "60min"] = "1min",
    ) -> pd.DataFrame:
        """获取股票分钟线数据"""
        self._require_available()

        try:
            from jk2bt.data.market.minute import get_stock_minute

            df = get_stock_minute(symbol, date=date, freq=freq)
            return self._normalize_minute(df)
        except ImportError:
            warnings.warn("get_stock_minute not available in jk2bt.data")
            return pd.DataFrame()

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """获取集合竞价数据"""
        self._require_available()

        try:
            from jk2bt.data.market.call_auction import get_call_auction

            df = get_call_auction(symbol, date=date)
            return self._normalize_call_auction(df)
        except ImportError:
            warnings.warn("get_call_auction not available in jk2bt.data")
            return pd.DataFrame()

    # ==================== 2. 估值数据 ====================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {s: self.get_valuation(s, start_date, end_date) for s in symbol}
        """获取股票估值数据"""
        self._require_available()

        # 从多个指标合并
        indicators_map = {
            "总市值": "market_cap",
            "流通市值": "circulating_market_cap",
            "市净率": "pb_ratio",
            "市盈率": "pe_ratio",
            "市销率": "ps_ratio",
            "市现率": "pcf_ratio",
        }

        dfs = []
        for indicator, col_name in indicators_map.items():
            try:
                df = self._adapter.get_stock_valuation_baidu(
                    symbol=symbol, indicator=indicator
                )
                if df is not None and not df.empty:
                    df = df.rename(columns={"value": col_name})
                    dfs.append(df)
            except Exception as e:
                logger.debug(
                    "get_valuation: indicator fetch failed for %s: %s", indicator, e
                )
                continue

        if not dfs:
            return pd.DataFrame()

        # Merge all dataframes on date
        df = dfs[0]
        for other_df in dfs[1:]:
            merge_cols = [
                c for c in other_df.columns if c != "date" and c not in df.columns
            ]
            if merge_cols and "date" in other_df.columns:
                df = pd.merge(
                    df, other_df[["date"] + merge_cols], on="date", how="outer"
                )

        return self._normalize_valuation(df)

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数估值数据"""
        self._require_available()

        try:
            df = self._adapter.get_stock_pe_pb(symbol=index_symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_index_valuation(df)
        except Exception as e:
            warnings.warn(f"get_index_valuation failed: {e}")
            return pd.DataFrame()

    # ==================== 3. 财务数据 ====================

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        """获取财务报表数据"""
        self._require_available()

        table_method_map = {
            "income": "get_income_statement",
            "balance": "get_balance_sheet",
            "cashflow": "get_cashflow_statement",
        }

        method_name = table_method_map.get(table)
        if not method_name:
            raise ValueError(f"Unknown financial table: {table}")

        method = getattr(self._adapter, method_name, None)
        if method is None:
            raise AttributeError(f"Method {method_name} not found in adapter")

        df = method(symbol)
        return self._normalize_financial(df, table)

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取预计算的财务指标数据"""
        self._require_available()

        try:
            df = self._adapter.get_finance_indicator(
                symbol=symbol,
                start_date=start_date,
                end_date=end_date,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_finance_indicators(df)
        except Exception as e:
            warnings.warn(f"get_finance_indicators failed: {e}")
            return pd.DataFrame()

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取分红送转数据"""
        self._require_available()

        try:
            from jk2bt.data.finance import get_dividend_info

            df = get_dividend_info(symbol)
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_dividend(df)
        except ImportError:
            warnings.warn("get_dividend_info not available in jk2bt.data")
            return pd.DataFrame()

    # ==================== 4. 指数与行业数据 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数日线数据"""
        self._require_available()

        try:
            from jk2bt.data.market.index import get_index_daily

            df = get_index_daily(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            return self._normalize_ohlcv(df)
        except ImportError:
            warnings.warn("get_index_daily not available in jk2bt.data")
            return pd.DataFrame()

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        """获取指数成分股列表"""
        self._require_available()

        return self._adapter.get_index_stocks(index_symbol)

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取行业指数日线数据"""
        self._require_available()

        try:
            from jk2bt.data.market.industry import get_industry_daily

            df = get_industry_daily(industry_name, start_date, end_date)
            return self._normalize_ohlcv(df)
        except ImportError:
            warnings.warn("get_industry_daily not available in jk2bt.data")
            return pd.DataFrame()

    def get_industry_list(
        self,
        level: Literal["sw_l1", "sw_l2", "sw_l3"] = "sw_l1",
    ) -> list[str]:
        """获取行业列表"""
        self._require_available()

        try:
            from jk2bt.data.market.industry_sw import SW_LEVEL1_CODES

            return list(SW_LEVEL1_CODES.keys())
        except ImportError:
            warnings.warn("SW_LEVEL1_CODES not available in jk2bt.data")
            return []

    def get_industry_classification(
        self,
        symbols: list[str] | None = None,
        level: Literal["sw_l1", "sw_l2", "sw_l3"] = "sw_l1",
    ) -> pd.DataFrame:
        """获取股票行业分类"""
        self._require_available()

        try:
            from jk2bt.data.market.industry_sw import get_stock_industry

            df = get_stock_industry(symbols=symbols, level=level)
            return self._normalize_industry_classification(df)
        except ImportError:
            warnings.warn("get_stock_industry not available in jk2bt.data")
            return pd.DataFrame()

    # ==================== 5. 宏观与情绪数据 ====================

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国债收益率数据"""
        self._require_available()

        try:
            df = self._adapter.get_bond_yield(
                start_date=start_date,
                end_date=end_date,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_bond_yield(df)
        except Exception as e:
            warnings.warn(f"get_bond_yield failed: {e}")
            return pd.DataFrame()

    def get_market_spot(
        self,
        date: str | None = None,
    ) -> pd.DataFrame:
        """获取全市场实时行情快照"""
        self._require_available()

        try:
            df = self._adapter.get_spot_em()
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_market_spot(df)
        except Exception as e:
            warnings.warn(f"get_market_spot failed: {e}")
            return pd.DataFrame()

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股资金流向数据"""
        self._require_available()

        try:
            from jk2bt.data.market.money_flow import get_money_flow

            df = get_money_flow(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            return self._normalize_money_flow(df)
        except ImportError:
            warnings.warn("get_money_flow not available in jk2bt.data")
            return pd.DataFrame()

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金数据"""
        self._require_available()

        try:
            from jk2bt.data.market.north_money import get_north_money

            df = get_north_money(
                start=_str_to_datetime(start_date), end=_str_to_datetime(end_date)
            )
            return self._normalize_north_money(df)
        except ImportError:
            warnings.warn("get_north_money not available in jk2bt.data")
            return pd.DataFrame()

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金持股数据"""
        self._require_available()

        try:
            from jk2bt.data.market.north_money import get_north_money_holdings

            df = get_north_money_holdings(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            return self._normalize_north_money_holdings(df)
        except ImportError:
            warnings.warn("get_north_money_holdings not available in jk2bt.data")
            return pd.DataFrame()

    # ==================== 6. 辅助数据 ====================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        """获取交易日历"""
        self._require_available()

        try:
            from jk2bt.data.market.stock import get_trading_calendar

            return get_trading_calendar(
                start=_str_to_datetime(start_date), end=_str_to_datetime(end_date)
            )
        except ImportError:
            warnings.warn("get_trading_calendar not available in jk2bt.data")
            return pd.DatetimeIndex([])

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        """获取股票基本信息"""
        self._require_available()

        try:
            from jk2bt.data.finance.company_info import get_stock_info

            return get_stock_info(symbol)
        except ImportError:
            warnings.warn("get_stock_info not available in jk2bt.data")
            return {}

    def get_ah_premium(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取AH股溢价数据"""
        self._require_available()

        try:
            df = self._adapter.get_ah_stock_spot()
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_ah_premium(df, symbol)
        except Exception as e:
            warnings.warn(f"get_ah_premium failed: {e}")
            return pd.DataFrame()

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取融资融券数据"""
        self._require_available()

        try:
            from jk2bt.data.finance.margin import get_margin_trading

            df = get_margin_trading(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            return self._normalize_margin_trading(df)
        except ImportError:
            warnings.warn("get_margin_trading not available in jk2bt.data")
            return pd.DataFrame()

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取分析师盈利预测数据"""
        self._require_available()

        try:
            from jk2bt.data.finance.analyst_forecast import get_analyst_forecast

            df = get_analyst_forecast(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_analyst_forecast(df)
        except ImportError:
            warnings.warn("get_analyst_forecast not available in jk2bt.data")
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
            from jk2bt.data.finance.shareholder import get_shareholder_data

            df = get_shareholder_data(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_shareholder_data(df)
        except ImportError:
            warnings.warn("get_shareholder_data not available in jk2bt.data")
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
            from jk2bt.data.macro import get_macro_indicator

            df = get_macro_indicator(
                indicator_type,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return self._normalize_macro_indicator(df)
        except ImportError:
            warnings.warn("get_macro_indicator not available in jk2bt.data")
            return pd.DataFrame()

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取涨跌停数据"""
        self._require_available()

        try:
            from jk2bt.data.market.stock import get_limit_list

            df = get_limit_list(
                symbol,
                start=_str_to_datetime(start_date),
                end=_str_to_datetime(end_date),
            )
            return self._normalize_limit_list(df)
        except ImportError:
            warnings.warn("get_limit_list not available in jk2bt.data")
            return pd.DataFrame()

    # ==================== 数据标准化方法 ====================

    def _normalize_ohlcv(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化 OHLCV 数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()

        col_map = {
            "日期": "date",
            "date": "date",
            "datetime": "date",
            "开盘": "open",
            "open": "open",
            "最高": "high",
            "high": "high",
            "最低": "low",
            "low": "low",
            "收盘": "close",
            "close": "close",
            "成交量": "volume",
            "volume": "volume",
            "成交额": "amount",
            "amount": "amount",
            "money": "amount",
            "换手率": "turnover_rate",
            "turnover_rate": "turnover_rate",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)

        for col in [
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
            "turnover_rate",
        ]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        vol_col = get_optional_columns(df, list(VOLUME_ALIASES))
        if vol_col is not None and vol_col != "volume":
            df = df.rename(columns={vol_col: "volume"})

        require_columns(df, "open", "high", "low", "close", "amount")

        return df.sort_index()

    def _normalize_minute(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化分钟线数据"""
        return self._normalize_ohlcv(df)

    def _normalize_call_auction(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化集合竞价数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        col_map = {
            "时间": "time",
            "time": "time",
            "价格": "price",
            "price": "price",
            "成交量": "volume",
            "volume": "volume",
            "成交额": "amount",
            "amount": "amount",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        return df

    def _normalize_valuation(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化估值数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)

        for col in [
            "market_cap",
            "pb_ratio",
            "pe_ratio",
            "ps_ratio",
            "pcf_ratio",
            "circulating_market_cap",
        ]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        return df.sort_index()

    def _normalize_index_valuation(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化指数估值数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        col_map = {"日期": "date", "date": "date", "pe": "pe", "pb": "pb"}
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_financial(self, df: pd.DataFrame, table: str) -> pd.DataFrame:
        """标准化财务报表数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()

        # 尝试找到日期列
        for date_col in ["date", "日期", "report_date", "报告期"]:
            if date_col in df.columns:
                df["date"] = pd.to_datetime(df[date_col])
                df = df.set_index("date")
                break

        df.index = pd.DatetimeIndex(df.index)

        # 按表类型进行字段映射
        if table == "income":
            field_map = {
                "净利润": "net_profit",
                "归属于母公司股东的净利润": "net_profit_parent",
                "营业总收入": "total_revenue",
                "营业收入": "operating_revenue",
                "营业成本": "operating_cost",
                "营业利润": "operating_profit",
                "利润总额": "total_profit",
                "所得税费用": "income_tax_expense",
                "销售费用": "sale_expense",
                "管理费用": "admin_expense",
                "财务费用": "financial_expense",
                "研发费用": "research_expense",
                "基本每股收益": "eps",
                "稀释每股收益": "diluted_eps",
                "扣除非经常性损益后的净利润": "adjusted_net_profit",
            }
        elif table == "balance":
            field_map = {
                "资产总计": "total_assets",
                "负债合计": "total_liabilities",
                "股东权益合计": "total_equity",
                "货币资金": "cash_equivalents",
                "应收账款": "accounts_receivable",
                "存货": "inventory",
                "流动资产合计": "current_assets",
                "流动负债合计": "current_liabilities",
                "非流动资产合计": "non_current_assets",
                "非流动负债合计": "non_current_liabilities",
                "固定资产": "fixed_assets",
                "无形资产": "intangible_assets",
                "短期借款": "short_term_debt",
                "长期借款": "long_term_debt",
                "应付账款": "accounts_payable",
                "预收账款": "advances_from_customers",
                "股本": "total_shares",
                "资本公积": "capital_reserve",
                "盈余公积": "surplus_reserve",
                "未分配利润": "undistributed_profit",
            }
        elif table == "cashflow":
            field_map = {
                "经营活动产生的现金流量净额": "net_operate_cash_flow",
                "投资活动产生的现金流量净额": "net_invest_cash_flow",
                "筹资活动产生的现金流量净额": "net_finance_cash_flow",
                "销售商品、提供劳务收到的现金": "goods_service_cash",
                "现金及现金等价物净增加额": "change_in_cash",
            }
        else:
            field_map = {}

        for old, new in field_map.items():
            if old in df.columns:
                df[new] = df[old]

        return df.sort_index()

    def _normalize_finance_indicators(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化财务指标数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()

        col_map = {
            "roe": "roe",
            "ROE": "roe",
            "净资产收益率": "roe",
            "roa": "roa",
            "ROA": "roa",
            "总资产收益率": "roa",
            "gross_profit_margin": "gross_profit_margin",
            "毛利率": "gross_profit_margin",
            "net_profit_margin": "net_profit_margin",
            "净利率": "net_profit_margin",
            "debt_to_asset": "debt_to_asset",
            "资产负债率": "debt_to_asset",
            "current_ratio": "current_ratio",
            "流动比率": "current_ratio",
            "quick_ratio": "quick_ratio",
            "速动比率": "quick_ratio",
            "asset_turnover": "asset_turnover",
            "总资产周转率": "asset_turnover",
            "inventory_turnover": "inventory_turnover",
            "存货周转率": "inventory_turnover",
            "receivables_turnover": "receivables_turnover",
            "应收账款周转率": "receivables_turnover",
            "基本每股收益": "eps",
            "eps": "eps",
            "每股净资产": "bps",
            "bps": "bps",
            "营业总收入": "revenue",
            "revenue": "revenue",
            "净利润": "net_profit",
            "net_profit": "net_profit",
        }

        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_dividend(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化分红数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        col_map = {
            "除权除息日": "ex_date",
            "ex_date": "ex_date",
            "每股派息": "cash_dividend",
            "cash_dividend": "cash_dividend",
            "送股": "stock_dividend",
            "stock_dividend": "stock_dividend",
            "转增": "stock_split",
            "stock_split": "stock_split",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "ex_date" in df.columns:
            df["ex_date"] = pd.to_datetime(df["ex_date"])
            df = df.set_index("ex_date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_market_spot(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化市场快照数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        col_map = {
            "代码": "symbol",
            "code": "symbol",
            "名称": "name",
            "name": "name",
            "最新价": "close",
            "close": "close",
            "涨跌幅": "change_pct",
            "change_pct": "change_pct",
            "成交量": "volume",
            "volume": "volume",
            "成交额": "amount",
            "amount": "amount",
            "总市值": "market_cap",
            "market_cap": "market_cap",
            "市净率": "pb_ratio",
            "pb_ratio": "pb_ratio",
            "换手率": "turnover_rate",
            "turnover_rate": "turnover_rate",
            "市盈率": "pe_ratio",
            "PE": "pe_ratio",
            "市盈率-动态": "pe_ratio",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "symbol" in df.columns:
            df = df.set_index("symbol")

        return df

    def _normalize_bond_yield(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化国债收益率数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        col_map = {
            "日期": "date",
            "date": "date",
            "1年": "yield_1y",
            "5年": "yield_5y",
            "10年": "yield_10y",
            "30年": "yield_30y",
            "中国国债收益率1年": "yield_1y",
            "中国国债收益率5年": "yield_5y",
            "中国国债收益率10年": "yield_10y",
            "中国国债收益率30年": "yield_30y",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)

        yield_cols = ["yield_1y", "yield_5y", "yield_10y", "yield_30y"]
        for col in yield_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        return df.sort_index()

    def _normalize_money_flow(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化资金流向数据"""
        return self._normalize_ohlcv(df)

    def _normalize_north_money(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化北向资金数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_north_money_holdings(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化北向资金持股数据"""
        return self._normalize_ohlcv(df)

    def _normalize_industry_classification(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化行业分类数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        col_map = {
            "代码": "symbol",
            "code": "symbol",
            "行业": "industry",
            "industry": "industry",
            "行业代码": "industry_code",
            "industry_code": "industry_code",
        }
        df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
        return df

    def _normalize_ah_premium(self, df: pd.DataFrame, symbol: str) -> pd.DataFrame:
        """标准化AH股溢价数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_margin_trading(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化融资融券数据"""
        return self._normalize_ohlcv(df)

    def _normalize_analyst_forecast(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化分析师预测数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_shareholder_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化股东数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_macro_indicator(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化宏观指标数据"""
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")

        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _normalize_limit_list(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化涨跌停数据"""
        return self._normalize_ohlcv(df)

    # ==================== 扩展方法（暂未实现） ====================
    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_concept_list(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_stock_industry(self, symbol: str) -> dict:
        return {}

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_st_stocks(self) -> list[str]:
        return []

    def get_etf_list(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_fund_nav(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_convert_bond_list(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_convert_bond_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_lof_list(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()


def init_data_source() -> None:
    """
    初始化默认数据源

    使用示例:
        from qdata.data.jk2bt_data_adapter import init_data_source
        init_data_source()
    """
    from .abstract_data_source import DataSourceContext

    adapter = Jk2btDataAdapter()
    DataSourceContext.set_data_source(adapter)
