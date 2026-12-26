"""数据源抽象接口定义

定义所有指标计算需要的数据接口，是"需求方"视角的抽象层。
所有具体数据源实现都应继承 AbstractDataSource；未覆写的方法调用时抛
NotImplementedError，由 router 的 fallback 链处理，不强制全部实现。

类别 Mixin：
  新数据源可以只实现部分 Mixin（如 MarketDataMixin + FinancialMixin），
  再由 CompositeProvider/AutoDataSource 组合使用。
"""

from __future__ import annotations

import dataclasses
import threading
from abc import ABC
from contextlib import contextmanager
from typing import TYPE_CHECKING, Literal

import pandas as pd

from ..core.date_utils import tushare_date
from ..core.types import (
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)
from ._error import log_api_error
from ._registry import RegistryMeta
from .contracts import (
    auxiliary as _c_auxiliary,
    concept as _c_concept,
    corporate_event as _c_corporate_event,
    esg as _c_esg,
    financial as _c_financial,
    fund as _c_fund,
    index_industry as _c_index_industry,
    macro as _c_macro,
    market_data as _c_market_data,
    money_flow as _c_money_flow,
    news as _c_news,
    news_event as _c_news_event,
    shareholder as _c_shareholder,
    theme as _c_theme,
    trading_event as _c_trading_event,
    valuation as _c_valuation,
)

if TYPE_CHECKING:
    from collections.abc import Callable

@dataclasses.dataclass(frozen=True)
class DataSeriesMeta:
    """数据序列元信息 — 描述某条数据序列的全貌。

    每条数据序列由 (category, symbol, freq) 三元组唯一标识。
    调用方可以通过 list_series() 先发现有哪些数据可用，
    再通过 describe_series() 查阅字段含义。
    """

    series_id: str
    category: str
    symbol: str
    freq: str
    fields: list[str]
    start_date: str | None = None
    end_date: str | None = None
    description: str = ""


# =========================================================================
# 类别 Mixin — 新适配器可实现其中部分或全部
# =========================================================================


class MarketDataMixin(metaclass=RegistryMeta):
    """第一类：行情数据"""

    __tables__ = _c_market_data.TABLES
    __operations__ = _c_market_data.OPERATIONS

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        raise NotImplementedError
    def get_stock_minute(
        self, symbol: str, date: str, freq: MinuteFreq = "5min"
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_call_auction(self, symbol: str, date: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_stock_weekly(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取个股周线行情（可选实现）"""
        raise NotImplementedError

    def get_stock_monthly(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取个股月线行情（可选实现）"""
        raise NotImplementedError

    def get_market_spot(self, date: str) -> pd.DataFrame:
        raise NotImplementedError

    def get_stock_suspend(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股停复牌信息（可选实现）"""
        raise NotImplementedError

    def get_limit_price(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股涨跌停价格（可选实现）"""
        raise NotImplementedError


class ValuationMixin(metaclass=RegistryMeta):
    """估值数据"""

    __tables__ = _c_valuation.TABLES
    __operations__ = _c_valuation.OPERATIONS

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        raise NotImplementedError
    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_peer_comparison(
        self, symbol: str, comparison_type: str = "growth"
    ) -> pd.DataFrame:
        raise NotImplementedError

    def get_adj_factor(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取复权因子（可选实现）

        Returns:
            DataFrame，index 为 DatetimeIndex，列: adj_factor
        """
        raise NotImplementedError

    def get_daily_basic(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取每日基础指标（可选实现）"""
        raise NotImplementedError

    def get_index_daily_basic(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数每日基础指标（可选实现）"""
        raise NotImplementedError


class FinancialMixin(metaclass=RegistryMeta):
    """第三类：财务数据"""

    __tables__ = _c_financial.TABLES
    __operations__ = _c_financial.OPERATIONS

    def get_financial(
        self, symbol: str, table: FinancialTable, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        raise NotImplementedError

    def get_financial_batch(
        self,
        symbols: list[str],
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> dict[str, pd.DataFrame]:
        """批量获取多只股票的财务报表数据（默认实现：逐 symbol 调用 get_financial）。

        Args:
            symbols: 股票代码列表
            table: 报表类型
            period: 报告周期

        Returns:
            dict[str, pd.DataFrame]，key 为股票代码，value 为对应 DataFrame。
        """
        result = {}
        for sym in symbols:
            df = self.get_financial(sym, table=table, period=period)
            if not df.empty:
                result[sym] = df
        return result

    def get_finance_indicators(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_dividend(self, symbol: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_revenue_composition(
        self, symbol: str, report_date: str | None = None
    ) -> pd.DataFrame:
        """获取主营业务构成（可选实现）

        按产品/行业/地区拆分的收入构成。

        Returns:
            DataFrame 列: report_date, segment_type, segment_name,
                          revenue, revenue_ratio, cost, profit, profit_ratio
        """
        raise NotImplementedError

    def get_audit_opinion(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取财务审计意见（可选实现）

        Returns:
            DataFrame 列: report_date, auditor, opinion_type
        """
        raise NotImplementedError

    def get_disclosure_date(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取财报预约披露日期（可选实现）

        Returns:
            DataFrame 列: report_date, actual_date, disclosure_date, report_type
        """
        raise NotImplementedError

    def get_analyst_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取分析师盈利预测数据（可选实现）"""
        raise NotImplementedError

    def get_dividend_detail(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取分红送转明细（可选实现）"""
        raise NotImplementedError

    def get_fina_indicator(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取财务指标补充数据（可选实现）"""
        raise NotImplementedError

    def get_income_detailed(
        self, symbol: str, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        """获取详细利润表（可选实现）"""
        raise NotImplementedError

    def get_balance_detailed(
        self, symbol: str, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        """获取详细资产负债表（可选实现）"""
        raise NotImplementedError

    def get_cashflow_detailed(
        self, symbol: str, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        """获取详细现金流量表（可选实现）"""
        raise NotImplementedError


class IndexIndustryMixin(metaclass=RegistryMeta):
    """第四类：指数与行业"""

    __tables__ = _c_index_industry.TABLES
    __operations__ = _c_index_industry.OPERATIONS

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_index_components(self, index_symbol: str, date: str) -> list[str]:
        raise NotImplementedError
    def get_index_spot(self, symbol: str | None = None) -> pd.DataFrame:
        """获取指数实时行情数据（可选实现）

        Args:
            symbol: 指数类别，如 "上证系列指数"。为 None 时返回所有指数

        Returns:
            DataFrame，index 为代码，列包括:
                - name: 名称
                - close: 最新价
                - change: 涨跌额
                - change_pct: 涨跌幅
                - open: 今开
                - high: 最高
                - low: 最低
                - prev_close: 昨收
                - volume: 成交量
                - amount: 成交额
        """
        raise NotImplementedError

    def get_index_minute(
        self,
        symbol: str,
        freq: MinuteFreq = "5min",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数分时行情数据（可选实现）

        Args:
            symbol: 指数代码，如 "000001"
            freq: 分钟频率，"1min"|"5min"|"15min"|"30min"|"60min"
            start_date: 开始时间，格式 "YYYY-MM-DD HH:MM:SS"
            end_date: 结束时间，格式 "YYYY-MM-DD HH:MM:SS"

        Returns:
            DataFrame，index 为时间戳，列包括:
                - open: 开盘价
                - high: 最高价
                - low: 最低价
                - close: 收盘价
                - volume: 成交量
                - amount: 成交额
                - avg_price: 均价
        """
        raise NotImplementedError

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        raise NotImplementedError
    def get_industry_classification(
        self, symbols: list[str], level: IndustryLevel = "sw_l1"
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_index_weight(self, index_symbol: str, date: str) -> pd.DataFrame:
        """获取指数成分权重（可选实现）

        Returns:
            DataFrame 列: symbol, weight
        """
        raise NotImplementedError

    def get_index_weekly(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数周线行情（可选实现）"""
        raise NotImplementedError

    def get_index_monthly(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数月线行情（可选实现）"""
        raise NotImplementedError


class MacroMixin(metaclass=RegistryMeta):
    """第五类：宏观数据

    子分组:
      - 价格指数: CPI, PPI
      - 货币金融: M2, 社融, Shibor
      - 经济景气: PMI, GDP, 外贸
      - 利率汇率: 国债收益率, 汇率
      - 大宗商品: 黄金, 原油
      - 通用: macro_indicator, macro_series
    """

    __tables__ = _c_macro.TABLES
    __operations__ = _c_macro.OPERATIONS

    # -- 利率汇率 --
    def get_bond_yield(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    # -- 通用 --
    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError

    # -- 价格指数 --
    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    # -- 经济景气 --
    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    # -- 货币金融 --
    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    # -- 大宗商品 --
    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    def get_commodity_futures_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国内商品期货日线数据（可选实现）"""
        raise NotImplementedError

    def get_index_implied_vol(
        self,
        index: str = "300etf",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取期权隐含波动率指数（QVIX系列，可选实现，默认返回空表）

        Args:
            index: 标的，可选 "50etf"/"300etf"/"500etf"/"1000index"/"cyb"
        """
        return pd.DataFrame()

    # -- 汇率 --
    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    # -- 通用批量 --
    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError


class MoneyFlowMixin(metaclass=RegistryMeta):
    """资金流向"""

    __tables__ = _c_money_flow.TABLES
    __operations__ = _c_money_flow.OPERATIONS

    def get_money_flow(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_north_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_north_money_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError


class TradingEventMixin(metaclass=RegistryMeta):
    """交易事件（龙虎榜、涨跌停、大宗交易）"""

    __tables__ = _c_trading_event.TABLES
    __operations__ = _c_trading_event.OPERATIONS


    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        raise NotImplementedError

    def get_dragon_tiger_summary(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_limit_up_pool(
        self, date: str, pool_type: str = "today"
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_limit_up_pool_detailed(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        """获取详细涨停板数据（涨停池/炸板池/强势股池）。

        封装 akshare 的涨停板系列 API，比 get_limit_up_pool 返回更多字段。

        Args:
            date: 日期 YYYY-MM-DD
            pool_type: 池类型 — "today" (今日涨停), "previous" (昨日涨停),
                       "strong" (强势股), "zbgc" (炸板股)

        Returns:
            DataFrame with columns: symbol, name, sector, close, pct_chg,
            seal_time, seal_amount, pool_type

        Raises:
            NotImplementedError: 如果该数据源不支持
        """
        raise NotImplementedError(type(self).__name__)
    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_block_trade(self, date: str) -> pd.DataFrame:
        """大宗交易明细（按日期，每条交易一行）。

        默认未实现；已有 adapter 可 override。AutoDataSource 通过 __getattr__ 委托。
        """
        raise NotImplementedError
    def get_market_anomalies(self) -> pd.DataFrame:
        raise NotImplementedError


class CorporateEventMixin(metaclass=RegistryMeta):
    """公司事件（股权质押、解禁、回购等）"""

    __tables__ = _c_corporate_event.TABLES
    __operations__ = _c_corporate_event.OPERATIONS

    def get_equity_pledge(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_goodwill_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_repurchase_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_performance_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_performance_express(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_institutional_research(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    def get_pledge_detail(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取股权质押明细（可选实现）"""
        raise NotImplementedError


class ConceptMixin(metaclass=RegistryMeta):
    """板块与概念"""

    __tables__ = _c_concept.TABLES
    __operations__ = _c_concept.OPERATIONS


    def get_concept_list(self) -> pd.DataFrame:
        raise NotImplementedError
    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_stock_industry(self, symbol: str) -> dict:
        raise NotImplementedError
    def get_name_history(self, symbol: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_st_stocks(self) -> list[str]:
        raise NotImplementedError


class ThemeMixin(metaclass=RegistryMeta):
    """主题数据 — theme_meta / theme_stock"""

    __tables__ = _c_theme.TABLES
    __operations__ = _c_theme.OPERATIONS

    def get_theme_list(self) -> pd.DataFrame:
        """获取主题列表。子类可选覆盖。"""
        import warnings
        warnings.warn(f"{type(self).__name__} does not implement get_theme_list")
        return pd.DataFrame()

    def get_theme_basket(self, theme_name: str) -> pd.DataFrame:
        """获取主题成分股。子类可选覆盖。"""
        import warnings
        warnings.warn(f"{type(self).__name__} does not implement get_theme_basket")
        return pd.DataFrame()

    def resolve_symbol_themes(self, symbol: str) -> list[str]:
        """解析股票所属主题。子类可选覆盖。"""
        import warnings
        warnings.warn(f"{type(self).__name__} does not implement resolve_symbol_themes")
        return []


class FundMixin(metaclass=RegistryMeta):
    """基金与可转债"""

    __tables__ = _c_fund.TABLES
    __operations__ = _c_fund.OPERATIONS


    def get_etf_list(self) -> pd.DataFrame:
        raise NotImplementedError

    def get_option_list(self, exchange: str = "SSE") -> pd.DataFrame:
        raise NotImplementedError

    def get_option_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_fund_nav(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_convert_bond_list(self) -> pd.DataFrame:
        raise NotImplementedError
    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        raise NotImplementedError
    def get_lof_list(self) -> pd.DataFrame:
        raise NotImplementedError
    def get_fund_list(self) -> pd.DataFrame:
        raise NotImplementedError

    def get_fund_share(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """ETF/基金份额变化（申赎流的数据源）。

        Returns:
            DataFrame，列含 date / fd_share（份额）/ fund_type / _source。
            无数据时返回空 DataFrame。

        Note:
            该方法此前只在 tushare_adapter 与 router 三张表里存在、抽象层没有
            声明（见 docs/plans/data_layer_workplan_20260729.md 附录 B.4）。
            尚无对应 CacheTable —— 注册 schema + 接入 sync 是 Phase 3.1。
        """
        raise NotImplementedError


class ShareholderMixin(metaclass=RegistryMeta):
    """股东深度"""

    __tables__ = _c_shareholder.TABLES
    __operations__ = _c_shareholder.OPERATIONS

    def get_top_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_top10_float_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_institution_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_shareholder_changes(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_management_holdings(self, symbol: str) -> pd.DataFrame:
        raise NotImplementedError

    def get_shareholder_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取股东人数数据（可选实现）"""
        raise NotImplementedError


class AuxiliaryMixin(metaclass=RegistryMeta):
    """辅助数据（交易日历、股票信息、AH溢价、融资融券）"""

    __tables__ = _c_auxiliary.TABLES
    __operations__ = _c_auxiliary.OPERATIONS

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        raise NotImplementedError
    def get_stock_info(self, symbol: str) -> dict:
        raise NotImplementedError

    def get_stock_list(self) -> list[str]:
        """全市场上市股票代码列表（标准化格式，如 000001.SZ）。

        Note:
            与 get_fund_share 同因：此前只在 tushare_adapter 与 router 里存在、
            抽象层没有声明。见 docs/plans/data_layer_workplan_20260729.md 附录 B.4。
        """
        raise NotImplementedError

    def get_ah_premium(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_margin_trading(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError
    def get_share_structure(self, symbol: str) -> pd.DataFrame:
        raise NotImplementedError

    def get_chip_distribution(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError

    def get_broker_recommend(self, report_date: str | None = None) -> pd.DataFrame:
        raise NotImplementedError

    def get_new_high_low_stat(self) -> pd.DataFrame:
        raise NotImplementedError

    def get_below_net_asset_stat(self) -> pd.DataFrame:
        raise NotImplementedError


class NewsMixin(metaclass=RegistryMeta):
    """第十三类：新闻数据

    提供聚合新闻数据（知乎、微博、财联社、华尔街见闻等）的获取接口。
    """

    __tables__ = _c_news.TABLES
    __operations__ = _c_news.OPERATIONS

    def get_news_sources(self) -> pd.DataFrame:
        """获取可用新闻源列表

        Returns:
            DataFrame 列: source_id, name, column, type, interval, home, title, desc
        """
        return pd.DataFrame(
            columns=[
                "source_id",
                "name",
                "category",
                "type",
                "interval",
                "home",
                "title",
                "desc",
            ]
        )

    def get_news_data(self, source_id: str, limit: int = 50) -> pd.DataFrame:
        """获取指定新闻源的最新条目

        Args:
            source_id: 新闻源 ID（zhihu / weibo / wallstreetcn-quick ...）
            limit: 返回条数上限

        Returns:
            DataFrame 列: id, title, url, mobile_url, pub_date, extra
        """
        return pd.DataFrame(
            columns=["id", "title", "url", "mobile_url", "pub_date", "extra"]
        )


class RealTimeMixin:
    """第十四类：实时行情推送

    提供逐笔成交、实时快照的订阅/取消订阅接口。
    这是一个可选 Mixin，非默认实现。数据源适配器可以选择性地继承它。
    """

    def connect(self) -> bool:
        """建立实时数据连接"""
        msg = "Real-time not supported by this data source"
        raise NotImplementedError(msg)

    def disconnect(self) -> None:
        """断开实时数据连接"""
        msg = "Real-time not supported by this data source"
        raise NotImplementedError(msg)

    def is_connected(self) -> bool:
        """检查实时连接状态"""
        return False

    def subscribe_ticks(
        self,
        symbols: list[str],
        on_tick: Callable[[str, pd.DataFrame], None],
    ) -> None:
        """订阅逐笔成交数据"""
        msg = "Real-time not supported by this data source"
        raise NotImplementedError(msg)

    def subscribe_quotes(
        self,
        symbols: list[str],
        on_quote: Callable[[str, pd.DataFrame], None],
    ) -> None:
        """订阅实时快照（5档行情）"""
        msg = "Real-time not supported by this data source"
        raise NotImplementedError(msg)

    def unsubscribe(self, symbols: list[str] | None = None) -> None:
        """取消订阅"""
        msg = "Real-time not supported by this data source"
        raise NotImplementedError(msg)


class ESGMixin(metaclass=RegistryMeta):
    """ESG评级数据

    这是可选 Mixin，提供环境、社会和治理(ESG)评级数据。
    支持新浪(sina)、MSCI(msci)、路孚特(rft)、秩鼎(zd)、华证指数(hz) 五种来源。
    """

    __tables__ = _c_esg.TABLES
    __operations__ = _c_esg.OPERATIONS

    def get_esg_rating(
        self, source: str = "sina", date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError


class NewsEventMixin(metaclass=RegistryMeta):
    """第十五类：新闻与事件数据 — 持久化 + 实时

    提供新闻、研报、内部交易、重大合同、互动问答、热搜、公告、财经日历、政策数据等。
    对应 schemas/news_event.py 中的全部持久化表。
    实时数据方法 (get_realtime_news / get_realtime_hot) 不走缓存。
    具体数据适配器实现对应方法。
    """

    __tables__ = _c_news_event.TABLES
    __operations__ = _c_news_event.OPERATIONS

    # ── 持久化数据 (日频，有缓存) ──

    def get_stock_news(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> pd.DataFrame:
        """获取个股新闻

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期
            limit: 返回条数上限

        Returns:
            DataFrame 列: symbol, pub_date, title, content, url, source, source_id
        """
        raise NotImplementedError

    def get_news_flash(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        sources: list[str] | None = None,
    ) -> pd.DataFrame:
        """获取全市场新闻快讯

        Args:
            start_date: 开始时间
            end_date: 结束时间
            sources: 新闻来源列表

        Returns:
            DataFrame 列: pub_date, pub_time, title, content, source, source_id
        """
        raise NotImplementedError

    def get_analyst_report(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 100,
    ) -> pd.DataFrame:
        """获取券商研究报告

        Args:
            symbol: 股票代码 (None 表示全市场)
            start_date: 开始日期
            end_date: 结束日期
            limit: 返回条数上限

        Returns:
            DataFrame 列: symbol, pub_date, title, author, broker, rating, target_price, url
        """
        raise NotImplementedError

    def get_insider_trade(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取内部交易数据（董监高增减持）

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: symbol, trade_date, trader_name, relation, change_shares, change_price, hold_shares_after, change_type
        """
        raise NotImplementedError

    def get_major_contract(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取重大合同数据

        Args:
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: symbol, announce_date, contract_type, contract_name, contract_amount, revenue_ratio, counterpart
        """
        raise NotImplementedError

    def get_interactive_qa(self, symbol: str, limit: int = 100) -> pd.DataFrame:
        """获取互动问答数据

        Args:
            symbol: 股票代码
            limit: 返回条数上限

        Returns:
            DataFrame 列: symbol, q_date, question, answer, source
        """
        raise NotImplementedError

    def get_stock_hot_rank(self, date: str | None = None) -> pd.DataFrame:
        """获取个股热度排名

        Args:
            date: 日期 (None 表示当日)

        Returns:
            DataFrame 列: date, symbol, name, hot_rank, hot_score, change_pct
        """
        raise NotImplementedError

    def get_stock_announcement(
        self,
        symbol: str | None = None,
        category: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 500,
    ) -> pd.DataFrame:
        """获取上市公司公告

        Args:
            symbol: 股票代码 (None 表示全市场)
            category: 公告分类 (None 表示全部)
            start_date: 开始日期
            end_date: 结束日期
            limit: 返回条数上限

        Returns:
            DataFrame 列: symbol, announce_date, title, category, url
        """
        raise NotImplementedError

    def get_eco_calendar(
        self, date: str | None = None, country: str | None = None
    ) -> pd.DataFrame:
        """获取全球经济日历

        Args:
            date: 日期 (None 表示全部)
            country: 国家 (None 表示全部)

        Returns:
            DataFrame 列: date, country, event, value, pre_value, fore_value, importance
        """
        raise NotImplementedError

    def get_policy_news(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """获取政策法规新闻

        Args:
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: pub_date, org, title, ptype, url
        """
        raise NotImplementedError

    # ── 预计算数据 (从 NEWS_SENTIMENT_DAILY 读取) ──

    def get_news_sentiment_daily(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取日频新闻情感聚合数据

        Args:
            symbol: 股票代码 (None 表示全市场)
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: symbol, date, sentiment_mean, sentiment_std, news_volume, positive_ratio, sentiment_zscore, source_count
        """
        raise NotImplementedError

    def get_industry_news_sentiment(
        self,
        industry: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取行业级新闻情感聚合数据

        Args:
            industry: 申万一级行业名称 (None 表示全行业)
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: industry, date, stock_count, coverage_ratio,
                sentiment_mean, sentiment_std, news_volume_total,
                positive_ratio, sentiment_zscore_mean, top_stocks, bottom_stocks
        """
        raise NotImplementedError

    def get_concept_sentiment(
        self,
        concept: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取概念级新闻情感聚合数据

        Args:
            concept: 概念代码 (None 表示全概念)
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: concept, date, mention_count, heat_ratio,
                related_stocks, stock_count, sentiment_mean
        """
        raise NotImplementedError

    # ── 实时数据 (不走缓存) ──

    def get_realtime_news(
        self, sources: list[str] | None = None, limit_per_source: int = 20
    ) -> pd.DataFrame:
        """获取实时新闻（从 NewsNow 等源，不缓存）

        Args:
            sources: 新闻源 ID 列表 (None 表示全部金融源)
            limit_per_source: 每个源最大条数

        Returns:
            DataFrame 列: id, title, url, pub_date, source_id
        """
        raise NotImplementedError

    def get_realtime_hot(self) -> pd.DataFrame:
        """获取实时热度排名（不缓存）

        Returns:
            DataFrame 列: symbol, name, rank, hot_score, change_pct
        """
        raise NotImplementedError


# 历史上曾用 @abstractmethod 标记的 68 个方法名（见
# docs/plans/data_layer_workplan_20260729.md Phase 1）。ABC 强制契约已移除，
# 这份快照仅供 storage.py::_auto_generate_storage_readers 判断"无对应缓存表的
# 方法该 stub 成空 DataFrame 还是 raise NotImplementedError"——StorageDataSource
# 只读本地缓存，对这批方法保持"无数据则返回空表"的既有行为。
# 不要往这个集合里加新名字：新方法直接留给基类默认的 NotImplementedError
# 即可（router fallback 会正确处理），这里只是冻结存量兼容面。
CACHE_STUB_TO_EMPTY_METHODS: frozenset[str] = frozenset(
    {
        "get_ah_premium",
        "get_block_deal",
        "get_block_deal_summary",
        "get_bond_yield",
        "get_call_auction",
        "get_concept_constituents",
        "get_concept_list",
        "get_convert_bond_hist",
        "get_convert_bond_list",
        "get_cpi_data",
        "get_crude_oil",
        "get_currency_exchange_rate",
        "get_dividend",
        "get_dragon_tiger_list",
        "get_dragon_tiger_summary",
        "get_equity_pledge",
        "get_esg_rating",
        "get_etf_hist",
        "get_etf_list",
        "get_finance_indicators",
        "get_financial",
        "get_foreign_trade",
        "get_fund_list",
        "get_fund_nav",
        "get_fund_portfolio",
        "get_gdp",
        "get_gold_price",
        "get_goodwill_data",
        "get_index_components",
        "get_index_daily",
        "get_index_valuation",
        "get_industry_classification",
        "get_industry_daily",
        "get_industry_list",
        "get_institution_holdings",
        "get_institutional_research",
        "get_limit_down_pool",
        "get_limit_list",
        "get_limit_stats",
        "get_limit_up_pool",
        "get_lof_list",
        "get_m2_supply",
        "get_macro_indicator",
        "get_macro_series",
        "get_margin_trading",
        "get_market_spot",
        "get_money_flow",
        "get_name_history",
        "get_north_money",
        "get_north_money_holdings",
        "get_performance_express",
        "get_performance_forecast",
        "get_pmi_index",
        "get_ppi_data",
        "get_repurchase_data",
        "get_restricted_release",
        "get_shareholder_changes",
        "get_shibor_rate",
        "get_social_financing",
        "get_st_stocks",
        "get_stock_daily",
        "get_stock_industry",
        "get_stock_info",
        "get_stock_minute",
        "get_top10_float_shareholders",
        "get_top_shareholders",
        "get_trading_calendar",
        "get_valuation",
    }
)


class AbstractDataSource(
    MarketDataMixin,
    ValuationMixin,
    FinancialMixin,
    IndexIndustryMixin,
    MacroMixin,
    MoneyFlowMixin,
    TradingEventMixin,
    CorporateEventMixin,
    ConceptMixin,
    ThemeMixin,
    FundMixin,
    ShareholderMixin,
    AuxiliaryMixin,
    NewsMixin,
    NewsEventMixin,
    ABC,
):
    """数据源抽象基类

    定义所有指标计算所需的数据接口。
    子类按需覆写方法；未覆写的方法调用时抛 NotImplementedError，
    router 的 fallback 链（except NotImplementedError: continue）会自动
    跳到下一数据源。不再用 @abstractmethod 强制要求所有 adapter
    实现全部方法（见 docs/plans/data_layer_workplan_20260729.md Phase 1）。

    可选 Mixin（按需实现）：
    - ESGMixin: ESG评级
    - RealTimeMixin: 实时行情推送

    数据源适配器可以选择性地继承这些可选 Mixin。
    """

    # =========================================================================
    # 第一类：行情数据 (5个)
    # =========================================================================

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取股票的日线行情数据

        Args:
            symbol: 股票代码，如 "000001.XSHE" 或 "000001"，也支持 List[str] 批量查询
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"
            count: 获取最近 count 个交易日的数据，与 start_date/end_date 互斥
            adjust: 复权类型，"qfq"=前复权，"hfq"=后复权，"none"=不复权

        Returns:
            当 symbol 为 str 时，返回 DataFrame，index 为 DatetimeIndex，列包括:
                - open: 开盘价 (float64)
                - high: 最高价 (float64)
                - low: 最低价 (float64)
                - close: 收盘价 (float64)
                - volume: 成交量，单位为股 (float64)
                - amount: 成交额，单位为元 (float64)
                - turnover_rate: 换手率，小数格式如0.05表示5% (float64, 如数据源提供)
            当 symbol 为 List[str] 时，返回 Dict[str, DataFrame]，key 为股票代码
        """
        raise NotImplementedError

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        """获取单只股票的分时行情数据

        Args:
            symbol: 股票代码
            date: 交易日期，格式 "YYYY-MM-DD"
            freq: 分钟频率，"1min"|"5min"|"15min"|"30min"|"60min"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - open: 开盘价
                - high: 最高价
                - low: 最低价
                - close: 收盘价
                - volume: 成交量
                - amount: 成交额
        """
        raise NotImplementedError

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """获取单只股票的集合竞价数据

        Args:
            symbol: 股票代码
            date: 交易日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为时间戳，列包括:
                - price: 价格
                - volume: 成交量
                - amount: 成交额
                - bid_volume: 买盘量
                - ask_volume: 卖盘量
        """
        raise NotImplementedError

    def get_stock_weekly(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取个股周线行情数据（可选实现）

        可由日线聚合得到，也可直接查询周线接口。

        Args:
            symbol: 股票代码，也支持 List[str] 批量查询
            start_date: 开始日期
            end_date: 结束日期
            count: 获取最近 count 周的数据
            adjust: 复权类型

        Returns:
            DataFrame，index 为 DatetimeIndex，列同 get_stock_daily
        """
        raise NotImplementedError

    def get_stock_monthly(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取个股月线行情数据（可选实现）"""
        raise NotImplementedError

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的全市场行情快照

        Args:
            date: 交易日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为股票代码 (symbol)，列包括:
                - close: 收盘价
                - change_pct: 涨跌幅（百分比格式，如 5.0 表示 5%）
                - volume: 成交量，单位为股
                - amount: 成交额，单位为元
                - market_cap: 总市值
                - circulating_market_cap: 流通市值
                - pe_ratio: 市盈率
                - pb_ratio: 市净率
                - turnover_rate: 换手率，小数格式如 0.05 表示 5%
        """
        raise NotImplementedError

    # =========================================================================
    # 第二类：估值数据 (4个)
    # =========================================================================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """获取股票的估值数据

        Args:
            symbol: 股票代码，也支持 List[str] 批量查询
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            当 symbol 为 str 时，返回 DataFrame，index 为 DatetimeIndex，列包括:
                - pe_ratio: 市盈率
                - pb_ratio: 市净率
                - ps_ratio: 市销率
                - pcf_ratio: 市现率
                - market_cap: 总市值
                - circulating_market_cap: 流通市值
            当 symbol 为 List[str] 时，返回 Dict[str, DataFrame]，key 为股票代码
        """
        raise NotImplementedError

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数的估值数据

        Args:
            index_symbol: 指数代码，如 "000300.XSHG"
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - pe: 滚动市盈率(TTM)
                - pb: 市净率
                - dividend_yield: 股息率
        """
        raise NotImplementedError

    def get_adj_factor(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取复权因子（可选实现）

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - adj_factor: 复权因子
        """
        raise NotImplementedError

    # =========================================================================
    # 第三类：财务数据 (7个)
    # =========================================================================

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        """获取单只股票的财务报表数据

        Args:
            symbol: 股票代码
            table: 报表类型，"income"=利润表，"balance"=资产负债表，"cashflow"=现金流量表
            period: 报告周期，"quarterly"=单季度，"annual"=年度，"ttm"=滚动12个月

        Returns:
            DataFrame，index 为报告期 (DatetimeIndex)，列为对应财务报表科目。
            具体列名因 table 类型而异。
        """
        raise NotImplementedError

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的财务指标数据

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - roe: 净资产收益率
                - roa: 总资产收益率
                - gross_profit_margin: 毛利率
                - net_profit_margin: 净利率
                - debt_to_asset: 资产负债率
                - current_ratio: 流动比率
                - quick_ratio: 速动比率
                - asset_turnover: 总资产周转率
                - inventory_turnover: 存货周转率
                - receivables_turnover: 应收账款周转率
        """
        raise NotImplementedError

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取单只股票的分红送转数据

        Args:
            symbol: 股票代码

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - cash_dividend: 现金分红（每股）
                - stock_dividend: 股票股利（每股送股数）
                - stock_split: 转增股本（每股转增数）
                - ex_date: 除权除息日
        """
        raise NotImplementedError

    def get_revenue_composition(
        self,
        symbol: str,
        report_date: str | None = None,
    ) -> pd.DataFrame:
        """获取主营业务构成（可选实现）

        按产品/行业/地区拆分的收入构成。

        Args:
            symbol: 股票代码
            report_date: 报告期，如 "2024-12-31"

        Returns:
            DataFrame 列: report_date, segment_type, segment_name,
                          revenue, revenue_ratio, cost, profit, profit_ratio
        """
        raise NotImplementedError

    def get_audit_opinion(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取财务审计意见（可选实现）

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: report_date, auditor, opinion_type
        """
        raise NotImplementedError

    def get_disclosure_date(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取财报预约披露日期（可选实现）

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame 列: report_date, disclosure_date, actual_date, report_type
        """
        raise NotImplementedError

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取分析师盈利预测数据（一致预期）

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - year: 预测年度 (int)
                - num_analysts: 预测机构数
                - eps_mean: 每股收益均值
                - eps_min: 每股收益最小值
                - eps_max: 每股收益最大值
        """
        raise NotImplementedError

    # =========================================================================
    # 第四类：指数与行业 (8个)
    # =========================================================================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数的日线行情数据

        Args:
            symbol: 指数代码，如 "000300.XSHG"
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"
            count: 获取最近 count 个交易日的数据，与 start_date/end_date 互斥

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - open: 开盘价
                - high: 最高价
                - low: 最低价
                - close: 收盘价
                - volume: 成交量
                - amount: 成交额
        """
        raise NotImplementedError

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        """获取指数在指定日期的成分股列表

        Args:
            index_symbol: 指数代码，如 "000300.XSHG"
            date: 查询日期，格式 "YYYY-MM-DD"

        Returns:
            List[str]，成分股股票代码列表
        """
        raise NotImplementedError

    def get_index_spot(
        self,
        symbol: str | None = None,
    ) -> pd.DataFrame:
        """获取指数实时行情数据（可选实现）

        Args:
            symbol: 指数类别，如 "上证系列指数"。为 None 时返回所有指数

        Returns:
            DataFrame，index 为代码，列包括:
                - name: 名称
                - close: 最新价
                - change: 涨跌额
                - change_pct: 涨跌幅
                - open: 今开
                - high: 最高
                - low: 最低
                - prev_close: 昨收
                - volume: 成交量
                - amount: 成交额
        """
        raise NotImplementedError

    def get_index_minute(
        self,
        symbol: str,
        freq: MinuteFreq = "5min",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数分时行情数据（可选实现）

        Args:
            symbol: 指数代码，如 "000001"
            freq: 分钟频率，"1min"|"5min"|"15min"|"30min"|"60min"
            start_date: 开始时间，格式 "YYYY-MM-DD HH:MM:SS"
            end_date: 结束时间，格式 "YYYY-MM-DD HH:MM:SS"

        Returns:
            DataFrame，index 为时间戳，列包括:
                - open: 开盘价
                - high: 最高价
                - low: 最低价
                - close: 收盘价
                - volume: 成交量
                - amount: 成交额
                - avg_price: 均价
        """
        raise NotImplementedError

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取行业指数的日线行情数据

        Args:
            industry_name: 行业名称，如 "银行"、"电子"
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - open: 开盘价
                - high: 最高价
                - low: 最低价
                - close: 收盘价
                - volume: 成交量
                - amount: 成交额
                - change_pct: 涨跌幅
        """
        raise NotImplementedError

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        """获取行业分类列表

        Args:
            level: 行业分类级别，"sw_l1"=申万一级，"sw_l2"=申万二级，"sw_l3"=申万三级

        Returns:
            List[str]，行业名称列表
        """
        raise NotImplementedError

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        """获取股票的行业分类信息

        Args:
            symbols: 股票代码列表
            level: 行业分类级别，"sw_l1"=申万一级，"sw_l2"=申万二级，"sw_l3"=申万三级

        Returns:
            DataFrame，列包括:
                - symbol: 股票代码
                - industry: 行业名称
                - industry_code: 行业代码
        """
        raise NotImplementedError

    def get_index_weight(
        self,
        index_symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """获取指数成分权重（可选实现）

        Args:
            index_symbol: 指数代码，如 "000300.XSHG"
            date: 查询日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame 列: symbol, weight
        """
        raise NotImplementedError

    def get_index_weekly(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数周线行情数据（可选实现）"""
        raise NotImplementedError

    def get_index_monthly(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数月线行情数据（可选实现）"""
        raise NotImplementedError

    # =========================================================================
    # 第五类：宏观数据
    #   子分组: 利率汇率 / 市场总貌 / 价格指数 / 经济景气 / 货币金融 / 大宗商品 / 汇率 / 通用
    # =========================================================================

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国债收益率曲线数据

        Args:
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - yield_1y: 1年期国债收益率
                - yield_5y: 5年期国债收益率
                - yield_10y: 10年期国债收益率
                - yield_30y: 30年期国债收益率
        """
        raise NotImplementedError

    # -- 价格指数 --

    def get_cpi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取CPI数据"""
        raise NotImplementedError

    def get_ppi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取PPI数据"""
        raise NotImplementedError

    # -- 经济景气 --

    def get_pmi_index(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取PMI指数"""
        raise NotImplementedError

    def get_gdp(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取GDP数据"""
        raise NotImplementedError

    def get_foreign_trade(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取外贸数据"""
        raise NotImplementedError

    # -- 货币金融 --

    def get_m2_supply(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取M2货币供应量数据"""
        raise NotImplementedError

    def get_social_financing(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取社会融资规模数据"""
        raise NotImplementedError

    def get_shibor_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取Shibor利率数据"""
        raise NotImplementedError

    # -- 大宗商品 --

    def get_gold_price(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取黄金价格数据"""
        raise NotImplementedError

    def get_crude_oil(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取原油价格数据"""
        raise NotImplementedError

    def get_commodity_futures_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国内商品期货日线数据（可选实现）"""
        raise NotImplementedError

    def get_index_implied_vol(
        self,
        index: str = "300etf",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取期权隐含波动率指数（QVIX系列，可选实现，默认返回空表）"""
        return pd.DataFrame()

    # -- 汇率 --

    def get_currency_exchange_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取汇率数据"""
        raise NotImplementedError

    # -- 通用 --

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取宏观经济指标数据

        Args:
            indicator_type: 指标类型，如 "shibor", "cpi", "ppi", "pmi"
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列为对应指标值。
        """
        raise NotImplementedError

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取多个宏观经济指标的时间序列"""
        raise NotImplementedError

    # =========================================================================
    # 第六类：资金流向 (3个)
    # =========================================================================

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的资金流向数据

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - net_inflow: 净流入总额
                - small_net_inflow: 小单净流入
                - medium_net_inflow: 中单净流入
                - large_net_inflow: 大单净流入
                - super_large_net_inflow: 超大单净流入
        """
        raise NotImplementedError

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金（沪深股通）的每日净流入数据

        Args:
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - net_inflow: 北向资金净流入额
                - sh_north_net_inflow: 沪股通净流入
                - sz_north_net_inflow: 深股通净流入
                - north_net_inflow: 北向资金合计
                - south_net_inflow: 南向资金合计
        """
        raise NotImplementedError

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金对单只股票的持仓数据

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - hold_shares: 持股数量
                - hold_ratio: 持股比例（占总股本）
                - hold_amount: 持股市值
        """
        raise NotImplementedError

    # =========================================================================
    # 第七类：辅助数据 (4个)
    # =========================================================================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        """获取交易日历

        Args:
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"
            count: 获取最近 count 个交易日，与 start_date/end_date 互斥

        Returns:
            DatetimeIndex，交易日期序列
        """
        raise NotImplementedError

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        """获取单只股票的基本信息

        Args:
            symbol: 股票代码

        Returns:
            Dict，包含以下字段:
                - name: 股票名称
                - industry: 所属行业
                - list_date: 上市日期
                - delist_date: 退市日期（未退市为 None）
                - special_name: 特殊处理名称（如 ST、*ST，正常为 None）
        """
        raise NotImplementedError

    def get_ah_premium(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取AH股溢价数据

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - a_price: A股价格
                - h_price: H股价格
                - exchange_rate: 汇率
                - premium_rate: 溢价率
        """
        raise NotImplementedError

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的融资融券数据

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - margin_balance: 融资余额
                - margin_buy: 融资买入额
                - margin_repay: 融资偿还额
                - short_balance: 融券余量
                - short_sell: 融券卖出量
        """
        raise NotImplementedError

    # =========================================================================
    # 第八类：交易事件 (8个)
    # =========================================================================

    def get_dragon_tiger_list(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的龙虎榜明细数据"""
        raise NotImplementedError

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股龙虎榜统计数据"""
        raise NotImplementedError

    def get_limit_up_pool(
        self,
        date: str,
        pool_type: str = "today",
    ) -> pd.DataFrame:
        """获取指定日期的涨停股池

        Args:
            date: 日期，格式 "YYYY-MM-DD"
            pool_type: 股池类型，可选 "today"(当日涨停)、"yg"(连板)、"bc"(炸板)、"ct"(昨日涨停今表现)、"dtc"(跌停)、"qsg"(强势股)
        """
        raise NotImplementedError

    def get_limit_down_pool(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的跌停股池"""
        raise NotImplementedError

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取涨跌停统计数据"""
        raise NotImplementedError

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股涨跌停历史列表

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame，包含:
                - date: 日期
                - limit_type: 涨停/跌停
                - limit_times: 连板数
        """
        raise NotImplementedError

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股大宗交易数据"""
        raise NotImplementedError

    def get_block_deal_summary(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的大宗交易汇总"""
        raise NotImplementedError

    # =========================================================================
    # 第九类：公司事件 (7个)
    # =========================================================================

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股股权质押数据"""
        raise NotImplementedError

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取限售解禁数据

        Args:
            symbol: 股票代码，为 None 时返回全市场解禁数据
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，列包括:
                - symbol: 股票代码
                - release_date: 解禁日期
                - release_shares: 解禁股数
                - release_ratio: 解禁占总股本比例
                - release_market_value: 解禁市值
        """
        raise NotImplementedError

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股商誉数据"""
        raise NotImplementedError

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股回购数据"""
        raise NotImplementedError

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股业绩预告数据"""
        raise NotImplementedError

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取个股业绩快报数据"""
        raise NotImplementedError

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取机构调研数据"""
        raise NotImplementedError

    # =========================================================================
    # 第十类：板块与概念 (5个)
    # =========================================================================

    def get_concept_list(
        self,
    ) -> pd.DataFrame:
        """获取概念板块列表"""
        raise NotImplementedError

    def get_concept_constituents(
        self,
        concept_code: str,
    ) -> pd.DataFrame:
        """获取概念板块成分股"""
        raise NotImplementedError

    def get_stock_industry(
        self,
        symbol: str,
    ) -> dict:
        """获取个股行业信息"""
        raise NotImplementedError

    def get_name_history(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取股票更名历史"""
        raise NotImplementedError

    def get_st_stocks(
        self,
    ) -> list[str]:
        """获取ST股票列表"""
        raise NotImplementedError

    # =========================================================================
    # 第十一类：基金与可转债 (7个)
    # =========================================================================

    def get_etf_list(
        self,
    ) -> pd.DataFrame:
        """获取ETF列表"""
        raise NotImplementedError

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取ETF历史行情

        Args:
            symbol: ETF代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"
            count: 获取最近 count 个交易日的数据，与 start_date/end_date 互斥
        """
        raise NotImplementedError

    def get_fund_nav(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取基金净值历史"""
        raise NotImplementedError

    def get_convert_bond_list(
        self,
    ) -> pd.DataFrame:
        """获取可转债列表"""
        raise NotImplementedError

    def get_convert_bond_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取可转债历史行情"""
        raise NotImplementedError

    def get_fund_portfolio(
        self,
        fund_code: str,
    ) -> pd.DataFrame:
        """获取基金持仓数据"""
        raise NotImplementedError

    def get_lof_list(
        self,
    ) -> pd.DataFrame:
        """获取LOF基金列表"""
        raise NotImplementedError

    def get_fund_list(self) -> pd.DataFrame:
        """获取全量公募基金列表（含场外基金）

        返回包含以下列：
        - fund_code: 基金代码
        - name: 基金名称
        - fund_type: 基金类型（股票型、混合型、债券型等）
        - management: 基金管理人
        - custodian: 基金托管人
        - issue_date: 发行日期
        - found_date: 成立日期
        - invest_type: 投资类型
        - fetch_date: 获取日期
        """
        raise NotImplementedError("get_fund_list must be implemented by subclass")

    # =========================================================================
    # 第十二类：股东深度 (5个)
    # =========================================================================

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取前十大股东数据"""
        raise NotImplementedError

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取前十大流通股东数据"""
        raise NotImplementedError

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取机构持仓数据"""
        raise NotImplementedError

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取股东增减持数据"""
        raise NotImplementedError

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取股东人数及户均持股数据

        Args:
            symbol: 股票代码
            start_date: 开始日期，格式 "YYYY-MM-DD"
            end_date: 结束日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，index 为 DatetimeIndex，列包括:
                - num_shareholders: 股东人数
                - num_shareholders_change: 股东人数变化比例
                - avg_hold_shares: 户均持股数
        """
        raise NotImplementedError

    # =========================================================================
    # 第十三类：扩展可选数据
    # =========================================================================

    def get_esg_rating(
        self,
        source: str = "sina",
        date: str | None = None,
    ) -> pd.DataFrame:
        """获取ESG评级数据

        Args:
            source: 评级来源，可选 "sina" / "msci" / "rft" / "zd" / "hz"
            date: 保留参数，与 event_live.fetch() 的调用签名对齐；ESG评级为
                  全市场快照，上游接口不支持按日期过滤，此参数不影响返回内容，
                  仅影响调用方（如 event_live._write_to_cache）的本地缓存分区键

        Returns:
            DataFrame 列: symbol, name, esg_score, esg_rating, env_score,
                          social_score, gov_score, source, fetch_date
        """
        return pd.DataFrame()

    def get_stock_hot_rank(self, date: str | None = None) -> pd.DataFrame:
        """获取个股热度排行

        Args:
            date: 日期 (None 表示当日)，与 NewsEventMixin 签名对齐

        Returns:
            DataFrame 列: date, symbol, name, hot_rank, hot_score, change_pct
        """
        msg = "Stock hot rank not supported by this data source"
        raise NotImplementedError(msg)

    def get_stock_comment(
        self,
        symbol: str | None = None,
    ) -> pd.DataFrame:
        """获取千股千评/股票综合评论

        Args:
            symbol: 股票代码，为 None 时返回全市场

        Returns:
            DataFrame 列: symbol, name, rating, score, market_type, overall_rating
        """
        msg = "Stock comment not supported by this data source"
        raise NotImplementedError(msg)

    def get_technical_ranking(
        self,
        ranking_type: str = "cxg",
    ) -> pd.DataFrame:
        """获取技术指标排行

        Args:
            ranking_type: 排行类型
                cxg=创新高, cxd=创新低, lxsz=连续上涨, lxxd=连续下跌,
                cxfl=持续放量, cxsl=持续缩量, xstp=向上突破, xxtp=向下突破,
                ljqs=量价齐升, ljqd=量价齐跌, xzjp=险资举牌

        Returns:
            DataFrame 列: symbol, name, close, change_pct, 以及其他排行相关字段
        """
        msg = "Technical ranking not supported by this data source"
        raise NotImplementedError(msg)

    def get_dividend_plan(
        self,
        symbol: str | None = None,
        year: str | None = None,
    ) -> pd.DataFrame:
        """获取分红配送计划

        Args:
            symbol: 股票代码，为 None 时返回全市场
            year: 分红年度

        Returns:
            DataFrame 列: symbol, name, dividend_plan, cash_dividend,
                          stock_dividend, ex_date, record_date, announce_date
        """
        msg = "Dividend plan not supported by this data source"
        raise NotImplementedError(msg)

    def get_management_holdings(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取高管持股变动

        Args:
            symbol: 股票代码

        Returns:
            DataFrame 列: symbol, name, change_date, shareholder_name,
                          position, change_shares, change_ratio, change_reason
        """
        msg = "Management holdings not supported by this data source"
        raise NotImplementedError(msg)

    def get_share_structure(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取股本结构

        Args:
            symbol: 股票代码

        Returns:
            DataFrame 列: 股本类型、数量、占比等
        """
        msg = "Share structure not supported by this data source"
        raise NotImplementedError(msg)

    def get_new_high_low_stat(self) -> pd.DataFrame:
        """获取创新高新低股票统计

        Returns:
            DataFrame 列: date, new_high_count, new_low_count,
                          break_high_count, break_low_count
        """
        msg = "New high/low stat not supported by this data source"
        raise NotImplementedError(msg)

    def get_below_net_asset_stat(self) -> pd.DataFrame:
        """获取破净股统计

        Returns:
            DataFrame 列: date, symbol, name, close, pb_ratio, change_pct
        """
        msg = "Below net asset stat not supported by this data source"
        raise NotImplementedError(msg)

    def get_peer_comparison(
        self,
        symbol: str,
        comparison_type: str = "growth",
    ) -> pd.DataFrame:
        """获取同行比较数据

        Args:
            symbol: 股票代码
            comparison_type: 比较类型
                growth=成长性对比, valuation=估值对比,
                dupont=杜邦分析对比, scale=规模对比

        Returns:
            DataFrame 列: 根据 comparison_type 不同，返回对应的同行比较指标
        """
        msg = "Peer comparison not supported by this data source"
        raise NotImplementedError(msg)

    def get_market_anomalies(self) -> pd.DataFrame:
        """获取盘口异动数据

        Returns:
            DataFrame 列: symbol, name, time, change_pct, reason, description
        """
        msg = "Market anomalies not supported by this data source"
        raise NotImplementedError(msg)

    # ==================== 基类默认辅助方法 ====================

    def _normalize_symbol(self, symbol: str | None) -> str | None:
        """把任意常见 symbol 形态归一为本源 native 形态（6 位纯数字代码）。

        处理的入参形态（依赖 core.field_mapping.normalize_symbol）：
        - 000001 / 000001.SZ / 000001.XSHE / sz000001 / sh.600000 / 600000.XSHG 等
        - canonical 化后剥交易所后缀，返回 6 位纯数字（akshare/eastmoney/efinance 等
          原生接口要求形态）。

        重写此方法的子类（TushareDataSource/BaoStockDataSource/MootdxDataSource）
        直接做 canonical→native，不依赖此默认实现。
        """
        if symbol is None:
            return None
        # 短路：纯数字 6 位直接返回，避免 normalize_symbol 推断交易所的额外开销
        if symbol.isdigit() and len(symbol) == 6:
            return symbol
        # 已带 .XXXX 后缀但不是 canonical 形态（如 000001.XSHE），先 canonical 化
        # canonical 形态 000001.SZ 走 normalize_symbol 后再剥后缀
        from ..core.field_mapping import normalize_symbol

        try:
            canonical = normalize_symbol(symbol)
        except ValueError:
            # 非已知形态（如指数代码 sh000001 / SZ399001），fallback 到原语义
            if "." in symbol:
                return symbol.split(".", maxsplit=1)[0]
            return symbol
        # canonical 形态 000001.SZ -> 000001
        return canonical.split(".", maxsplit=1)[0]

    def _normalize_date(self, date: str | None) -> str | None:
        """标准化日期格式：YYYY-MM-DD -> YYYYMMDD"""
        if date is None:
            return None
        if hasattr(date, "strftime"):
            return date.strftime("%Y%m%d")
        return tushare_date(date)

    def _set_datetime_index(
        self, df: pd.DataFrame, date_col: str = "date"
    ) -> pd.DataFrame:
        """将指定日期列设为 DatetimeIndex（含 UTC 时区安全处理）"""
        if df is None or df.empty:
            return pd.DataFrame()
        df = df.copy()
        if date_col in df.columns:
            df[date_col] = pd.to_datetime(df[date_col], utc=True).dt.tz_localize(None)
            df = df.set_index(date_col)
        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _to_numeric_cols(self, df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
        """将指定列转换为数值类型"""
        for col in cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df

    def _normalize_df_columns(
        self, df: pd.DataFrame, col_map: dict[str, str]
    ) -> pd.DataFrame:
        """标准化 DataFrame 列名"""
        if df is None or df.empty:
            return pd.DataFrame()
        return df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})

    def _empty_df(self) -> pd.DataFrame:
        return pd.DataFrame()

    def _safe_call(
        self,
        action: str,
        fn,
        *args,
        default_ret=None,
        level: Literal["error", "warning"] = "error",
        **kwargs,
    ):
        """执行 API 调用并用统一方式处理错误。

        注意:
        - API 的 'default' 关键字参数会被 _safe_call 的 default_ret 截获，
          应通过位置参数传递。
        - 后处理逻辑（_set_datetime_index 等）不在此方法内包装，
          调用方需自行处理那些错误（属于代码 bug 而非 API 错误）。
        """
        try:
            result = fn(*args, **kwargs)
            if result is None:
                return default_ret if default_ret is not None else pd.DataFrame()
            if isinstance(result, pd.DataFrame) and result.empty:
                return result
            return result
        except Exception as e:
            log_api_error(action, e, level=level)
            return default_ret if default_ret is not None else pd.DataFrame()

    def is_available(self) -> bool:
        """检查数据源是否可用（子类可覆盖）"""
        return getattr(self, "_available", False)

    def _require_available(self):
        """检查数据源是否可用，不可用则抛出异常"""
        if not self.is_available():
            msg = f"{type(self).__name__} 数据源未初始化。"
            from qdata.core.exceptions import DataSourceUnavailableError

            raise DataSourceUnavailableError(msg)

    def get_supported_markets(self) -> list[str]:
        """获取数据源支持的市场列表

        Returns:
            List[str]，如 ["A"] 表示A股市场，可扩展为 ["A", "HK", "US", "futures"]
        """
        return ["A"]

    def list_series(
        self,
        symbol: str,
        category: str | None = None,
    ) -> list[DataSeriesMeta]:
        """列出指定品种可用的数据序列

        Args:
            symbol: 品种代码
            category: 按类别过滤，为 None 时返回全部

        Returns:
            List[DataSeriesMeta]，每条描述一个数据序列的元信息
        """
        raise NotImplementedError

    def describe_series(self, series_id: str) -> DataSeriesMeta:
        """查询单条数据序列的元信息

        Args:
            series_id: 序列ID，格式如 "stock_daily:000001.XSHE:qfq"

        Returns:
            DataSeriesMeta
        """
        raise NotImplementedError


def supports(source: "AbstractDataSource", method_name: str) -> bool:
    """判断 source 是否真的覆写了 method_name，而非继承基类/Mixin 默认的
    raise NotImplementedError 实现。

    不要用 hasattr(source, method_name) 判断数据源能力——AbstractDataSource
    的方法（不论历史上是否 @abstractmethod）永远定义在类体系上，hasattr
    恒为 True，与具体 adapter 是否真正实现无关（这在 @abstractmethod 移除
    前后都成立，见 docs/plans/data_layer_workplan_20260729.md Phase 1.2）。
    """
    method = getattr(type(source), method_name, None)
    if method is None:
        return False
    base_method = getattr(AbstractDataSource, method_name, None)
    if base_method is None:
        # 不在 AbstractDataSource 契约里的方法（adapter 自带的额外便利方法，
        # 如 list_symbols/invalidate_cache）：hasattr 本身就是正确判断。
        return hasattr(source, method_name)
    return method is not base_method


class DataSourceContext:
    """数据源上下文管理器

    管理每个线程独立的数据源实例。
    - 主线程 set_data_source 时记录全局默认值
    - 子线程首次 get 时自动创建 SessionDataSource（懒加载工厂）
    - 子线程随后可通过 set 切换自己的数据源，互不干扰

    懒加载工厂：
    - 通过 set_session_factory() 设置 factory 函数
    - factory 返回 (base_ds, symbols, end_date) 元组
    - SessionDataSource 由工厂内部自动创建并缓存
    """

    _global_default: AbstractDataSource | None = None
    _global_lock = threading.Lock()
    _local = threading.local()
    _default_session_factory: (
        Callable[[], tuple[AbstractDataSource, list[str], str]] | None
    ) = None

    @classmethod
    def set_data_source(cls, data_source: AbstractDataSource) -> None:
        """设置当前线程的数据源实例。"""
        cls._local._data_source = data_source
        if threading.current_thread() is threading.main_thread():
            with cls._global_lock:
                cls._global_default = data_source

    @classmethod
    def is_initialized(cls) -> bool:
        """检查数据源是否已显式初始化。

        Returns:
            True 如果当前线程已设置数据源或全局默认值已配置
        """
        ds = getattr(cls._local, "_data_source", None)
        if ds is not None:
            return True
        with cls._global_lock:
            return cls._global_default is not None

    @classmethod
    def get_data_source(cls) -> AbstractDataSource:
        """获取当前线程的数据源实例。

        优先级：
        1. 当前线程已设置的数据源
        2. 全局默认值（主线程 set 后被子线程继承）
        3. 懒加载 SessionDataSource（通过 set_session_factory 设置工厂）
        4. 回退 AutoDataSource（无工厂时的兼容路径）
        """
        ds = getattr(cls._local, "_data_source", None)
        if ds is not None:
            return ds
        # 子线程首次访问时使用主线程设置的全局默认源
        with cls._global_lock:
            g_ds = cls._global_default
        if g_ds is not None:
            cls._local._data_source = g_ds
            return cls._local._data_source
        # 懒加载 SessionDataSource（通过工厂自动创建）
        if cls._default_session_factory is not None:
            from .session_cache import SessionDataSource

            base_ds, symbols, end_date = cls._default_session_factory()
            cls._local._data_source = SessionDataSource(
                base_ds, symbols, end_date=end_date
            )
            with cls._global_lock:
                cls._global_default = cls._local._data_source
            return cls._local._data_source
        # 无默认源时自动创建 AutoDataSource（路由多源，支持 merge 模式）
        from .router import AutoDataSource

        cls._local._data_source = AutoDataSource()
        with cls._global_lock:
            cls._global_default = cls._local._data_source
        return cls._local._data_source

    @classmethod
    def set_session_factory(
        cls,
        factory: Callable[[], tuple[AbstractDataSource, list[str], str]] | None,
    ) -> None:
        """设置 SessionDataSource 懒加载工厂。

        factory 应返回 (base_ds, symbols, end_date) 元组，
        SessionDataSource(base_ds, symbols, end_date=date) 由工厂内部创建。

        用法:
            DataSourceContext.set_session_factory(my_factory)

        设置后，首次调用 get_data_source() 且无已设数据源时，
        会通过 factory 自动创建 SessionDataSource 并缓存。
        """
        cls._default_session_factory = factory

    @classmethod
    def reset(cls) -> None:
        if hasattr(cls._local, "_data_source"):
            del cls._local._data_source

    @classmethod
    def create_realtime_source(cls, source: str = "mootdx", **kwargs):
        """创建支持实时行情的数据源实例。

        Args:
            source: 数据源名称（当前仅 "mootdx" 支持）
            **kwargs: 传递给构造函数的参数

        Returns:
            实现了 RealTimeMixin 的数据源实例

        Raises:
            RuntimeError: 数据源不存在或不支持实时行情
        """
        from qdata.core.exceptions import DataSourceUnavailableError

        msg = f"数据源 '{source}' 不存在或不支持实时行情（冷备实时适配器已归档移除）"
        raise DataSourceUnavailableError(msg)

    @classmethod
    @contextmanager
    def temporary_data_source(cls, data_source: AbstractDataSource):
        """临时切换数据源（上下文管理器），退出时自动恢复。

        用法:
            with DataSourceContext.temporary_data_source(my_ds):
                ...  # 此范围内使用 my_ds
        """
        original = getattr(cls._local, "_data_source", None)
        try:
            cls.set_data_source(data_source)
            yield
        finally:
            if original is not None:
                cls.set_data_source(original)
            else:
                cls.reset()


def _default_session_factory_impl() -> tuple[AbstractDataSource, list[str], str]:
    """默认懒加载工厂：使用 commercial symbols + 今日日期."""
    from qdata.data.stock_pools import get_commercial_symbols

    from .router import AutoDataSource

    base_ds = AutoDataSource()
    symbols = get_commercial_symbols()
    end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
    return base_ds, symbols, end_date


# 自动初始化默认工厂
DataSourceContext.set_session_factory(_default_session_factory_impl)
