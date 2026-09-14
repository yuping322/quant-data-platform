from __future__ import annotations

#!/usr/bin/env python
"""
BigQuant 数据适配器

通过调用 bigquant_data_cli.js 获取数据，返回 pandas DataFrame。
支持 BigQuant Notebook 环境（通过 Task/TaskRun API）。

使用方式:
    from qdata.data import BigQuantDataSource

    ds = BigQuantDataSource()
    df = ds.get_stock_daily("000001.XSHE", count=30)

环境变量:
    ANALYSIS_BIGQUANT_SESSION_FILE  Session 文件路径 (默认: data/session.json)
    ANALYSIS_BIGQUANT_STUDIO_ID      Studio ID
    ANALYSIS_BIGQUANT_CLI_PATH       bigquant_data_cli.js 路径
"""

import logging
import os

import pandas as pd

from ._js_cli_mixin import JsCliAdapterMixin
from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)

logger = logging.getLogger(__name__)


class BigQuantDataSource(JsCliAdapterMixin, AbstractDataSource):
    """BigQuant 数据源实现（通过 CLI 调用）

    继承自 JsCliAdapterMixin + AbstractDataSource，通过 JS CLI 调用 BigQuant Notebook 环境获取数据。
    """

    _CLI_ENV_VAR = "ANALYSIS_BIGQUANT_CLI_PATH"
    _CLI_DEFAULT_SUBDIR = "bigquant"
    _CLI_FILENAME = "bigquant_data_cli.js"

    def __init__(self):
        self._available = self._check_cli_available()
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0
        self.available_sources: dict = {}

    def _inject_env(self, env: dict) -> None:
        session_file = os.getenv("ANALYSIS_BIGQUANT_SESSION_FILE")
        if session_file:
            env["BIGQUANT_SESSION_FILE"] = session_file

    def _parse_result(self, result: dict, index_col: str = "date") -> pd.DataFrame:
        if result.get("error"):
            if "taskUrl" in result:
                logger.warning(f"任务已创建，请在浏览器打开: {result['taskUrl']}")
            return pd.DataFrame()
        if "data" not in result:
            return pd.DataFrame()
        data = result["data"]
        if isinstance(data, list) and len(data) > 0:
            df = pd.DataFrame(data)
            columns = result.get("columns", [])
            if columns and len(columns) == len(df.columns):
                df.columns = columns
            if index_col and index_col in df.columns:
                df[index_col] = pd.to_datetime(df[index_col], errors="coerce")
                df = df.set_index(index_col)
            return df
        if isinstance(data, dict):
            return pd.DataFrame([data])
        return pd.DataFrame()

    def _call(self, function: str, **kwargs) -> dict:
        """调用 CLI 并返回结果"""
        self._require_available()
        result = self._run_cli(function, kwargs)
        if "error" in result:
            logger.warning("%s 调用失败: %s", function, result["error"])
        return result

    # ═══════════════════════════════════════════════════════
    # 第一类：行情数据
    # ═══════════════════════════════════════════════════════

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
            return result
        kwargs = {"symbol": symbol, "adjust": adjust}
        if count:
            kwargs["count"] = count
        else:
            if start_date:
                kwargs["start_date"] = start_date
            if end_date:
                kwargs["end_date"] = end_date
        result = self._run_cli("get_stock_daily", kwargs)
        return self._parse_result(result)

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持分钟级数据")

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持集合竞价数据")

    # ═══════════════════════════════════════════════════════
    # 第二类：估值数据
    # ═══════════════════════════════════════════════════════

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            result = {}
            for s in symbol:
                result[s] = self.get_valuation(s, start_date, end_date)
            return result
        kwargs = {"symbol": symbol}
        if end_date:
            kwargs["end_date"] = end_date
        result = self._run_cli("get_valuation", kwargs)
        return self._parse_result(result)

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"index_symbol": index_symbol}
        if end_date:
            kwargs["end_date"] = end_date
        result = self._run_cli("get_index_valuation", kwargs)
        return self._parse_result(result)

    # ═══════════════════════════════════════════════════════
    # 第三类：财务数据
    # ═══════════════════════════════════════════════════════

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable = "income",
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持财务报表查询")

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持财务指标查询")

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持分红送转数据")

    # ═══════════════════════════════════════════════════════
    # 第四类：指数与行业
    # ═══════════════════════════════════════════════════════

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol}
        if count:
            kwargs["count"] = count
        else:
            if start_date:
                kwargs["start_date"] = start_date
            if end_date:
                kwargs["end_date"] = end_date
        result = self._run_cli("get_index_daily", kwargs)
        return self._parse_result(result)

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        kwargs = {"index_symbol": index_symbol, "date": date}
        result = self._run_cli("get_index_components", kwargs)
        if "data" in result:
            return result["data"]
        return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持行业指数日线")

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        result = self._run_cli("get_industry_list", {"level": level})
        if "data" in result:
            return result["data"]
        return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持行业分类")

    # ═══════════════════════════════════════════════════════
    # 第五类：宏观与情绪
    # ═══════════════════════════════════════════════════════

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持国债收益率")

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        result = self._run_cli("get_market_spot", {"date": date})
        return self._parse_result(result)

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持资金流向")

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持北向资金")

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持北向资金持仓")

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持分析师预测")

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持股东数据")

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持宏观数据")

    # ═══════════════════════════════════════════════════════
    # 第六类：辅助数据
    # ═══════════════════════════════════════════════════════

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        kwargs = {}
        if start_date:
            kwargs["start_date"] = start_date
        if end_date:
            kwargs["end_date"] = end_date
        if count:
            kwargs["count"] = count
        result = self._run_cli("get_trading_calendar", kwargs)
        if "data" in result:
            dates = [pd.Timestamp(d) for d in result["data"]]
            return pd.DatetimeIndex(sorted(dates))
        return pd.DatetimeIndex([])

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        result = self._run_cli("get_stock_info", {"symbol": symbol})
        if "data" in result:
            return result["data"]
        return {}

    def get_ah_premium(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持AH溢价")

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持融资融券")

    # ═══════════════════════════════════════════════════════
    # 第七类：交易事件
    # ═══════════════════════════════════════════════════════

    def get_dragon_tiger_list(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持龙虎榜")

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持龙虎榜")

    def get_limit_up_pool(
        self,
        date: str,
        pool_type: str = "today",
    ) -> pd.DataFrame:
        result = self._run_cli("get_limit_up_pool", {"date": date})
        return self._parse_result(result)

    def get_limit_down_pool(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持跌停池")

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持涨跌停统计")

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持涨跌停历史")

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持大宗交易")

    def get_block_deal_summary(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持大宗交易汇总")

    # ═══════════════════════════════════════════════════════
    # 第八类：公司事件
    # ═══════════════════════════════════════════════════════

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持股权质押")

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持限售解禁")

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持商誉数据")

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持回购数据")

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持业绩预告")

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持业绩快报")

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持机构调研")

    # ═══════════════════════════════════════════════════════
    # 第九类：板块与概念
    # ═══════════════════════════════════════════════════════

    def get_concept_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持概念板块")

    def get_concept_constituents(
        self,
        concept_code: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持概念板块")

    def get_stock_industry(
        self,
        symbol: str,
    ) -> dict:
        raise NotImplementedError("BigQuant 不支持个股行业")

    def get_name_history(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持更名历史")

    def get_st_stocks(
        self,
    ) -> list[str]:
        raise NotImplementedError("BigQuant 不支持ST股票列表")

    # ═══════════════════════════════════════════════════════
    # 第十类：基金与可转债
    # ═══════════════════════════════════════════════════════

    def get_etf_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持ETF列表")

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        return self.get_index_daily(symbol, start_date, end_date)

    def get_fund_nav(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持基金净值")

    def get_convert_bond_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持可转债列表")

    def get_convert_bond_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return self.get_stock_daily(symbol, start_date, end_date)

    def get_fund_portfolio(
        self,
        fund_code: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持基金持仓")

    def get_lof_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持LOF列表")

    def get_fund_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持基金列表")

    # ═══════════════════════════════════════════════════════
    # 第十一类：宏观扩展
    # ═══════════════════════════════════════════════════════

    def get_cpi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持CPI")

    def get_ppi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持PPI")

    def get_pmi_index(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持PMI")

    def get_m2_supply(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持M2")

    def get_gdp(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持GDP")

    def get_gold_price(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持黄金价格")

    def get_crude_oil(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持原油价格")

    def get_shibor_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持Shibor")

    def get_social_financing(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持社融")

    def get_foreign_trade(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持外贸数据")

    def get_currency_exchange_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持汇率数据")

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持宏观指标")

    # ═══════════════════════════════════════════════════════
    # 第十二类：股东深度
    # ═══════════════════════════════════════════════════════

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持前十大股东")

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持前十大流通股东")

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持机构持仓")

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BigQuant 不支持股东增减持")
