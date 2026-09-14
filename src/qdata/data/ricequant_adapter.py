"""RiceQuant (米筐) 数据源实现

通过 JS CLI 调用 RiceQuant Notebook 获取数据。
需要先配置 RiceQuant session 才能使用。

使用方式:
    from qdata.data import RiceQuantDataSource
    ds = RiceQuantDataSource()
    df = ds.get_index_components("000300.XSHG")

环境变量:
    ANALYSIS_RICEQUANT_CLI_PATH    # ricequant_data_cli.js 路径
    ANALYSIS_RICEQUANT_NOTEBOOK_URL  # Notebook URL (可选)
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from pathlib import Path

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


class RiceQuantDataSource(JsCliAdapterMixin, AbstractDataSource):
    """RiceQuant (米筐) 数据源实现

    通过 JS CLI 调用 RiceQuant Notebook 环境获取数据。
    """

    _CLI_ENV_VAR = "ANALYSIS_RICEQUANT_CLI_PATH"
    _CLI_DEFAULT_SUBDIR = "ricequant"
    _CLI_FILENAME = "ricequant_data_cli.js"

    def __init__(self):
        self._available = self._check_cli_available()
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0

    def _inject_env(self, env: dict) -> None:
        notebook_url = os.getenv("ANALYSIS_RICEQUANT_NOTEBOOK_URL", "")
        if notebook_url:
            env["RICEQUANT_NOTEBOOK_URL"] = notebook_url

    def _build_cmd(self, cli_path: Path, function_name: str, kwargs: dict) -> list[str]:
        clean_args = {k: v for k, v in kwargs.items() if v is not None}
        return [
            "node",
            str(cli_path),
            function_name,
            json.dumps(clean_args, ensure_ascii=False),
        ]

    def _run_cli(self, function_name: str, kwargs: dict | None = None,
                 timeout: int = 180) -> dict:
        cli_path = self._get_cli_path()
        cmd = self._build_cmd(cli_path, function_name, kwargs or {})
        env = os.environ.copy()
        self._inject_env(env)
        try:
            result = subprocess.run(
                cmd, check=False, capture_output=True, text=True,
                timeout=timeout, env=env,
            )
            if result.returncode != 0:
                logger.error("CLI 执行失败: %s", result.stderr)
                return {"error": result.stderr}
            output = result.stdout.strip()
            if not output:
                return {"error": "无输出"}
            for line in reversed(output.split("\n")):
                line = line.strip()
                if line.startswith("{") or line.startswith("["):
                    try:
                        return json.loads(line)
                    except json.JSONDecodeError:
                        continue
            return {"error": f"无法解析输出: {output[:500]}"}
        except subprocess.TimeoutExpired:
            return {"error": "执行超时"}
        except Exception as e:
            logger.error("CLI 执行异常: %s", e)
            return {"error": str(e)}

    def _parse_result(self, result: dict, index_col: str = "date") -> pd.DataFrame:
        if "error" in result:
            logger.warning("调用失败: %s", result["error"])
            return pd.DataFrame()
        data = result.get("data", [])
        if not data:
            return pd.DataFrame()
        df = pd.DataFrame(data)
        columns = result.get("columns", [])
        if columns and len(columns) == len(df.columns):
            df.columns = columns
        if index_col and index_col in df.columns:
            df[index_col] = pd.to_datetime(df[index_col])
            df = df.set_index(index_col)
        elif "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")
        return df

    def _call(self, function: str, **kwargs) -> dict:
        """调用 CLI"""
        self._require_available()
        return self._run_cli(function, kwargs)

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
        self._require_available()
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
        raise NotImplementedError("RiceQuant 不支持分钟级数据")

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持集合竞价数据")

    # ═══════════════════════════════════════════════════════
    # 第二类：估值数据
    # ═══════════════════════════════════════════════════════

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        self._require_available()
        if isinstance(symbol, list):
            result = {}
            for s in symbol:
                result[s] = self.get_valuation(s, start_date, end_date)
            return result
        kwargs = {"symbol": symbol}
        if start_date:
            kwargs["start_date"] = start_date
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
        raise NotImplementedError("RiceQuant 不直接支持指数估值")

    # ═══════════════════════════════════════════════════════
    # 第三类：财务数据
    # ═══════════════════════════════════════════════════════

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable = "income",
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        self._require_available()
        kwargs = {"symbol": symbol, "table": table, "period": period}
        result = self._run_cli("get_financial", kwargs)
        return self._parse_result(result)

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        kwargs = {"symbol": symbol}
        if start_date:
            kwargs["start_date"] = start_date
        if end_date:
            kwargs["end_date"] = end_date
        result = self._run_cli("get_finance_indicators", kwargs)
        return self._parse_result(result)

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持分红送转数据")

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
        self._require_available()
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
        self._require_available()
        kwargs = {"index_symbol": index_symbol}
        if date:
            kwargs["date"] = date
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
        raise NotImplementedError("RiceQuant 不支持行业指数日线")

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        self._require_available()
        result = self._run_cli("get_industry_list", {"level": level})
        if "data" in result:
            return result["data"]
        return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        self._require_available()
        kwargs = {"symbols": symbols, "level": level}
        result = self._run_cli("get_industry_classification", kwargs)
        return self._parse_result(result)

    # ═══════════════════════════════════════════════════════
    # 第五类：宏观与情绪
    # ═══════════════════════════════════════════════════════

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持国债收益率")

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_market_spot", {"date": date})
        return self._parse_result(result)

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持资金流向")

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持北向资金")

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持北向资金持仓")

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持分析师预测")

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持股东数据")

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持宏观数据")

    # ═══════════════════════════════════════════════════════
    # 第六类：辅助数据
    # ═══════════════════════════════════════════════════════

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        self._require_available()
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
        self._require_available()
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
        raise NotImplementedError("RiceQuant 不支持AH股溢价")

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持融资融券")

    # ═══════════════════════════════════════════════════════
    # 第七类：交易事件
    # ═══════════════════════════════════════════════════════

    def get_dragon_tiger_list(
        self,
        date: str,
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_dragon_tiger_list", {"date": date})
        return self._parse_result(result)

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持龙虎榜统计")

    def get_limit_up_pool(
        self,
        date: str,
        pool_type: str = "today",
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_limit_up_pool", {"date": date})
        return self._parse_result(result)

    def get_limit_down_pool(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持跌停池")

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持涨跌停统计")

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持涨跌停历史")

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持大宗交易")

    def get_block_deal_summary(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持大宗交易汇总")

    # ═══════════════════════════════════════════════════════
    # 第八类：公司事件
    # ═══════════════════════════════════════════════════════

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持股权质押")

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持限售解禁")

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持商誉数据")

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持回购数据")

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持业绩预告")

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持业绩快报")

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持机构调研")

    # ═══════════════════════════════════════════════════════
    # 第九类：板块与概念
    # ═══════════════════════════════════════════════════════

    def get_concept_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_concept_list", {})
        return self._parse_result(result)

    def get_concept_constituents(
        self,
        concept_code: str,
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_concept_constituents", {"concept_code": concept_code})
        return self._parse_result(result)

    def get_stock_industry(
        self,
        symbol: str,
    ) -> dict:
        self._require_available()
        result = self._run_cli("get_stock_industry", {"symbol": symbol})
        if "data" in result:
            return result["data"]
        return {}

    def get_name_history(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持更名历史")

    def get_st_stocks(
        self,
    ) -> list[str]:
        self._require_available()
        result = self._run_cli("get_st_stocks", {})
        if "data" in result:
            return result["data"]
        return []

    # ═══════════════════════════════════════════════════════
    # 第十类：基金与可转债
    # ═══════════════════════════════════════════════════════

    def get_etf_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_etf_list", {})
        return self._parse_result(result)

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
        raise NotImplementedError("RiceQuant 不支持基金净值")

    def get_convert_bond_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        result = self._run_cli("get_convert_bond_list", {})
        return self._parse_result(result)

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
        raise NotImplementedError("RiceQuant 不支持基金持仓")

    def get_lof_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持LOF列表")

    def get_fund_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持基金列表")

    # ═══════════════════════════════════════════════════════
    # 第十一类：宏观扩展
    # ═══════════════════════════════════════════════════════

    def get_cpi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持CPI数据")

    def get_ppi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持PPI数据")

    def get_pmi_index(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持PMI数据")

    def get_m2_supply(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持M2数据")

    def get_gdp(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持GDP数据")

    def get_gold_price(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持黄金价格")

    def get_crude_oil(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持原油价格")

    def get_shibor_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持Shibor利率")

    def get_social_financing(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持社会融资规模")

    def get_foreign_trade(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持外贸数据")

    def get_currency_exchange_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持汇率数据")

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持宏观指标")

    # ═══════════════════════════════════════════════════════
    # 第十二类：股东深度
    # ═══════════════════════════════════════════════════════

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持前十大股东")

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持前十大流通股东")

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持机构持仓")

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("RiceQuant 不支持股东增减持")
