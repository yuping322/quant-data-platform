"""JoinQuant (聚宽) CLI 数据源实现

通过 JS CLI 调用 JoinQuant Notebook 环境获取数据。
需要先配置 JoinQuant session 才能使用。

使用方法:
    from qdata.data import JoinQuantCLIAdapter
    ds = JoinQuantCLIAdapter()
    df = ds.get_stock_daily("000001.XSHE", count=30)

环境变量:
    ANALYSIS_JOINQUANT_CLI_PATH       # joinquant_data_cli.js 路径
    ANALYSIS_JOINQUANT_SESSION_FILE    # Session 文件路径
    ANALYSIS_JOINQUANT_NOTEBOOK_URL    # Notebook URL (可选)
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


class JoinQuantCLIAdapter(JsCliAdapterMixin, AbstractDataSource):
    """JoinQuant (聚宽) CLI 数据源实现

    通过 JS CLI 调用 JoinQuant Notebook 环境获取数据。
    """

    _CLI_ENV_VAR = "ANALYSIS_JOINQUANT_CLI_PATH"
    _CLI_DEFAULT_SUBDIR = "joinquant"
    _CLI_FILENAME = "joinquant_data_cli.js"

    def __init__(self):
        self._available = self._check_cli_available()
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0

    def _inject_env(self, env: dict) -> None:
        session_file = os.getenv("ANALYSIS_JOINQUANT_SESSION_FILE", "")
        if session_file:
            env["JOINQUANT_SESSION_FILE"] = session_file
        notebook_url = os.getenv("ANALYSIS_JOINQUANT_NOTEBOOK_URL", "")
        if notebook_url:
            env["JOINQUANT_NOTEBOOK_URL"] = notebook_url

    def _build_cmd(self, cli_path: Path, function_name: str, kwargs: dict) -> list[str]:
        return [
            "node",
            str(cli_path),
            "--function",
            function_name,
            "--params",
            json.dumps(kwargs, ensure_ascii=False),
        ]

    def _run_cli(self, function_name: str, kwargs: dict | None = None,
                 timeout: int = 120) -> dict:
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
                logger.error("CLI error: %s", result.stderr)
                return {"error": result.stderr.strip(), "function": function_name}
            output = result.stdout.strip()
            if not output:
                return {"error": "No output from CLI", "function": function_name}
            for line in reversed(output.split("\n")):
                line = line.strip()
                if line.startswith("{") or line.startswith("["):
                    try:
                        return json.loads(line)
                    except json.JSONDecodeError:
                        continue
            return {"error": f"无法解析输出: {output[:500]}", "function": function_name}
        except subprocess.TimeoutExpired:
            return {"error": "执行超时", "function": function_name}
        except FileNotFoundError as e:
            return {"error": str(e), "function": function_name}
        except Exception as e:
            return {"error": str(e), "function": function_name}

    def _parse_result(self, result: dict, index_col: str = "date") -> pd.DataFrame:
        if result.get("error"):
            logger.warning("CLI 调用失败: %s", result["error"])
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
            kwargs = {
                "symbols": symbol,
                "start_date": start_date,
                "end_date": end_date,
                "count": count,
                "adjust": adjust,
            }
            result = self._run_cli("get_stock_daily_batch", kwargs)
            if "error" in result:
                return {s: pd.DataFrame() for s in symbol}
            outputs = {}
            for s in symbol:
                outputs[s] = pd.DataFrame()
            return outputs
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
        kwargs = {"symbol": symbol, "date": date, "freq": freq}
        result = self._run_cli("get_stock_minute", kwargs)
        return self._parse_result(result)

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持集合竞价数据")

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
        kwargs = {"symbol": symbol, "start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_valuation", kwargs)
        return self._parse_result(result)

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        kwargs = {
            "index_symbol": index_symbol,
            "start_date": start_date,
            "end_date": end_date,
            "count": count,
        }

        result = self._run_cli("get_index_valuation", kwargs)
        return self._parse_result(result)

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable = "income",
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol, "table": table, "period": period}
        result = self._run_cli("get_financial", kwargs)
        return self._parse_result(result)

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        kwargs = {
            "symbol": symbol,
            "start_date": start_date,
            "end_date": end_date,
            "count": count,
        }
        result = self._run_cli("get_finance_indicators", kwargs)
        return self._parse_result(result)

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol}
        result = self._run_cli("get_dividend", kwargs)
        return self._parse_result(result)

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
        raise NotImplementedError("JoinQuant 不支持行业指数日线")

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        kwargs = {"level": level}
        result = self._run_cli("get_industry_list", kwargs)
        if "data" in result:
            return result["data"]
        return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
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
        raise NotImplementedError("JoinQuant 不支持国债收益率")

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        kwargs = {"date": date}
        result = self._run_cli("get_market_spot", kwargs)
        return self._parse_result(result)

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol, "start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_money_flow", kwargs)
        return self._parse_result(result)

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持北向资金")

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持北向资金持仓")

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol, "start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_analyst_forecast", kwargs)
        return self._parse_result(result)

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol, "start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_shareholder_data", kwargs)
        return self._parse_result(result)

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持宏观数据")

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
        kwargs = {"symbol": symbol}
        result = self._run_cli("get_stock_info", kwargs)
        if "data" in result:
            return result["data"]
        return {}

    def get_ah_premium(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持AH溢价")

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持融资融券")

    # ═══════════════════════════════════════════════════════
    # 第七类：交易事件
    # ═══════════════════════════════════════════════════════

    def get_dragon_tiger_list(
        self,
        date: str,
    ) -> pd.DataFrame:
        kwargs = {"date": date}
        result = self._run_cli("get_dragon_tiger_list", kwargs)
        return self._parse_result(result)

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持龙虎榜统计")

    def get_limit_up_pool(
        self,
        date: str,
        pool_type: str = "today",
    ) -> pd.DataFrame:
        kwargs = {"date": date}
        result = self._run_cli("get_limit_up_pool", kwargs)
        return self._parse_result(result)

    def get_limit_down_pool(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持跌停池")

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持涨跌停统计")

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持涨跌停历史")

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持大宗交易")

    def get_block_deal_summary(
        self,
        date: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持大宗交易汇总")

    # ═══════════════════════════════════════════════════════
    # 第八类：公司事件
    # ═══════════════════════════════════════════════════════

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持股权质押")

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_restricted_release", kwargs)
        return self._parse_result(result)

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持商誉数据")

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持回购数据")

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持业绩预告")

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持业绩快报")

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持机构调研")

    # ═══════════════════════════════════════════════════════
    # 第九类：板块与概念
    # ═══════════════════════════════════════════════════════

    def get_concept_list(
        self,
    ) -> pd.DataFrame:
        result = self._run_cli("get_concept_list", {})
        return self._parse_result(result)

    def get_concept_constituents(
        self,
        concept_code: str,
    ) -> pd.DataFrame:
        kwargs = {"concept_code": concept_code}
        result = self._run_cli("get_concept_constituents", kwargs)
        return self._parse_result(result)

    def get_stock_industry(
        self,
        symbol: str,
    ) -> dict:
        kwargs = {"symbol": symbol}
        result = self._run_cli("get_stock_industry", kwargs)
        if "data" in result:
            return result["data"]
        return {}

    def get_name_history(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持更名历史")

    def get_st_stocks(
        self,
    ) -> list[str]:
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
        result = self._run_cli("get_etf_list", {})
        return self._parse_result(result)

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol, "start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_etf_hist", kwargs)
        return self._parse_result(result)

    def get_fund_nav(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持基金净值")

    def get_convert_bond_list(
        self,
    ) -> pd.DataFrame:
        result = self._run_cli("get_convert_bond_list", {})
        return self._parse_result(result)

    def get_convert_bond_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        kwargs = {"symbol": symbol, "start_date": start_date, "end_date": end_date}
        result = self._run_cli("get_convert_bond_hist", kwargs)
        return self._parse_result(result)

    def get_fund_portfolio(
        self,
        fund_code: str,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持基金持仓")

    def get_lof_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持LOF列表")

    def get_fund_list(
        self,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持基金列表")

    # ═══════════════════════════════════════════════════════
    # 第十一类：宏观扩展
    # ═══════════════════════════════════════════════════════

    def get_cpi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持CPI")

    def get_ppi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持PPI")

    def get_pmi_index(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持PMI")

    def get_m2_supply(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持M2")

    def get_gdp(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持GDP")

    def get_gold_price(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持黄金价格")

    def get_crude_oil(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持原油价格")

    def get_shibor_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持Shibor")

    def get_social_financing(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持社融")

    def get_foreign_trade(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持外贸数据")

    def get_currency_exchange_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持汇率数据")

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持宏观指标")

    # ═══════════════════════════════════════════════════════
    # 第十二类：股东深度
    # ═══════════════════════════════════════════════════════

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持前十大股东")

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持前十大流通股东")

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持机构持仓")

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("JoinQuant 不支持股东增减持")
