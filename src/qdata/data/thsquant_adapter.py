"""THSQuant (同花顺量化) 数据源实现

通过 JS CLI 调用 THSQuant 回测 API，获取回测期间的数据。

使用方式:
    from qdata.data import THSQuantDataSource
    ds = THSQuantDataSource()

    # 已有回测报告时
    report = ds.get_backtest_report(backtest_id)

    # 新建回测并获取报告
    report = ds.run_strategy(strategy_code, config)

环境变量:
    ANALYSIS_THSQUANT_SESSION_FILE   # Session 文件路径
    ANALYSIS_THSQUANT_EXECUTOR_PATH   # thsquant-api-executor.js 路径
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import time
from pathlib import Path
from typing import Any

import pandas as pd

from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)

logger = logging.getLogger(__name__)

# 默认路径
DEFAULT_EXECUTOR_PATH = os.environ.get(
    "ANALYSIS_THSQUANT_EXECUTOR_PATH",
    os.path.join(os.path.dirname(__file__), "thsquant-api-executor.js"),
)
DEFAULT_SESSION_FILE = os.environ.get(
    "ANALYSIS_THSQUANT_SESSION_FILE",
    os.path.join(os.path.dirname(__file__), ".sessions", "thsquant.json"),
)


def _get_executor_path() -> str:
    return os.environ.get("ANALYSIS_THSQUANT_EXECUTOR_PATH", DEFAULT_EXECUTOR_PATH)


def _get_session_file() -> str:
    return os.environ.get("ANALYSIS_THSQUANT_SESSION_FILE", DEFAULT_SESSION_FILE)


def _run_executor(func_name: str, params: list[Any] | None = None) -> dict:
    """运行 THSQuant API 执行器并返回结果

    Args:
        func_name: API 函数名
        params: 参数列表

    Returns:
        API 返回的字典
    """
    executor_path = _get_executor_path()
    session_file = _get_session_file()

    env = os.environ.copy()
    env["THSQUANT_SESSION_FILE"] = session_file

    cmd = ["node", executor_path, func_name]
    if params:
        if len(params) == 1:
            # 单个参数直接传递
            cmd.append(
                json.dumps(params[0]) if isinstance(params[0], dict) else str(params[0])
            )
        else:
            # 多个参数用 JSON 数组
            cmd.append(json.dumps(params))

    try:
        result = subprocess.run(
            cmd, check=False, capture_output=True, text=True, timeout=60, env=env
        )

        if result.returncode != 0:
            logger.error(f"THSQuant executor error: {result.stderr}")
            return {"error": result.stderr, "success": False}

        output = result.stdout.strip()
        if not output:
            return {"error": "Empty output", "success": False}

        return json.loads(output)

    except subprocess.TimeoutExpired:
        logger.error("THSQuant executor timeout")
        return {"error": "Timeout", "success": False}
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse JSON output: {e}, output: {result.stdout[:500]}")
        return {"error": f"JSON parse error: {e}", "success": False}
    except Exception as e:
        logger.error(f"Failed to run executor: {e}")
        return {"error": str(e), "success": False}


class THSQuantDataSource(AbstractDataSource):
    """THSQuant (同花顺量化) 数据源实现

    通过 JS CLI 调用 THSQuant 回测 API。

    支持的数据：
    - 回测报告数据（每日持仓、交易记录、绩效指标）
    - 策略管理（列表、创建、删除）

    不支持的数据（回测限制）：
    - 历史行情查询（仅回测期间）
    - 财务数据
    - 估值数据
    - 分钟线数据
    """

    def __init__(
        self,
        executor_path: str | None = None,
        session_file: str | None = None,
    ):
        """初始化 THSQuant 数据源

        Args:
            executor_path: thsquant-api-executor.js 路径
            session_file: Session 文件路径
        """
        self._executor_path = executor_path or _get_executor_path()
        self._session_file = session_file or _get_session_file()
        self._probe_ok: bool | None = None
        self._probe_last_time: float = 0.0
        self._probe_ttl: float = 30.0

        # 检查 session 是否有效
        info = self.get_session_info()
        if not info.get("hasCookies"):
            logger.warning("THSQuant session is not available. Please login first.")

    def is_available(self) -> bool:
        """检查 THSQuant 是否可用"""
        try:
            result = subprocess.run(
                ["node", "--version"],
                check=False,
                capture_output=True,
                text=True,
                timeout=5,
            )
            if result.returncode != 0:
                return False
        except Exception:
            return False
        if not Path(self._executor_path).exists():
            return False
        now = time.time()
        if self._probe_ok is not None and (now - self._probe_last_time) < self._probe_ttl:
            return self._probe_ok
        try:
            info = self.get_session_info()
            self._probe_ok = bool(info.get("hasCookies"))
        except Exception:
            self._probe_ok = False
        self._probe_last_time = now
        return self._probe_ok

    def _call_api(self, func_name: str, params: list[Any] | None = None) -> dict:
        """内部调用 API"""
        return _run_executor(func_name, params)

    # ─── 认证 ───────────────────────────────────────────────

    def check_login(self) -> dict:
        """检查登录状态"""
        return self._call_api("checkLogin")

    def get_session_info(self) -> dict:
        """获取 Session 信息"""
        return self._call_api("getSessionInfo")

    # ─── 策略管理 ────────────────────────────────────────────

    def list_strategies(self) -> list[dict]:
        """获取策略列表"""
        result = self._call_api("listStrategies")
        return result.get("strategies", [])

    def get_strategy_info(self, algo_id: str) -> dict:
        """获取策略详情"""
        result = self._call_api("getStrategyInfo", [algo_id])
        return result.get("info", {})

    def create_strategy(
        self, name: str, code: str = "", stock_market: str = "STOCK"
    ) -> dict:
        """创建策略"""
        return self._call_api("createStrategy", [name, code, stock_market])

    def save_strategy(self, algo_id: str, name: str, code: str) -> dict:
        """保存策略"""
        return self._call_api("saveStrategy", [algo_id, name, code])

    def delete_strategy(self, algo_id: str) -> dict:
        """删除策略"""
        return self._call_api("deleteStrategy", [algo_id])

    # ─── 回测运行 ────────────────────────────────────────────

    def run_backtest(
        self,
        algo_id: str,
        begin_date: str = "2023-01-01",
        end_date: str = "2024-12-31",
        capital_base: int = 100000,
        frequency: str = "DAILY",
        benchmark: str = "000300.SH",
    ) -> dict:
        """运行回测"""
        config = {
            "beginDate": begin_date,
            "endDate": end_date,
            "capitalBase": capital_base,
            "frequency": frequency,
            "benchmark": benchmark,
        }
        return self._call_api("runBacktest", [algo_id, config])

    def poll_backtest_status(self, backtest_id: str) -> dict:
        """轮询回测状态"""
        return self._call_api("pollBacktestStatus", [backtest_id])

    def wait_for_backtest(self, backtest_id: str, max_wait_ms: int = 300000) -> dict:
        """等待回测完成"""
        return self._call_api(
            "waitForBacktest", [backtest_id, {"maxWait": max_wait_ms}]
        )

    # ─── 回测结果 ────────────────────────────────────────────

    def get_backtest_report(self, backtest_id: str) -> dict:
        """获取完整回测报告（所有数据）"""
        return self._call_api("getFullReport", [backtest_id])

    def get_backtest_info(self, backtest_id: str) -> dict:
        """获取回测基本信息"""
        result = self._call_api("getBacktestInfo", [backtest_id])
        return result.get("info", {})

    def get_backtest_detail(self, backtest_id: str) -> dict:
        """获取回测详情"""
        result = self._call_api("getBacktestDetail", [backtest_id])
        return result.get("detail", {})

    def get_backtest_performance(self, backtest_id: str) -> dict:
        """获取回测绩效指标"""
        result = self._call_api("getBacktestPerformance", [backtest_id])
        return result.get("performance", {})

    def get_trade_log(self, backtest_id: str) -> list[dict]:
        """获取交易记录"""
        result = self._call_api("getTradeLog", [backtest_id])
        return result.get("trades", [])

    def get_backtest_log(self, backtest_id: str) -> list[dict]:
        """获取回测日志"""
        result = self._call_api("getBacktestLog", [backtest_id])
        return result.get("logs", [])

    def get_daily_position_gains(self, backtest_id: str) -> list[dict]:
        """获取每日持仓和收益"""
        result = self._call_api("getDailyPositionGains", [backtest_id])
        return result.get("dailyGains", [])

    # ─── 数据转换方法（与 AbstractDataSource 兼容）────────────

    def _parse_trade_log(self, trades: list[dict]) -> pd.DataFrame:
        """解析交易记录为 DataFrame"""
        if not trades:
            return pd.DataFrame()

        records = []
        for trade in trades:
            date = trade.get("trade_date", "")
            records.append(
                {
                    "date": date.split(" ")[0] if " " in date else date,
                    "symbol": trade.get("asset_code"),
                    "name": trade.get("stock_name"),
                    "operation": trade.get("operation_type"),
                    "price": trade.get("trade_price"),
                    "amount": trade.get("trade_amount"),
                    "value": trade.get("trade_value"),
                    "commission": trade.get("commissions", 0),
                }
            )

        df = pd.DataFrame(records)
        if not df.empty and "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date")
        return df

    def _parse_daily_gains(self, daily_gains: list[dict]) -> pd.DataFrame:
        """解析每日收益为 DataFrame"""
        if not daily_gains:
            return pd.DataFrame()

        records = []
        for day in daily_gains:
            date = day.get("position_date", "")
            records.append(
                {
                    "date": date.split("T")[0] if "T" in date else date,
                    "total_asset": day.get("total_asset_value"),
                    "cash": day.get("ending_cash"),
                    "pnl": day.get("profit_and_loss"),
                }
            )

        df = pd.DataFrame(records)
        if not df.empty and "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date")
        return df

    # ─── 实现 AbstractDataSource 接口（受限实现）──────────────

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {}
        logger.warning(
            "THSQuant does not support arbitrary historical daily data. Use get_daily_position_gains() for backtest period data."
        )
        return pd.DataFrame()

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        """THSQuant 不支持分钟线数据"""
        return pd.DataFrame()

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """THSQuant 不支持集合竞价数据"""
        return pd.DataFrame()

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {}
        return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持指数估值"""
        return pd.DataFrame()

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        """THSQuant 不支持财务报表"""
        return pd.DataFrame()

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持财务指标"""
        return pd.DataFrame()

    def get_dividend(self, symbol: str) -> pd.DataFrame:
        """THSQuant 不支持分红数据"""
        return pd.DataFrame()

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持指数日线"""
        return pd.DataFrame()

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        """THSQuant 不支持指数成分股"""
        return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持行业指数"""
        return pd.DataFrame()

    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        """THSQuant 不支持行业列表"""
        return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        """THSQuant 不支持行业分类"""
        return pd.DataFrame()

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持国债收益率"""
        return pd.DataFrame()

    def get_market_spot(self, date: str) -> pd.DataFrame:
        """THSQuant 不支持市场快照"""
        return pd.DataFrame()

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持资金流向"""
        return pd.DataFrame()

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持北向资金"""
        return pd.DataFrame()

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持北向持仓"""
        return pd.DataFrame()

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持分析师预测"""
        return pd.DataFrame()

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持股东数据"""
        return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持宏观指标"""
        return pd.DataFrame()

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DatetimeIndex:
        """THSQuant 不支持交易日历"""
        return pd.DatetimeIndex([])

    def get_stock_info(self, symbol: str) -> dict:
        """THSQuant 不支持股票基本信息"""
        return {}

    def get_ah_premium(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 AH 股溢价"""
        return pd.DataFrame()

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持融资融券"""
        return pd.DataFrame()

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        """THSQuant 不支持龙虎榜"""
        return pd.DataFrame()

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持龙虎榜汇总"""
        return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        """THSQuant 不支持涨停股池"""
        return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        """THSQuant 不支持跌停股池"""
        return pd.DataFrame()

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持涨跌停统计"""
        return pd.DataFrame()

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持个股涨跌停历史"""
        return pd.DataFrame()

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持大宗交易"""
        return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        """THSQuant 不支持大宗交易汇总"""
        return pd.DataFrame()

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持股权质押"""
        return pd.DataFrame()

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持限售解禁"""
        return pd.DataFrame()

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持商誉数据"""
        return pd.DataFrame()

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持回购数据"""
        return pd.DataFrame()

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持业绩预告"""
        return pd.DataFrame()

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持业绩快报"""
        return pd.DataFrame()

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持机构调研"""
        return pd.DataFrame()

    def get_concept_list(self) -> pd.DataFrame:
        """THSQuant 不支持概念板块列表"""
        return pd.DataFrame()

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        """THSQuant 不支持概念板块成分股"""
        return pd.DataFrame()

    def get_stock_industry(self, symbol: str) -> dict:
        """THSQuant 不支持个股行业信息"""
        return {}

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        """THSQuant 不支持股票更名历史"""
        return pd.DataFrame()

    def get_st_stocks(self) -> list[str]:
        """THSQuant 不支持 ST 股票列表"""
        return []

    def get_etf_list(self) -> pd.DataFrame:
        """THSQuant 不支持 ETF 列表"""
        return pd.DataFrame()

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 ETF 历史行情"""
        return pd.DataFrame()

    def get_fund_nav(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持基金净值"""
        return pd.DataFrame()

    def get_convert_bond_list(self) -> pd.DataFrame:
        """THSQuant 不支持可转债列表"""
        return pd.DataFrame()

    def get_convert_bond_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持可转债历史行情"""
        return pd.DataFrame()

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        """THSQuant 不支持基金持仓"""
        return pd.DataFrame()

    def get_lof_list(self) -> pd.DataFrame:
        """THSQuant 不支持 LOF 基金列表"""
        return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        """THSQuant 不支持全量公募基金列表"""
        return pd.DataFrame()

    def get_cpi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 CPI 数据"""
        return pd.DataFrame()

    def get_ppi_data(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 PPI 数据"""
        return pd.DataFrame()

    def get_pmi_index(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 PMI 数据"""
        return pd.DataFrame()

    def get_m2_supply(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 M2 货币供应量"""
        return pd.DataFrame()

    def get_gdp(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 GDP 数据"""
        return pd.DataFrame()

    def get_gold_price(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持黄金价格"""
        return pd.DataFrame()

    def get_crude_oil(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持原油价格"""
        return pd.DataFrame()

    def get_shibor_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持 Shibor 利率"""
        return pd.DataFrame()

    def get_social_financing(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持社会融资规模"""
        return pd.DataFrame()

    def get_foreign_trade(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持外贸数据"""
        return pd.DataFrame()

    def get_currency_exchange_rate(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持汇率数据"""
        return pd.DataFrame()

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持宏观指标序列"""
        return pd.DataFrame()

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持前十大股东"""
        return pd.DataFrame()

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持前十大流通股东"""
        return pd.DataFrame()

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持机构持仓"""
        return pd.DataFrame()

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """THSQuant 不支持股东增减持"""
        return pd.DataFrame()
