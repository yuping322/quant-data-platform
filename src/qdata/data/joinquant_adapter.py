"""JoinQuant (聚宽) 数据源实现

基于 JoinQuant 数据接口的数据源适配器。
支持本地 jqdatasdk 和平台 jqdata 两种模式。

使用方法:
    # 本地模式 (需要安装 jqdatasdk 并登录)
    from qdata.data import JoinQuantDataSource
    ds = JoinQuantDataSource()
    df = ds.get_stock_daily("000001.SZ", start_date="2024-01-01", end_date="2024-01-31")

    # 平台模式 (在聚宽 Notebook/回测中直接使用)
    ds = JoinQuantDataSource()  # 自动检测平台环境

环境变量:
    ANALYSIS_DEFAULT_DATA_SOURCE=joinquant  # 设为默认数据源
    ANALYSIS_JOINQUANT_USERNAME=xxx         # 本地模式账号
    ANALYSIS_JOINQUANT_PASSWORD=xxx         # 本地模式密码
"""

from __future__ import annotations

import logging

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

# ── 检测 JoinQuant 环境 ──────────────────────────────────
try:
    import jqdatasdk as _jq_sdk

    _HAS_JQDATASDK = True
except ImportError:
    _HAS_JQDATASDK = False

try:
    import jqdata
    from jqdata import finance, query
    from jqdata import indicator as jq_indicator

    _HAS_JQDATA = True
except ImportError:
    _HAS_JQDATA = False


class JoinQuantDataSource(AbstractDataSource):
    """JoinQuant (聚宽) 数据源实现

    自动检测运行环境：
    - 如果在聚宽平台运行（jqdata 可用），直接使用平台 API
    - 如果在本地运行（jqdatasdk 可用），自动登录后使用

    支持的数据：
    - 行情数据：日线、分钟线（完整）
    - 估值数据：PE/PB/PS/PCF/市值（完整）
    - 财务数据：三大报表、财务指标（完整）
    - 指数数据：指数行情、成分股（完整）
    - 行业数据：行业分类（完整）
    - 交易数据：资金流向、融资融券、龙虎榜（完整）
    - 公司事件：分红送转、限售解禁、股权质押、业绩预告等（完整）
    - 基金数据：ETF/LOF/可转债列表和行情（完整）

    不支持的数据（JoinQuant API 限制）：
    - 集合竞价数据
    - 指数估值数据
    - 北向资金数据
    - 国债收益率等宏观数据
    - AH股溢价
    - 更名历史
    - 部分深度股东数据（前十大股东详细列表）
    """

    def __init__(
        self,
        username: str | None = None,
        password: str | None = None,
    ):
        """初始化适配器

        Args:
            username: 聚宽账号（本地模式需要，也可通过环境变量设置）
            password: 聚宽密码（本地模式需要）
        """
        from ..core.config import get_env

        self._available = _HAS_JQDATASDK or _HAS_JQDATA
        self._mode = (
            "platform" if _HAS_JQDATA else ("local" if _HAS_JQDATASDK else "none")
        )

        if self._mode == "local":
            # 本地模式：需要登录
            uname = username or get_env("JOINQUANT_USERNAME", "")
            pwd = password or get_env("JOINQUANT_PASSWORD", "")
            if uname and pwd:
                try:
                    _jq_sdk.auth(uname, pwd)
                    logger.info("JoinQuant 本地登录成功: %s", uname)
                except Exception as e:
                    logger.error("JoinQuant 本地登录失败: %s", e)
                    self._available = False
            else:
                logger.warning(
                    "JoinQuant 本地模式需要账号密码。"
                    "请设置环境变量 ANALYSIS_JOINQUANT_USERNAME 和 ANALYSIS_JOINQUANT_PASSWORD"
                )
                self._available = False

        if self._available:
            logger.info("JoinQuant 数据源初始化成功，模式: %s", self._mode)
        else:
            logger.warning(
                "JoinQuant 不可用。请安装 jqdatasdk: pip install jqdatasdk "
                "或在聚宽平台运行。"
            )

    # ── 内部辅助方法 ──────────────────────────────────────

    def is_available(self) -> bool:
        return self._available

    def _require_available(self):
        if not self._available:
            raise RuntimeError(
                "JoinQuant 数据源未初始化。请安装 jqdatasdk 并配置账号，"
                "或在聚宽平台运行。"
            )

    def _call_jq(self, func_name: str, *args, **kwargs):
        """调用 JoinQuant API，自动处理本地/平台模式差异"""
        if self._mode == "local":
            func = getattr(_jq_sdk, func_name)
        else:
            func = getattr(jqdata, func_name, None)
            if func is None:
                # Fallback to globals if not in jqdata module (unlikely for platform APIs)
                func = globals().get(func_name)
            if func is None:
                raise AttributeError(f"JoinQuant API 不可用: {func_name}")
        return func(*args, **kwargs)

    @staticmethod
    def _to_jq_symbol(symbol: str) -> str:
        """转换为聚宽格式的股票代码

        聚宽格式: 000001.XSHE (深圳), 600000.XSHG (上海), 835305.BJSE (北交)
        """
        if "." not in symbol:
            # 纯数字代码，统一委托 market_prefix SSoT（920xxx->BJSE, 900/6/5->XSHG, 0/1/2/3->XSHE）
            from qdata.core.market_rules import market_prefix

            prefix = market_prefix(symbol)
            if prefix == "sh":
                return f"{symbol}.XSHG"
            if prefix == "bj":
                return f"{symbol}.BJSE"
            return f"{symbol}.XSHE"

        # 带后缀的格式转换
        upper = symbol.upper()
        if upper.endswith(".SZ"):
            return symbol[:-3] + ".XSHE"
        if upper.endswith(".SH"):
            return symbol[:-3] + ".XSHG"
        if upper.endswith(".BJ"):
            return symbol[:-3] + ".BJSE"
        return symbol  # 已经是 XSHE/XSHG/BJSE 格式

    @staticmethod
    def _from_jq_symbol(jq_symbol: str) -> str:
        """从聚宽格式转回标准格式"""
        upper = jq_symbol.upper()
        if upper.endswith(".XSHE"):
            return jq_symbol[:-5] + ".SZ"
        if upper.endswith(".XSHG"):
            return jq_symbol[:-5] + ".SH"
        if upper.endswith(".BJSE"):
            return jq_symbol[:-5] + ".BJ"
        return jq_symbol

    def _to_jq_symbols(self, symbols: list[str]) -> list[str]:
        return [self._to_jq_symbol(s) for s in symbols]

    def _from_jq_symbols(self, jq_symbols: list[str]) -> list[str]:
        return [self._from_jq_symbol(s) for s in jq_symbols]

    @staticmethod
    def _jq_adjust(adjust: AdjustType) -> str:
        return {"qfq": "pre", "hfq": "post", "none": "none"}.get(adjust, "pre")

    @staticmethod
    def _jq_freq(freq: MinuteFreq) -> str:
        return {
            "1min": "1m",
            "5min": "5m",
            "15min": "15m",
            "30min": "30m",
            "60min": "60m",
        }.get(freq, "5m")

    @staticmethod
    def _set_dt_index(df: pd.DataFrame, col: str = "date") -> pd.DataFrame:
        """设置 DatetimeIndex"""
        if df is None or df.empty:
            return pd.DataFrame()
        df = df.copy()
        if col in df.columns:
            df[col] = pd.to_datetime(df[col])
            df = df.set_index(col)
        df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    def _get_q_module(self):
        """获取 query 模块（本地/平台兼容）"""
        if self._mode == "local":
            return _jq_sdk.query, _jq_sdk.finance, _jq_sdk.indicator
        return query, finance, jq_indicator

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
    ):
        self._require_available()
        if isinstance(symbol, list):
            jq_syms = self._to_jq_symbols(symbol)
            try:
                df = self._call_jq(
                    "get_price",
                    jq_syms,
                    start_date=start_date,
                    end_date=end_date,
                    frequency="daily",
                    fields=["open", "high", "low", "close", "volume", "money"],
                    skip_paused=True,
                    fq=self._jq_adjust(adjust),
                    count=count,
                )
                if df is None or df.empty:
                    return {s: pd.DataFrame() for s in symbol}
                df = df.rename(columns={"money": "amount"})
                result = {}
                for i, sym in enumerate(symbol):
                    try:
                        result[sym] = df.xs(jq_syms[i], level="code")
                        result[sym].index.name = "date"
                    except KeyError:
                        result[sym] = pd.DataFrame()
                return result
            except Exception as e:
                logger.error("get_stock_daily_batch failed: %s", e)
                return {s: pd.DataFrame() for s in symbol}
        else:
            try:
                jq_sym = self._to_jq_symbol(symbol)
                df = self._call_jq(
                    "get_price",
                    jq_sym,
                    start_date=start_date,
                    end_date=end_date,
                    frequency="daily",
                    fields=["open", "high", "low", "close", "volume", "money"],
                    skip_paused=True,
                    fq=self._jq_adjust(adjust),
                    count=count,
                )
                if df is None or df.empty:
                    return pd.DataFrame()
                df = df.rename(columns={"money": "amount"})
                try:
                    tdf = self._call_jq(
                        "get_valuation",
                        jq_sym,
                        start_date=start_date,
                        end_date=end_date,
                        fields=["turnover_ratio"],
                        count=count,
                    )
                    if tdf is not None and not tdf.empty:
                        df["turnover_rate"] = tdf["turnover_ratio"] / 100.0
                except Exception:
                    pass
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
        self._require_available()
        try:
            df = self._call_jq(
                "get_price",
                self._to_jq_symbol(symbol),
                start_date=date,
                end_date=date,
                frequency=self._jq_freq(freq),
                fields=["open", "high", "low", "close", "volume", "money"],
                skip_paused=True,
                fq="pre",
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df.rename(columns={"money": "amount"})
        except Exception as e:
            logger.error("get_stock_minute failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持集合竞价数据: %s %s", symbol, date)
        return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第二类：估值数据
    # ═══════════════════════════════════════════════════════

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ):
        self._require_available()
        if isinstance(symbol, list):
            jq_syms = self._to_jq_symbols(symbol)
            try:
                df = self._call_jq(
                    "get_valuation",
                    jq_syms,
                    start_date=start_date,
                    end_date=end_date,
                    fields=[
                        "pe_ratio",
                        "pb_ratio",
                        "ps_ratio",
                        "pcf_ratio",
                        "market_cap",
                        "circulating_market_cap",
                    ],
                )
                if df is None or df.empty:
                    return {s: pd.DataFrame() for s in symbol}
                result = {}
                for i, sym in enumerate(symbol):
                    try:
                        result[sym] = df.xs(jq_syms[i], level="code")
                        result[sym].index.name = "date"
                    except KeyError:
                        result[sym] = pd.DataFrame()
                return result
            except Exception as e:
                logger.error("get_valuation_batch failed: %s", e)
                return {s: pd.DataFrame() for s in symbol}
        else:
            try:
                df = self._call_jq(
                    "get_valuation",
                    self._to_jq_symbol(symbol),
                    start_date=start_date,
                    end_date=end_date,
                    fields=[
                        "pe_ratio",
                        "pb_ratio",
                        "ps_ratio",
                        "pcf_ratio",
                        "market_cap",
                        "circulating_market_cap",
                    ],
                )
                return df if df is not None and not df.empty else pd.DataFrame()
            except Exception as e:
                logger.error("get_valuation failed for %s: %s", symbol, e)
                return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不直接支持指数估值: %s", index_symbol)
        return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第三类：财务数据
    # ═══════════════════════════════════════════════════════

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            q, finance_mod, _ = self._get_q_module()
            jq_sym = self._to_jq_symbol(symbol)
            stmt_map = {
                "income": finance_mod.STK_INCOME_STATEMENT,
                "balance": finance_mod.STK_BALANCE_SHEET,
                "cashflow": finance_mod.STK_CASHFLOW_STATEMENT,
            }
            stmt = stmt_map.get(table)
            if stmt is None:
                raise ValueError(f"Unknown table: {table}")
            df = self._call_jq("get_fundamentals", q(stmt).filter(stmt.code == jq_sym))
            if df is None or df.empty:
                return pd.DataFrame()
            # 设置日期索引
            date_col = "statDate" if "statDate" in df.columns else "report_date"
            if date_col in df.columns:
                df = self._set_dt_index(df, date_col)
            # 周期过滤
            if period == "annual":
                df = df[df.index.month == 12]
            elif period == "ttm":
                df = df.tail(4)
            return df
        except Exception as e:
            logger.error("get_financial failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            q, _, indicator_mod = self._get_q_module()
            jq_sym = self._to_jq_symbol(symbol)
            df = self._call_jq(
                "get_fundamentals",
                q(indicator_mod).filter(indicator_mod.code == jq_sym),
            )
            if df is None or df.empty:
                return pd.DataFrame()
            # 列名标准化
            col_map = {
                "roe": "roe",
                "roa": "roa",
                "gross_profit_margin": "gross_profit_margin",
                "net_profit_margin": "net_profit_margin",
                "debt_to_asset": "debt_to_asset",
                "current_ratio": "current_ratio",
                "quick_ratio": "quick_ratio",
                "asset_turnover": "asset_turnover",
                "inventory_turnover": "inventory_turnover",
                "receivables_turnover": "receivables_turnover",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            # 日期索引
            date_col = "day" if "day" in df.columns else "statDate"
            df = self._set_dt_index(df, date_col)
            # 日期过滤
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            # 百分比转小数
            for col in [
                "roe",
                "roa",
                "gross_profit_margin",
                "net_profit_margin",
                "debt_to_asset",
            ]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce") / 100.0
            return df
        except Exception as e:
            logger.error("get_finance_indicators failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_dividends", self._to_jq_symbol(symbol))
            if df is None or df.empty:
                return pd.DataFrame()
            col_map = {
                "dividend_cash": "cash_dividend",
                "dividend_stock": "stock_dividend",
                "transfer_stock": "stock_split",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "ex_date" in df.columns and "date" not in df.columns:
                df["date"] = df["ex_date"]
            if "date" in df.columns:
                df = self._set_dt_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_dividend failed for %s: %s", symbol, e)
            return pd.DataFrame()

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
        try:
            df = self._call_jq(
                "get_price",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
                frequency="daily",
                fields=["open", "high", "low", "close", "volume", "money"],
                count=count,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df.rename(columns={"money": "amount"})
        except Exception as e:
            logger.error("get_index_daily failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        self._require_available()
        try:
            stocks = self._call_jq(
                "get_index_stocks", self._to_jq_symbol(index_symbol), date=date
            )
            return self._from_jq_symbols(stocks) if stocks else []
        except Exception as e:
            logger.error("get_index_components failed for %s: %s", index_symbol, e)
            return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持行业指数行情: %s", industry_name)
        return pd.DataFrame()

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        self._require_available()
        try:
            df = self._call_jq("get_industries", name=level)
            if df is not None and not df.empty:
                return df["name"].dropna().unique().tolist()
            return []
        except Exception as e:
            logger.error("get_industry_list failed: %s", e)
            return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            jq_syms = self._to_jq_symbols(symbols)
            industries = self._call_jq("get_industry", jq_syms)
            rows = []
            for i, sym in enumerate(symbols):
                info = industries.get(jq_syms[i], {}).get(level, {})
                rows.append(
                    {
                        "symbol": sym,
                        "industry": info.get("industry_name"),
                        "industry_code": info.get("industry_code"),
                    }
                )
            return pd.DataFrame(rows)
        except Exception as e:
            logger.error("get_industry_classification failed: %s", e)
            return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第五类：宏观与情绪
    # ═══════════════════════════════════════════════════════

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持国债收益率数据")
        return pd.DataFrame()

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            stocks_df = self._call_jq("get_all_securities", types=["stock"], date=date)
            if stocks_df is None or stocks_df.empty:
                return pd.DataFrame()
            stocks = stocks_df.index.tolist()
            # 分批获取避免超过 API 限制
            batch_size = 300
            all_price, all_val = [], []
            for i in range(0, len(stocks), batch_size):
                batch = stocks[i : i + batch_size]
                try:
                    p = self._call_jq(
                        "get_price",
                        batch,
                        start_date=date,
                        end_date=date,
                        frequency="daily",
                        fields=["close", "volume", "money", "high", "low", "open"],
                    )
                    if p is not None and not p.empty:
                        all_price.append(p)
                except Exception:
                    pass
                try:
                    v = self._call_jq(
                        "get_valuation",
                        batch,
                        start_date=date,
                        end_date=date,
                        fields=[
                            "market_cap",
                            "circulating_market_cap",
                            "pe_ratio",
                            "pb_ratio",
                            "turnover_ratio",
                        ],
                    )
                    if v is not None and not v.empty:
                        all_val.append(v)
                except Exception:
                    pass

            price_df = pd.concat(all_price) if all_price else pd.DataFrame()
            val_df = pd.concat(all_val) if all_val else pd.DataFrame()

            rows = []
            for jq_sym in stocks:
                try:
                    row = {
                        "symbol": self._from_jq_symbol(jq_sym),
                        "name": stocks_df.loc[jq_sym, "display_name"],
                    }
                    if not price_df.empty:
                        try:
                            p = price_df.xs(jq_sym, level="code")
                            if not p.empty:
                                row.update(
                                    {
                                        "open": p["open"].iloc[0],
                                        "high": p["high"].iloc[0],
                                        "low": p["low"].iloc[0],
                                        "close": p["close"].iloc[0],
                                        "volume": p["volume"].iloc[0],
                                        "amount": p["money"].iloc[0],
                                    }
                                )
                        except KeyError:
                            pass
                    if not val_df.empty:
                        try:
                            v = val_df.xs(jq_sym, level="code")
                            if not v.empty:
                                row["market_cap"] = v["market_cap"].iloc[0]
                                row["pe_ratio"] = v["pe_ratio"].iloc[0]
                                row["pb_ratio"] = v["pb_ratio"].iloc[0]
                                row["turnover_rate"] = v.get(
                                    "turnover_ratio", pd.Series([None])
                                ).iloc[0]
                        except KeyError:
                            pass
                    rows.append(row)
                except Exception:
                    continue
            df = pd.DataFrame(rows)
            return (
                df.set_index("symbol")
                if not df.empty and "symbol" in df.columns
                else df
            )
        except Exception as e:
            logger.error("get_market_spot failed: %s", e)
            return pd.DataFrame()

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_money_flow",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
                fields=[
                    "net_amount_main",
                    "net_amount_xl",
                    "net_amount_l",
                    "net_amount_m",
                    "net_amount_s",
                ],
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df.rename(
                columns={
                    "net_amount_main": "net_inflow",
                    "net_amount_xl": "net_inflow_super",
                    "net_amount_l": "net_inflow_large",
                    "net_amount_m": "net_inflow_medium",
                    "net_amount_s": "net_inflow_small",
                }
            )
        except Exception as e:
            logger.error("get_money_flow failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持北向资金数据")
        return pd.DataFrame()

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持北向资金持仓: %s", symbol)
        return pd.DataFrame()

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_consensus_predict",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df.rename(
                columns={
                    "predict_year": "year",
                    "inst_num": "num_analysts",
                    "eps_avg": "eps_mean",
                    "eps_min": "eps_min",
                    "eps_max": "eps_max",
                }
            )
        except Exception as e:
            logger.error("get_analyst_forecast failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_num_shareholders",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "share_holders": "num_shareholders",
                    "avg_holdings": "avg_hold_shares",
                }
            )
            if "num_shareholders" in df.columns:
                df["num_shareholders_change"] = df["num_shareholders"].pct_change()
            return df
        except Exception as e:
            logger.error("get_shareholder_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 宏观数据支持有限: %s", indicator_type)
        return pd.DataFrame()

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
        try:
            # 如果指定了count，从end_date往前推count个交易日
            if count is not None and start_date is None:
                days = self._call_jq(
                    "get_trade_days", end_date=end_date, count=count
                )
            else:
                days = self._call_jq(
                    "get_trade_days", start_date=start_date, end_date=end_date
                )
            return pd.DatetimeIndex(days) if days is not None else pd.DatetimeIndex([])
        except Exception as e:
            logger.error("get_trading_calendar failed: %s", e)
            return pd.DatetimeIndex([])

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        self._require_available()
        try:
            info = self._call_jq("get_security_info", self._to_jq_symbol(symbol))
            if info is None:
                return {}
            return {
                "name": getattr(info, "display_name", None),
                "industry": None,
                "list_date": getattr(info, "start_date", None),
                "delist_date": getattr(info, "end_date", None),
                "special_name": None,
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
        logger.warning("JoinQuant 不支持AH股溢价: %s", symbol)
        return pd.DataFrame()

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_mtss",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
                fields=[
                    "fin_value",
                    "fin_buy_value",
                    "fin_refund_value",
                    "sec_value",
                    "sec_sell_value",
                ],
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df.rename(
                columns={
                    "fin_value": "margin_balance",
                    "fin_buy_value": "margin_buy",
                    "fin_refund_value": "margin_repay",
                    "sec_value": "short_balance",
                    "sec_sell_value": "short_sell",
                }
            )
        except Exception as e:
            logger.error("get_margin_trading failed for %s: %s", symbol, e)
            return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第七类：交易事件
    # ═══════════════════════════════════════════════════════

    def get_dragon_tiger_list(
        self,
        date: str,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_billboard_list", start_date=date, end_date=date)
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_dragon_tiger_list failed for %s: %s", date, e)
            return pd.DataFrame()

    def get_dragon_tiger_summary(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_billboard_list",
                stock_list=[self._to_jq_symbol(symbol)],
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_dragon_tiger_summary failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_limit_up_pool(
        self,
        date: str,
        pool_type: str = "today",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            stocks = self._call_jq("get_all_securities", types=["stock"], date=date)
            if stocks is None or stocks.empty:
                return pd.DataFrame()
            stock_list = stocks.index.tolist()[:500]  # 限制数量避免超时
            df = self._call_jq(
                "get_price",
                stock_list,
                start_date=date,
                end_date=date,
                frequency="daily",
                fields=["close", "high_limit"],
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df[df["close"] >= df["high_limit"] * 0.999]
        except Exception as e:
            logger.error("get_limit_up_pool failed for %s: %s", date, e)
            return pd.DataFrame()

    def get_limit_down_pool(
        self,
        date: str,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            stocks = self._call_jq("get_all_securities", types=["stock"], date=date)
            if stocks is None or stocks.empty:
                return pd.DataFrame()
            stock_list = stocks.index.tolist()[:500]
            df = self._call_jq(
                "get_price",
                stock_list,
                start_date=date,
                end_date=date,
                frequency="daily",
                fields=["close", "low_limit"],
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df[df["close"] <= df["low_limit"] * 1.001]
        except Exception as e:
            logger.error("get_limit_down_pool failed for %s: %s", date, e)
            return pd.DataFrame()

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            days = self._call_jq(
                "get_trade_days", start_date=start_date, end_date=end_date
            )
            if not days:
                return pd.DataFrame()
            results = []
            for d in days:
                d_str = d.strftime("%Y-%m-%d")
                try:
                    up = len(self.get_limit_up_pool(d_str))
                    down = len(self.get_limit_down_pool(d_str))
                    results.append(
                        {"date": d, "limit_up_count": up, "limit_down_count": down}
                    )
                except Exception:
                    continue
            df = pd.DataFrame(results)
            return df.set_index("date") if not df.empty else df
        except Exception as e:
            logger.error("get_limit_stats failed: %s", e)
            return pd.DataFrame()

    def get_limit_list(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_price",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
                frequency="daily",
                fields=["close", "high_limit", "low_limit"],
            )
            if df is None or df.empty:
                return pd.DataFrame()
            df["limit_type"] = ""
            df.loc[df["close"] >= df["high_limit"] * 0.999, "limit_type"] = "涨停"
            df.loc[df["close"] <= df["low_limit"] * 1.001, "limit_type"] = "跌停"
            df = df[df["limit_type"] != ""]
            # 简化连板数计算
            df["limit_count"] = 1
            return df[["limit_type", "limit_count"]]
        except Exception as e:
            logger.error("get_limit_list failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_block_deal(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_blocktrade",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_block_deal failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_block_deal_summary(
        self,
        date: str,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持大宗交易汇总: %s", date)
        return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第八类：公司事件
    # ═══════════════════════════════════════════════════════

    def get_equity_pledge(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_pledge_info",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_equity_pledge failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            stocks = self._call_jq("get_all_securities", types=["stock"])
            if stocks is None or stocks.empty:
                return pd.DataFrame()
            # 取前100只避免超时
            stock_list = stocks.index.tolist()[:100]
            df = self._call_jq(
                "get_locked_shares",
                stock_list,
                start_date=start_date,
                end_date=end_date,
            )
            if df is not None and not df.empty:
                if "code" in df.columns:
                    df["symbol"] = df["code"].apply(self._from_jq_symbol)
                return df
            return pd.DataFrame()
        except Exception as e:
            logger.error("get_restricted_release failed: %s", e)
            return pd.DataFrame()

    def get_goodwill_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_goodwill",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_goodwill_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_repurchase_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_buyback",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_repurchase_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_forcast",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_performance_forecast failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_performance_express(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_express",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_performance_express failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_institutional_research(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_research_report",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_institutional_research failed for %s: %s", symbol, e)
            return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第九类：板块与概念
    # ═══════════════════════════════════════════════════════

    def get_concept_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_concepts")
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_concept_list failed: %s", e)
            return pd.DataFrame()

    def get_concept_constituents(
        self,
        concept_code: str,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            stocks = self._call_jq("get_concept_stocks", concept_code)
            if not stocks:
                return pd.DataFrame()
            return pd.DataFrame(
                {
                    "symbol": self._from_jq_symbols(stocks),
                    "concept_code": concept_code,
                }
            )
        except Exception as e:
            logger.error("get_concept_constituents failed for %s: %s", concept_code, e)
            return pd.DataFrame()

    def get_stock_industry(
        self,
        symbol: str,
    ) -> dict:
        self._require_available()
        try:
            jq_sym = self._to_jq_symbol(symbol)
            industries = self._call_jq("get_industry", [jq_sym])
            info = industries.get(jq_sym, {})
            return {
                level: {
                    "industry_name": info.get(level, {}).get("industry_name"),
                    "industry_code": info.get(level, {}).get("industry_code"),
                }
                for level in ["sw_l1", "sw_l2", "sw_l3"]
            }
        except Exception as e:
            logger.error("get_stock_industry failed for %s: %s", symbol, e)
            return {}

    def get_name_history(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持更名历史: %s", symbol)
        return pd.DataFrame()

    def get_st_stocks(
        self,
    ) -> list[str]:
        self._require_available()
        try:
            stocks = self._call_jq("get_all_securities", types=["stock"])
            if stocks is None or stocks.empty:
                return []
            stock_list = stocks.index.tolist()[:500]
            today = pd.Timestamp.today().strftime("%Y-%m-%d")
            df = self._call_jq(
                "get_extras",
                "is_st",
                stock_list,
                start_date=today,
                end_date=today,
                df=True,
            )
            if df is None or df.empty:
                return []
            return [self._from_jq_symbol(col) for col in df.columns if df[col].iloc[-1]]
        except Exception as e:
            logger.error("get_st_stocks failed: %s", e)
            return []

    # ═══════════════════════════════════════════════════════
    # 第十类：基金与可转债
    # ═══════════════════════════════════════════════════════

    def get_etf_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_all_securities", types=["etf"])
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.reset_index().rename(columns={"index": "symbol"})
            return df
        except Exception as e:
            logger.error("get_etf_list failed: %s", e)
            return pd.DataFrame()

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
        self._require_available()
        try:
            jq_sym = self._to_jq_symbol(symbol)
            df = self._call_jq(
                "get_extras",
                "unit_net_value",
                [jq_sym],
                start_date=start_date,
                end_date=end_date,
                df=True,
            )
            if df is None or df.empty:
                return pd.DataFrame()
            return df.rename(columns={jq_sym: "net_value"})
        except Exception as e:
            logger.error("get_fund_nav failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_convert_bond_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_all_securities", types=["convertible_bond"])
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.reset_index().rename(columns={"index": "symbol"})
            return df
        except Exception as e:
            logger.error("get_convert_bond_list failed: %s", e)
            return pd.DataFrame()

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
        self._require_available()
        try:
            q, finance_mod, _ = self._get_q_module()
            jq_sym = self._to_jq_symbol(fund_code)
            df = self._call_jq(
                "get_fundamentals",
                q(finance_mod.Fund_Portfolio).filter(
                    finance_mod.Fund_Portfolio.code == jq_sym
                ),
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_fund_portfolio failed for %s: %s", fund_code, e)
            return pd.DataFrame()

    def get_lof_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_all_securities", types=["lof"])
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.reset_index().rename(columns={"index": "symbol"})
            return df
        except Exception as e:
            logger.error("get_lof_list failed: %s", e)
            return pd.DataFrame()

    def get_fund_list(
        self,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq("get_all_securities", types=["fund"])
            if df is None or df.empty:
                return pd.DataFrame()
            df = df.reset_index().rename(columns={"index": "symbol"})
            return df
        except Exception as e:
            logger.error("get_fund_list failed: %s", e)
            return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第十一类：宏观扩展 (JoinQuant 不支持)
    # ═══════════════════════════════════════════════════════

    def get_cpi_data(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持CPI数据")
        return pd.DataFrame()

    def get_ppi_data(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持PPI数据")
        return pd.DataFrame()

    def get_pmi_index(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持PMI数据")
        return pd.DataFrame()

    def get_m2_supply(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持M2数据")
        return pd.DataFrame()

    def get_gdp(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持GDP数据")
        return pd.DataFrame()

    def get_gold_price(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持黄金价格")
        return pd.DataFrame()

    def get_crude_oil(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持原油价格")
        return pd.DataFrame()

    def get_shibor_rate(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持Shibor")
        return pd.DataFrame()

    def get_social_financing(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持社融数据")
        return pd.DataFrame()

    def get_foreign_trade(self, start_date=None, end_date=None) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持外贸数据")
        return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持汇率数据")
        return pd.DataFrame()

    def get_macro_series(
        self, indicators, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持宏观指标序列: %s", indicators)
        return pd.DataFrame()

    # ═══════════════════════════════════════════════════════
    # 第十二类：股东深度
    # ═══════════════════════════════════════════════════════

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持前十大股东: %s", symbol)
        return pd.DataFrame()

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持前十大流通股东: %s", symbol)
        return pd.DataFrame()

    def get_institution_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("JoinQuant 不支持机构持仓: %s", symbol)
        return pd.DataFrame()

    def get_shareholder_changes(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            df = self._call_jq(
                "get_shareholders",
                self._to_jq_symbol(symbol),
                start_date=start_date,
                end_date=end_date,
            )
            return df if df is not None and not df.empty else pd.DataFrame()
        except Exception as e:
            logger.error("get_shareholder_changes failed for %s: %s", symbol, e)
            return pd.DataFrame()


SOURCE_SPEC = SourceSpec(
    name="joinquant",
    adapter_type=JoinQuantDataSource,
    bindings=(
        SourceBinding(contract="analyst_forecast", priority=0, method="get_analyst_forecast"),
        SourceBinding(contract="financial_balance", priority=0, method="get_financial"),
        SourceBinding(contract="financial_cashflow", priority=0, method="get_financial"),
        SourceBinding(contract="financial_income", priority=0, method="get_financial"),
        SourceBinding(contract="index_valuation", priority=3, method="get_index_valuation"),
        SourceBinding(contract="stock_valuation", priority=1000, method="get_valuation", role="backup"),
    ),
)


def create_source() -> JoinQuantDataSource:
    return JoinQuantDataSource()
