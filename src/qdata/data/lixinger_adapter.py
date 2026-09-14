"""理杏仁 (Lixinger) 数据源实现

基于理杏仁 OpenAPI 的数据源适配器，
对接理杏仁 A 股公司、指数、行业、宏观等数据接口。

需要设置环境变量 ANALYSIS_LIXINGER_TOKEN 或在 qdata/core/config.py 中配置 LIXINGER_TOKEN。
"""

from __future__ import annotations

import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import ClassVar

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..core.config import TRUST_ENV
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

logger = logging.getLogger(__name__)


# ===========================================================================
# LixingerClient - Singleton API 客户端
# ===========================================================================


class LixingerClient:
    """理杏仁 API 客户端（单例模式）

    管理 Token 认证、HTTP Session 与重试机制。
    """

    _instance: ClassVar[LixingerClient | None] = None
    BASE_URL = "https://open.lixinger.com/api/"

    def __new__(cls) -> LixingerClient:
        if cls._instance is None:
            instance = super().__new__(cls)
            instance._token = None  # 延迟加载，在 query_api 时读取
            instance._session = cls._create_session()
            cls._instance = instance
        return cls._instance

    @property
    def _current_token(self) -> str:
        """动态获取 Token，支持运行时设置环境变量"""
        if self._token:
            return self._token
        # 尝试从环境变量重新读取
        import os

        token = os.getenv("ANALYSIS_LIXINGER_TOKEN", "")
        if not token:
            token = os.getenv("LIXINGER_TOKEN", "")
        if not token:
            from ..core.config import LIXINGER_TOKEN

            token = LIXINGER_TOKEN
        self._token = token
        return self._token

    @classmethod
    def _create_session(cls) -> requests.Session:
        """创建带重试策略的 HTTP Session"""
        session = requests.Session()
        session.trust_env = TRUST_ENV
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["POST"],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def query_api(self, api_suffix: str, params: dict, timeout: int = 30) -> dict:
        """调用理杏仁 API

        Args:
            api_suffix: API 后缀，如 "cn/company/candlestick"
            params: 请求参数（不含 token）
            timeout: 超时秒数

        Returns:
            API 响应字典 {"code": 1, "data": [...]}
        """
        token = self._current_token
        if not token:
            raise RuntimeError("LIXINGER_TOKEN 未配置，请设置环境变量或修改 config.py")

        params = {**params, "token": token}
        headers = {"Content-Type": "application/json"}

        suffix = api_suffix.replace(".", "/").lstrip("/")
        url = self.BASE_URL + suffix

        response = self._session.post(
            url=url,
            data=json.dumps(params),
            headers=headers,
            timeout=timeout,
        )
        response.raise_for_status()
        return response.json()

    @property
    def is_available(self) -> bool:
        return bool(self._current_token)

    def batch_query(
        self,
        api_suffix: str,
        params_list: list[dict],
        timeout: int = 30,
        max_workers: int = 5,
    ) -> list[dict]:
        """并发批量查询

        Args:
            api_suffix: API 后缀
            params_list: 请求参数列表，每个元素是一次独立请求的参数
            timeout: 单次超时秒数
            max_workers: 最大并发线程数

        Returns:
            与 params_list 等长的结果列表，失败元素为 {"code": -1, "data": []}
        """
        results = [None] * len(params_list)

        def _query(idx: int, params: dict) -> tuple:
            try:
                return idx, self.query_api(api_suffix, params, timeout)
            except Exception as e:
                logger.warning(
                    "Lixinger batch query %s[%d] failed: %s", api_suffix, idx, e
                )
                return idx, {"code": -1, "data": []}

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(_query, i, p): i for i, p in enumerate(params_list)
            }
            for future in as_completed(futures):
                idx, result = future.result()
                results[idx] = result

        return results


# ===========================================================================
# LixingerDataSource - 数据源实现
# ===========================================================================


class LixingerDataSource(AbstractDataSource):
    """理杏仁数据源实现

    通过理杏仁 OpenAPI 获取 A 股行情、估值、财务、指数、宏观等数据。
    """

    # ---- 财务指标定义 ----
    # 注意：部分指标对某些股票不可用（如 q.bs.c.t 现金、q.bs.te.t 股东权益）
    _BALANCE_METRICS = [
        "q.bs.ta.t",
        "q.bs.te.t",
        "q.bs.tl.t",
    ]
    _INCOME_METRICS = [
        "q.ps.toi.t",
        "q.ps.toc.t",
        "q.ps.oc.t",
        "q.ps.op.t",
        "q.ps.np.t",
        "q.ps.tp.t",
    ]
    _CASHFLOW_METRICS = [
        "q.cf.oncf.t",
    ]
    _VALUATION_METRICS = ["pe_ttm", "pb", "ps_ttm", "pcf_ttm", "mc", "cmc"]
    _INDEX_PE_METRICS = ["pe_ttm.mcw", "pb.mcw"]

    # ---- 财务字段映射 ----
    _FINANCIAL_COL_MAP = {
        "date": "date",
        "stockCode": "symbol",
        # Balance sheet
        "q.bs.ta.t": "total_assets",
        "q.bs.fa.t": "fixed_assets",
        "q.bs.ar.t": "accounts_receivable",
        "q.bs.i.t": "inventory",
        "q.bs.tl.t": "total_liabilities",
        "q.bs.ap.t": "accounts_payable",
        "q.bs.dr.t": "advance_receipts",
        "q.bs.c.t": "cash_equivalents",
        "q.bs.te.t": "total_equity",
        "q.bs.g.t": "goodwill",
        "q.bs.ca.t": "current_assets",
        "q.bs.nca.t": "non_current_assets",
        "q.bs.cl.t": "current_liabilities",
        "q.bs.ncl.t": "non_current_liabilities",
        "q.bs.sc.t": "total_shares",
        "q.bs.ps.t": "capital_reserve",
        "q.bs.ltd.t": "long_term_debt",
        "q.bs.bp.t": "bonds_payable",
        "q.bs.np.t": "notes_payable",
        "q.bs.ia.t": "intangible_assets",
        "q.bs.ip.t": "prepayments",
        "q.bs.pr.t": "notes_receivable",
        "q.bs.tse.t": "equity_parent",
        # Income statement
        "q.ps.toi.t": "operating_revenue",
        "q.ps.toc.t": "total_operating_cost",
        "q.ps.oc.t": "operating_cost",
        "q.ps.op.t": "operating_profit",
        "q.ps.np.t": "net_profit",
        "q.ps.npp.t": "net_profit_parent",
        "q.ps.tp.t": "total_profit",
        "q.ps.se.t": "sale_expense",
        "q.ps.me.t": "admin_expense",
        "q.ps.fe.t": "financial_expense",
        "q.ps.ite.t": "income_tax_expense",
        "q.ps.ail.t": "asset_impairment_loss",
        "q.ps.eps.t": "eps",
        "q.ps.dnpp.t": "adjusted_net_profit",
        # Cash flow
        "q.cf.oncf.t": "net_operate_cash_flow",
        "q.cf.icf.t": "net_invest_cash_flow",
        "q.cf.fcf.t": "net_finance_cash_flow",
        "q.cf.cce.t": "change_in_cash_and_equivalents",
        "q.cf.ssrc.t": "goods_service_cash",
        "q.cf.gsrc.t": "goods_sale_cash",
    }

    def __init__(self):
        self._client = LixingerClient()
        self._available = self._client.is_available
        self._max_workers = 5  # 并发线程数

    def _set_max_workers(self, n: int):
        """设置并发线程数"""
        self._max_workers = max(1, n)

    def is_available(self) -> bool:
        return self._available

    def _require_available(self):
        if not self._available:
            raise RuntimeError("理杏仁 Token 未配置，请设置环境变量 LIXINGER_TOKEN")

    def _query(self, api_suffix: str, params: dict) -> dict:
        try:
            resp = self._client.query_api(api_suffix, params)
            if resp.get("code") != 1:
                err = resp.get("error", {})
                msg = err.get("message", "") if isinstance(err, dict) else str(err)
                logger.warning(
                    "Lixinger API %s returned code=%s: %s",
                    api_suffix,
                    resp.get("code"),
                    msg or "no data",
                )
            return resp
        except Exception as e:
            logger.warning("Lixinger API %s failed: %s", api_suffix, e)
            return {"code": -1, "data": []}

    def _batch_query_ds(self, api_suffix: str, params_list: list[dict]) -> list[dict]:
        """LixingerDataSource 的并发批量查询代理"""
        return self._client.batch_query(
            api_suffix, params_list, max_workers=self._max_workers
        )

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
            result = {}

            def _fetch(s):
                try:
                    return s, self.get_stock_daily(
                        s, start_date, end_date, count, adjust
                    )
                except Exception as e:
                    logger.error("get_stock_daily_batch failed for %s: %s", s, e)
                    return s, pd.DataFrame()

            with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
                futures = {executor.submit(_fetch, s): s for s in symbol}
                for future in as_completed(futures):
                    s, df = future.result()
                    result[s] = df
            return result
        try:
            code = self._normalize_symbol(symbol)

            adj_map = {"qfq": "fc_rights", "hfq": "bc_rights", "none": "ex_rights"}
            candle_type = adj_map.get(adjust, "fc_rights")

            params = {"stockCode": code, "type": candle_type}

            if count is not None and start_date is None and end_date is None:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
                start_est = pd.Timestamp(end_date) - pd.offsets.BDay(count * 2)
                start_date = start_est.strftime("%Y-%m-%d")

            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/candlestick", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
                "change": "change_pct",
                "to_r": "turnover_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )

            if count is not None:
                df = df.tail(count)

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
        logger.warning("Lixinger does not support minute-level data")
        return pd.DataFrame()

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        logger.warning("Lixinger does not support call auction data")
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
        self._require_available()
        if isinstance(symbol, list):
            if start_date is not None:
                return self._get_valuation_batch_concurrent(
                    symbol, start_date, end_date
                )
            result = {}
            batch_size = 100
            codes = [self._normalize_symbol(s) for s in symbol]
            for i in range(0, len(codes), batch_size):
                batch = codes[i : i + batch_size]
                batch_symbols = symbol[i : i + batch_size]
                params = {"stockCodes": batch, "metricsList": self._VALUATION_METRICS}
                if start_date:
                    params["startDate"] = start_date
                if end_date:
                    params["date"] = end_date
                resp = self._query("cn/company/fundamental/non_financial", params)
                if resp.get("code") != 1:
                    for s in batch_symbols:
                        result[s] = pd.DataFrame()
                    continue
                data = resp.get("data", [])
                if not data:
                    for s in batch_symbols:
                        result[s] = pd.DataFrame()
                    continue
                df = pd.json_normalize(data)
                for s in batch_symbols:
                    try:
                        result[s] = df[
                            df["stockCode"].apply(self._normalize_symbol)
                            == self._normalize_symbol(s)
                        ]
                        if not result[s].empty:
                            result[s] = result[s].drop(
                                columns=["stockCode"], errors="ignore"
                            )
                            col_map = {
                                "date": "date",
                                "pe_ttm": "pe_ratio",
                                "pb": "pb_ratio",
                                "ps_ttm": "ps_ratio",
                                "pcf_ttm": "pcf_ratio",
                                "mc": "market_cap",
                                "cmc": "circulating_market_cap",
                            }
                            result[s] = result[s].rename(
                                columns={
                                    k: v
                                    for k, v in col_map.items()
                                    if k in result[s].columns
                                }
                            )
                            if "date" not in result[s].columns:
                                result[s] = pd.DataFrame()
                            else:
                                result[s] = self._set_datetime_index(result[s], "date")
                                if not result[s].empty:
                                    result[s].index = result[s].index.normalize()
                                result[s] = self._to_numeric_cols(
                                    result[s],
                                    [
                                        "pe_ratio",
                                        "pb_ratio",
                                        "ps_ratio",
                                        "pcf_ratio",
                                        "market_cap",
                                        "circulating_market_cap",
                                    ],
                                )
                                if start_date:
                                    result[s] = result[s][
                                        result[s].index >= pd.Timestamp(start_date)
                                    ]
                                if end_date:
                                    result[s] = result[s][
                                        result[s].index <= pd.Timestamp(end_date)
                                    ]
                                result[s] = result[s].sort_index()
                        else:
                            result[s] = pd.DataFrame()
                    except Exception as e:
                        logger.error(
                            "get_valuation_batch parse failed for %s: %s", s, e
                        )
                        result[s] = pd.DataFrame()
            return result
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCodes": [code], "metricsList": self._VALUATION_METRICS}

            if start_date:
                params["startDate"] = start_date
                if end_date:
                    params["endDate"] = end_date
            elif end_date:
                params["date"] = end_date
            else:
                params["date"] = "latest"

            resp = self._query("cn/company/fundamental/non_financial", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "pe_ttm": "pe_ratio",
                "pb": "pb_ratio",
                "ps_ttm": "ps_ratio",
                "pcf_ttm": "pcf_ratio",
                "mc": "market_cap",
                "cmc": "circulating_market_cap",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            if not df.empty:
                df.index = df.index.normalize()
            df = self._to_numeric_cols(
                df,
                [
                    "pe_ratio",
                    "pb_ratio",
                    "ps_ratio",
                    "pcf_ratio",
                    "market_cap",
                    "circulating_market_cap",
                ],
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_valuation failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def _get_valuation_batch_concurrent(
        self,
        symbols: list[str],
        start_date: str,
        end_date: str | None,
    ) -> dict[str, pd.DataFrame]:
        """startDate 模式下并发逐条请求"""
        result = {}

        def _fetch(symbol: str) -> tuple:
            try:
                return symbol, self.get_valuation(symbol, start_date, end_date)
            except Exception as e:
                logger.error("get_valuation_batch failed for %s: %s", symbol, e)
                return symbol, pd.DataFrame()

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = {executor.submit(_fetch, s): s for s in symbols}
            for future in as_completed(futures):
                symbol, df = future.result()
                result[symbol] = df

        return result

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(index_symbol)
            params = {
                "stockCodes": [code],
                "metricsList": ["pe_ttm.mcw", "pb.mcw", "dyr.mcw"],
            }

            if start_date:
                params["startDate"] = start_date
                if end_date:
                    params["endDate"] = end_date
            elif end_date:
                params["date"] = end_date
            else:
                params["date"] = "latest"

            resp = self._query("cn/index/fundamental", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {"date": "date"}
            # 理杏仁指数估值字段: pe_ttm.mcw -> pe, pb.mcw -> pb, dyr.mcw -> dividend_yield
            for col in df.columns:
                if "pe_ttm" in col:
                    col_map[col] = "pe"
                elif col == "pb.mcw" or col == "pb":
                    col_map[col] = "pb"
                elif col == "dyr.mcw" or col == "dyr":
                    col_map[col] = "dividend_yield"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            # dyr.mcw 已经是小数形式 (0.0269 表示 2.69%), 不再除以 100
            df = self._to_numeric_cols(df, ["pe", "pb"])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_index_valuation failed for %s: %s", index_symbol, e)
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
        batch = self.get_financial_batch([symbol], table, period)
        return batch.get(symbol, pd.DataFrame())

    def get_financial_batch(
        self,
        symbols: list[str],
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> dict[str, pd.DataFrame]:
        """理杏仁 fs/non_financial 支持 stockCodes 数组（上限 100），批量请求"""
        self._require_available()
        result: dict[str, pd.DataFrame] = {}

        table_metrics = {
            "income": self._INCOME_METRICS,
            "balance": self._BALANCE_METRICS,
            "cashflow": self._CASHFLOW_METRICS,
        }
        metrics = table_metrics.get(table)
        if metrics is None:
            logger.error("Unknown financial table: %s", table)
            return {s: pd.DataFrame() for s in symbols}

        codes = [self._normalize_symbol(s) for s in symbols]
        # Create mapping from normalized code to original symbol
        code_to_symbol = {self._normalize_symbol(s): s for s in symbols}
        batch_size = 100

        for i in range(0, len(codes), batch_size):
            batch_codes = codes[i : i + batch_size]
            batch_symbols = symbols[i : i + batch_size]
            params = {
                "stockCodes": batch_codes,
                "metricsList": metrics,
                "date": "latest",
            }

            resp = self._query("cn/company/fs/non_financial", params)
            if resp.get("code") != 1:
                for sym in batch_symbols:
                    result[sym] = pd.DataFrame()
                continue

            data = resp.get("data", [])
            if not data:
                for sym in batch_symbols:
                    result[sym] = pd.DataFrame()
                continue

            df = pd.json_normalize(data)
            df = df.rename(columns=self._FINANCIAL_COL_MAP)

            if "date" not in df.columns:
                for sym in batch_symbols:
                    result[sym] = pd.DataFrame()
                continue

            # 按 stockCode/symbol 分组，映射回原始symbol
            if "symbol" in df.columns:
                for sym_key, group in df.groupby("symbol"):
                    # Map normalized code back to original symbol
                    orig_sym = code_to_symbol.get(sym_key, sym_key)
                    result[orig_sym] = self._process_financial_group(group, period)

            # 填充缺失的股票
            for sym in batch_symbols:
                if sym not in result:
                    result[sym] = pd.DataFrame()

        return result

    def _process_financial_group(
        self, df: pd.DataFrame, period: ReportPeriod
    ) -> pd.DataFrame:
        """处理单个股票的财务数据分组"""
        sub = df.copy()
        sub = self._set_datetime_index(sub, "date")
        if period == "annual":
            sub = sub[sub.index.month == 12]
        elif period == "ttm":
            sub = sub.tail(4)
        numeric_only = [
            c
            for c in sub.columns
            if c
            not in {
                "symbol",
                "date",
                "currency",
                "reportType",
                "fsTableType",
                "areaCode",
                "market",
                "standardDate",
                "reportDate",
            }
        ]
        sub = self._to_numeric_cols(sub, numeric_only)
        return sub.sort_index()

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)

            # 理杏仁 fundamental/non_financial 支持的公司收益率等指标
            metrics = [
                "ey",
                "dyr",
                "pe_ttm",
                "pb",
                "roe",
                "roa",
                "gross_profit_margin",
                "net_profit_margin",
                "debt_to_asset",
                "current_ratio",
                "quick_ratio",
                "asset_turnover",
                "inventory_turnover",
                "receivables_turnover",
            ]
            params = {
                "stockCodes": [code],
                "metricsList": metrics,
                "date": "latest",
            }

            resp = self._query("cn/company/fundamental/non_financial", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "ey": "earnings_yield",
                "dyr": "dividend_yield",
                "pe_ttm": "pe_ratio",
                "pb": "pb_ratio",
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

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, list(col_map.values()))

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_finance_indicators failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_dividend(self, symbol: str) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            # 理杏仁 API 限制：日期跨度不超过 10 年
            end = pd.Timestamp.today()
            start = end - pd.Timedelta(days=3652)  # ~10 年
            params = {
                "stockCode": code,
                "startDate": start.strftime("%Y-%m-%d"),
                "endDate": end.strftime("%Y-%m-%d"),
            }

            resp = self._query("cn/company/dividend", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.DataFrame(data)

            col_map = {
                "date": "date",
                "content": "content",
                "dividend": "cash_dividend",
                "bonusSharesFromProfit": "stock_dividend",
                "bonusSharesFromCapitalReserve": "stock_split",
                "dividendAmount": "dividend_total_amount",
                "annualNetProfit": "annual_net_profit",
                "annualNetProfitDividendRatio": "dividend_payout_ratio",
                "registerDate": "register_date",
                "exDate": "ex_date",
                "paymentDate": "payment_date",
                "fsEndDate": "fs_end_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            # 增加 ex_date 别名（当 API 未返回 exDate 时使用 date）
            if "date" in df.columns and "ex_date" not in df.columns:
                df["ex_date"] = df["date"]

            if "date" not in df.columns:
                return pd.DataFrame()

            df = df.dropna(subset=["date"])
            df = self._set_datetime_index(df, "date")
            df = df[~df.index.duplicated(keep="last")]
            df = self._to_numeric_cols(
                df, ["cash_dividend", "stock_dividend", "stock_split"]
            )

            return df.sort_index()
        except Exception as e:
            logger.error("get_dividend failed for %s: %s", symbol, e)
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
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)

            if count is not None and start_date is None and end_date is None:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
                start_est = pd.Timestamp(end_date) - pd.offsets.BDay(count * 2)
                start_date = start_est.strftime("%Y-%m-%d")

            params = {"stockCode": code, "type": "normal"}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/index/candlestick", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
                "change": "change_pct",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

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
        self._require_available()
        try:
            code = self._normalize_symbol(index_symbol)
            params = {"stockCodes": [code], "date": "latest"}

            resp = self._query("cn/index/constituents", params)
            if resp.get("code") != 1:
                return []

            data = resp.get("data", [])
            if not data:
                return []

            # 扁平化 constituents 字段
            codes = []
            for item in data:
                if "constituents" in item and isinstance(item["constituents"], list):
                    for c in item["constituents"]:
                        if isinstance(c, dict):
                            codes.append(c.get("stockCode", ""))
                        else:
                            codes.append(str(c))
                elif "stockCode" in item:
                    codes.append(item["stockCode"])

            return [self._normalize_symbol(c) for c in codes if c]
        except Exception as e:
            logger.error("get_index_components failed for %s: %s", index_symbol, e)
            return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("Lixinger does not support industry daily data directly")
        return pd.DataFrame()

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        logger.warning("Lixinger does not provide industry list endpoint")
        return []

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        """理杏仁 cn/company/industries 只支持单 stockCode，使用并发并行请求"""
        self._require_available()
        rows = []

        def _fetch(symbol: str) -> dict:
            code = self._normalize_symbol(symbol)
            try:
                resp = self._query("cn/company/industries", {"stockCode": code})
                if resp.get("code") == 1 and resp.get("data"):
                    industries = resp["data"]
                    industry = None
                    name = None
                    for item in industries:
                        if "name" in item:
                            name = item["name"]
                            # 使用 source 过滤申万行业
                            if (
                                level == "sw_l1" and item.get("source") == "sw"
                            ) or item.get("source") == "sw_2021":
                                industry = item["name"]
                                break
                    return {
                        "symbol": symbol,
                        "industry": industry,
                        "industry_code": None,
                        "name": name,
                    }
                return {
                    "symbol": symbol,
                    "industry": None,
                    "industry_code": None,
                    "name": None,
                }
            except Exception as e:
                logger.warning(
                    "get_industry_classification failed for %s: %s", symbol, e
                )
                return {
                    "symbol": symbol,
                    "industry": None,
                    "industry_code": None,
                    "name": None,
                }

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = {executor.submit(_fetch, s): s for s in symbols}
            for future in as_completed(futures):
                rows.append(future.result())

        return pd.DataFrame(rows)

    # =========================================================================
    # 5. 宏观与情绪数据
    # =========================================================================

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            # 利率 API 必须同时传 startDate 和 endDate
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": [
                    "rmb_bdirofi_d",
                    "rmb_bdirofi_y1",
                    "rmb_bdirofi_y3",
                    "rmb_bdirofi_y5",
                    "rmb_bdirofi_y10",
                    "lpr_y1",
                    "lpr_y5",
                    "shibor_on",
                    "shibor_m3",
                    "shibor_y1",
                ],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/interest-rates", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {"date": "date"}
            # 映射利率字段
            metric_map = {
                "rmb_bdirofi_y1": "deposit_1y",
                "rmb_bdirofi_y3": "deposit_3y",
                "rmb_bdirofi_y5": "deposit_5y",
                "rmb_bdirofi_y10": "deposit_10y",
                "rmb_blrofi_wy1": "loan_1y",
                "rmb_blrofi_mty5": "loan_over_5y",
                "lpr_y1": "lpr_1y",
                "lpr_y5": "lpr_5y",
                "shibor_on": "shibor_on",
                "shibor_w1": "shibor_1w",
                "shibor_m3": "shibor_3m",
                "shibor_y1": "shibor_1y",
            }
            for key, col_name in metric_map.items():
                for col in df.columns:
                    if key in col:
                        col_map[col] = col_name

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            yield_cols = [
                c
                for c in [
                    "deposit_1y",
                    "deposit_3y",
                    "deposit_5y",
                    "lpr_1y",
                    "lpr_5y",
                    "shibor_on",
                    "shibor_1y",
                ]
                if c in df.columns
            ]
            df = self._to_numeric_cols(df, yield_cols)

            return df
        except Exception as e:
            logger.error("get_bond_yield failed: %s", e)
            return pd.DataFrame()

    def get_market_spot(self, date: str) -> pd.DataFrame:
        logger.warning("Lixinger does not support market spot snapshot")
        return pd.DataFrame()

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("Lixinger does not support money flow data")
        return pd.DataFrame()

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            # 理杏仁没有直接的北向资金每日净流入，用沪深港通互联互通数据代替
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=365)).strftime(
                    "%Y-%m-%d"
                )

            params = {"stockCode": "000300", "startDate": start_date}
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/index/mutual-market", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "shareholdingsMoney": "net_inflow",
                "shareholdingsMoneyToMarketCap": "hold_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["net_inflow", "hold_ratio"])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            logger.error("get_north_money failed: %s", e)
            return pd.DataFrame()

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning(
            "Lixinger does not support north money holdings for individual stocks"
        )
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
        self._require_available()
        try:
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
            if not start_date:
                start_date = (pd.Timestamp(end_date) - pd.Timedelta(days=365)).strftime(
                    "%Y-%m-%d"
                )

            # 用沪深300指数 K 线日期推导交易日
            params = {
                "stockCode": "000300",
                "type": "normal",
                "startDate": start_date,
                "endDate": end_date,
            }
            resp = self._query("cn/index/candlestick", params)
            if resp.get("code") != 1:
                return pd.DatetimeIndex([])

            data = resp.get("data", [])
            if not data:
                return pd.DatetimeIndex([])

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DatetimeIndex([])

            dates = pd.to_datetime(df["date"]).sort_values()
            return pd.DatetimeIndex(dates)
        except Exception as e:
            logger.error("get_trading_calendar failed: %s", e)
            return pd.DatetimeIndex([])

    def get_stock_info(self, symbol: str) -> dict:
        batch = self.get_stock_info_batch([symbol])
        return batch.get(symbol, {})

    def get_stock_info_batch(
        self,
        symbols: list[str],
    ) -> dict[str, dict]:
        """理杏仁 cn/company 支持 stockCodes 数组（上限 100），批量请求"""
        self._require_available()
        result: dict[str, dict] = {}

        codes = [self._normalize_symbol(s) for s in symbols]
        batch_size = 100

        for i in range(0, len(codes), batch_size):
            batch_codes = codes[i : i + batch_size]
            batch_symbols = symbols[i : i + batch_size]
            resp = self._query("cn/company", {"stockCodes": batch_codes})
            if resp.get("code") != 1:
                for sym in batch_symbols:
                    result[sym] = {}
                continue

            data = resp.get("data", [])
            if not data:
                for sym in batch_symbols:
                    result[sym] = {}
                continue

            # 按 stockCode 建立映射
            code_to_info = {}
            for item in data:
                code = item.get("stockCode", "")
                info = {
                    "name": item.get("stockName") or item.get("name") or None,
                    "industry": item.get("industryName")
                    or item.get("industry")
                    or None,
                    "list_date": item.get("ipoDate") or item.get("listDate") or None,
                    "delist_date": item.get("delistedDate") or None,
                    "special_name": item.get("specialTreatment") or None,
                    "market": item.get("market"),
                    "exchange": item.get("exchange"),
                    "area_code": item.get("areaCode"),
                    "fs_table_type": item.get("fsTableType"),
                }
                code_to_info[code] = info

            for sym, code in zip(batch_symbols, batch_codes):
                result[sym] = code_to_info.get(code, {})

        return result

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)

            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=90)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {"stockCode": code, "startDate": start_date, "endDate": end_date}

            resp = self._query(
                "cn/company/margin-trading-and-securities-lending", params
            )
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "financingPurchaseAmount": "margin_buy",
                "financingRepaymentAmount": "margin_repay",
                "financingBalance": "margin_balance",
                "securitiesSellVolume": "short_sell_volume",
                "securitiesRepaymentVolume": "short_repay_volume",
                "securitiesSellAmount": "short_sell_amount",
                "securitiesRepaymentAmount": "short_repay_amount",
                "securitiesBalance": "short_balance",
                "securitiesMargin": "short_margin",
                "financingSecuritiesBalance": "margin_securities_balance",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            num_cols = [
                "margin_buy",
                "margin_repay",
                "margin_balance",
                "short_sell_volume",
                "short_repay_volume",
                "short_sell_amount",
                "short_repay_amount",
                "short_balance",
                "short_margin",
                "margin_securities_balance",
            ]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df
        except Exception as e:
            logger.error("get_margin_trading failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("Lixinger does not support analyst forecast data")
        return pd.DataFrame()

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)

            # 理 propertyName: shareholders-num 用 stockCode（单数）+ startDate
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            else:
                # 默认取近一年数据
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=365)).strftime(
                    "%Y-%m-%d"
                )
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/shareholders-num", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "total": "num_shareholders",
                "shareholdersNumberChangeRate": "num_shareholders_change",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["num_shareholders", "num_shareholders_change"]
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_shareholder_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            macro_configs = {
                "cpi": {
                    "api": "macro/price-index",
                    "metrics": ["m.cpi.t", "m.cpi_fi.t", "m.cpi_nc.t"],
                },
                "ppi": {
                    "api": "macro/price-index",
                    "metrics": ["m.ppi.t", "m.ppi_cg.t"],
                },
                "gdp": {
                    "api": "macro/gdp",
                    "metrics": ["q.gdp.t"],
                },
                "money_supply": {
                    "api": "macro/money-supply",
                    "metrics": ["m.m1.t", "m.m2.t", "m.m0.t"],
                },
                "social_financing": {
                    "api": "macro/social-financing",
                    "metrics": ["sf.mt", "sf.rmb_loan", "sf.corp_bond"],
                },
                "interest_rate": {
                    "api": "macro/interest-rates",
                    "metrics": ["rmb_bdirofi_d", "rmb_lrdi_y1", "rmb_lrdi_y10"],
                },
                "shibor": {
                    "api": "macro/interest-rates",
                    "metrics": [
                        "shibor_on",
                        "shibor_1w",
                        "shibor_2w",
                        "shibor_1m",
                        "shibor_m3",
                        "shibor_6m",
                        "shibor_9m",
                        "shibor_y1",
                    ],
                },
            }
            config = macro_configs.get(indicator_type.lower())
            if not config:
                logger.warning("Unsupported macro indicator: %s", indicator_type)
                return pd.DataFrame()

            # 宏观 API 必须同时传 startDate 和 endDate
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": config["metrics"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query(config["api"], params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            numeric_cols = [c for c in df.columns if c != "date"]
            df = self._to_numeric_cols(df, numeric_cols)

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_macro_indicator failed for %s: %s", indicator_type, e)
            return pd.DataFrame()

    def get_ah_premium(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        """获取AH股溢价数据

        Args:
            symbol: 指数代码，如 "HSI"（恒生指数）
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame，包含 a_price, h_price, exchange_rate, premium_rate
        """
        msg = (
            "Lixinger get_ah_premium is not implemented. "
            "The lx API hk/index/hot/mm_ah returns mutual market connectivity data, "
            "not actual AH premium data. "
            "Use a different data source (e.g. AKShare 'stock_ah_AH' or EastMoney adapter)."
        )
        raise NotImplementedError(msg)

    def get_dragon_tiger_list(self, date) -> pd.DataFrame:
        """获取指定日期的龙虎榜明细数据

        Args:
            date: 日期，格式 "YYYY-MM-DD"

        Returns:
            DataFrame，包含龙虎榜明细（买入/卖出列表、机构交易数据等）
        """
        self._require_available()
        try:
            params = {"date": date}

            resp = self._query("cn/company/trading-abnormal", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "stockCode": "symbol",
                "reasonForDisclosure": "reason",
                "institutionBuyCount": "institution_buy_count",
                "institutionSellCount": "institution_sell_count",
                "institutionBuyAmount": "institution_buy_amount",
                "institutionSellAmount": "institution_sell_amount",
                "institutionNetPurchaseAmount": "institution_net_purchase_amount",
                "totalPurchaseAmount": "total_buy_amount",
                "totalSellAmount": "total_sell_amount",
                "totalNetPurchaseAmount": "total_net_purchase_amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            numeric_cols = [
                "institution_buy_count",
                "institution_sell_count",
                "institution_buy_amount",
                "institution_sell_amount",
                "institution_net_purchase_amount",
                "total_buy_amount",
                "total_sell_amount",
                "total_net_purchase_amount",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])

            buy_list = []
            sell_list = []
            if "buyList" in df.columns:
                for idx, row in df.iterrows():
                    symbol = row.get("symbol", "")
                    reason = row.get("reason", "")
                    for item in row.get("buyList", []):
                        item_copy = item.copy()
                        item_copy["date"] = idx
                        item_copy["symbol"] = symbol
                        item_copy["reason"] = reason
                        buy_list.append(item_copy)
            if "sellList" in df.columns:
                for idx, row in df.iterrows():
                    symbol = row.get("symbol", "")
                    reason = row.get("reason", "")
                    for item in row.get("sellList", []):
                        item_copy = item.copy()
                        item_copy["date"] = idx
                        item_copy["symbol"] = symbol
                        item_copy["reason"] = reason
                        sell_list.append(item_copy)

            result_frames = []
            if buy_list:
                buy_df = pd.DataFrame(buy_list)
                buy_df = buy_df.rename(
                    columns={
                        "branchName": "branch_name",
                        "buyAmount": "buy_amount",
                        "sellAmount": "sell_amount",
                        "isInstitution": "is_institution",
                    }
                )
                buy_df["direction"] = "buy"
                buy_df = self._set_datetime_index(buy_df, "date")
                buy_df = self._to_numeric_cols(buy_df, ["buy_amount", "sell_amount"])
                result_frames.append(buy_df)
            if sell_list:
                sell_df = pd.DataFrame(sell_list)
                sell_df = sell_df.rename(
                    columns={
                        "branchName": "branch_name",
                        "buyAmount": "buy_amount",
                        "sellAmount": "sell_amount",
                        "isInstitution": "is_institution",
                    }
                )
                sell_df["direction"] = "sell"
                sell_df = self._set_datetime_index(sell_df, "date")
                sell_df = self._to_numeric_cols(sell_df, ["buy_amount", "sell_amount"])
                result_frames.append(sell_df)

            if not result_frames:
                return df

            return (
                pd.concat(result_frames, ignore_index=False)
                if len(result_frames) > 1
                else result_frames[0]
            )
        except Exception as e:
            logger.error("get_dragon_tiger_list failed for %s: %s", date, e)
            return pd.DataFrame()

    def get_dragon_tiger_summary(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        """获取个股龙虎榜统计数据

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame，包含个股龙虎榜汇总数据
        """
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}

            if start_date and end_date:
                params["startDate"] = start_date
                params["endDate"] = end_date
            elif end_date:
                params["date"] = end_date
            else:
                params["date"] = "latest"

            resp = self._query("cn/company/trading-abnormal", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "reasonForDisclosure": "reason",
                "institutionBuyCount": "institution_buy_count",
                "institutionSellCount": "institution_sell_count",
                "institutionBuyAmount": "institution_buy_amount",
                "institutionSellAmount": "institution_sell_amount",
                "institutionNetPurchaseAmount": "institution_net_purchase_amount",
                "totalPurchaseAmount": "total_buy_amount",
                "totalSellAmount": "total_sell_amount",
                "totalNetPurchaseAmount": "total_net_purchase_amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            numeric_cols = [
                "institution_buy_count",
                "institution_sell_count",
                "institution_buy_amount",
                "institution_sell_amount",
                "institution_net_purchase_amount",
                "total_buy_amount",
                "total_sell_amount",
                "total_net_purchase_amount",
            ]
            df = self._to_numeric_cols(df, [c for c in numeric_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_dragon_tiger_summary failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        """获取指定日期的涨停股池

        注意：理杏仁API不支持批量获取全市场股票数据，
        此方法需要外部提供股票列表才能计算涨停股池。
        当前实现返回空DataFrame，请使用其他支持全市场数据的数据源。

        Returns:
            DataFrame（当前返回空），正常返回应包含列：
                - symbol: 股票代码
                - name: 股票名称
                - close: 收盘价
                - change_pct: 涨跌幅
                - limit_count: 连板数
        """
        logger.warning(
            "get_limit_up_pool requires stock universe - Lixinger API does not support bulk stock list"
        )
        return pd.DataFrame(
            columns=["symbol", "name", "close", "change_pct", "limit_count", "reason"]
        )

    def get_limit_down_pool(self, date) -> pd.DataFrame:
        """获取指定日期的跌停股池

        注意：理杏仁API不支持批量获取全市场股票数据，
        此方法需要外部提供股票列表才能计算跌停股池。
        当前实现返回空DataFrame，请使用其他支持全市场数据的数据源。

        Returns:
            DataFrame（当前返回空），正常返回应包含列：
                - symbol: 股票代码
                - name: 股票名称
                - close: 收盘价
                - change_pct: 涨跌幅
                - limit_count: 连板数
        """
        logger.warning(
            "get_limit_down_pool requires stock universe - Lixinger API does not support bulk stock list"
        )
        return pd.DataFrame(
            columns=["symbol", "name", "close", "change_pct", "limit_count", "reason"]
        )

    def get_limit_stats(self, start_date=None, end_date=None) -> pd.DataFrame:
        """获取涨跌停统计数据

        注意：理杏仁API不支持批量获取全市场股票数据，
        此方法需要外部提供股票列表才能统计涨跌停数据。
        当前实现返回空DataFrame，请使用其他支持全市场数据的数据源。

        Returns:
            DataFrame（当前返回空），正常返回应包含列：
                - date: 日期
                - limit_up_count: 涨停数量
                - limit_down_count: 跌停数量
                - limit_up_amount: 涨停总额
                - limit_down_amount: 跌停总额
        """
        logger.warning(
            "get_limit_stats requires stock universe - Lixinger API does not support bulk stock list"
        )
        return pd.DataFrame(
            columns=[
                "date",
                "limit_up_count",
                "limit_down_count",
                "limit_up_amount",
                "limit_down_amount",
            ]
        )

    def get_limit_list(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        """获取个股涨跌停历史列表

        Args:
            symbol: 股票代码
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            DataFrame，包含:
                - date: 日期
                - limit_type: 涨停/跌停/正常
                - close: 收盘价
                - change_pct: 涨跌幅
                - high: 最高价
                - low: 最低价
        """
        self._require_available()
        try:
            df = self.get_stock_daily(
                symbol, start_date=start_date, end_date=end_date, adjust="qfq"
            )
            if df.empty:
                return pd.DataFrame()

            if (
                "close" not in df.columns
                or "high" not in df.columns
                or "low" not in df.columns
            ):
                return pd.DataFrame()

            prev_close = df["close"].shift(1)
            df["change_pct"] = ((df["close"] - prev_close) / prev_close * 100).round(2)

            conditions = [
                (df["close"] == df["high"]) & (df["change_pct"] >= 9.9),
                (df["close"] == df["low"]) & (df["change_pct"] <= -9.9),
            ]
            choices = ["涨停", "跌停"]
            df["limit_type"] = pd.Series(
                np.select(conditions, choices, default="正常"), index=df.index
            )

            limit_df = df[df["limit_type"] != "正常"].copy()
            if limit_df.empty:
                return pd.DataFrame(
                    columns=[
                        "date",
                        "symbol",
                        "close",
                        "change_pct",
                        "high",
                        "low",
                        "limit_type",
                        "limit_count",
                    ]
                )

            limit_df["symbol"] = self._normalize_symbol(symbol)

            result = limit_df.reset_index()[
                ["date", "symbol", "close", "change_pct", "high", "low", "limit_type"]
            ].copy()
            result = result.rename(columns={"date": "date"})

            return result
        except Exception as e:
            logger.error("get_limit_list failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_block_deal(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/block-deal", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "stockCode": "symbol",
                "tradingPrice": "price",
                "tradingAmount": "amount",
                "tradingVolume": "volume",
                "buyBranch": "buyer_broker",
                "sellBranch": "seller_broker",
                "discountRate": "premium_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            num_cols = ["price", "amount", "volume", "premium_rate"]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])

            # premium_rate: discount is negative premium
            if "premium_rate" in df.columns:
                df["premium_rate"] = -df["premium_rate"].abs()

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_block_deal failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_block_deal_summary(self, date) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"date": date}

            resp = self._query("cn/company/block-deal", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "stockCode": "symbol",
                "tradingPrice": "price",
                "tradingAmount": "amount",
                "tradingVolume": "volume",
                "buyBranch": "buy_branch",
                "sellBranch": "sell_branch",
                "discountRate": "discount_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            num_cols = ["price", "amount", "volume", "discount_rate"]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])

            return df.sort_index()
        except Exception as e:
            logger.error("get_block_deal_summary failed for %s: %s", date, e)
            return pd.DataFrame()

    def get_equity_pledge(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            _today = pd.Timestamp.today().strftime("%Y-%m-%d")
            _ten_years_ago = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                "%Y-%m-%d"
            )
            params = {
                "stockCode": code,
                "startDate": start_date or _ten_years_ago,
                "endDate": end_date or _today,
            }

            resp = self._query("cn/company/pledge", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "announce_date",
                "pledgor": "pledgor",
                "pledgee": "pledgee",
                "pledgeMatters": "pledge_matters",
                "pledgeSharesNature": "shares_nature",
                "pledgeAmount": "pledge_shares",
                "pledgePercentageOfTotalEquity": "pledge_ratio",
                "pledgeStartDate": "pledge_start_date",
                "pledgeEndDate": "pledge_end_date",
                "pledgeDischargeDate": "discharge_date",
                "pledgeDischargeExplanation": "discharge_explanation",
                "pledgeDischargeAmount": "discharge_amount",
                "isPledgeRepurchaseTransactions": "is_repurchase",
                "accumulatedPledgePercentageOfTotalEquity": "total_pledge_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "announce_date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "announce_date")
            num_cols = [
                "pledge_shares",
                "pledge_ratio",
                "discharge_amount",
                "total_pledge_ratio",
            ]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_equity_pledge failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_restricted_release(
        self, symbol: str | None = None, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            if not symbol:
                return pd.DataFrame()
            code = self._normalize_symbol(symbol)
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            params = {
                "stockCode": code,
                "startDate": start_date,
            }
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/equity-change", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            release_reasons = ["股权激励解禁", "定向增发解禁", "首发解禁", "配股解禁"]
            if "changeReason" in df.columns:
                df = df[df["changeReason"].isin(release_reasons)]

            if df.empty:
                return pd.DataFrame()

            col_map = {
                "date": "release_date",
                "stockCode": "symbol",
                "declarationDate": "declaration_date",
                "changeReason": "change_reason",
                "capitalization": "release_shares",
                "outstandingSharesAChangeRatio": "release_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "release_date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "release_date")
            num_cols = ["release_shares", "release_ratio"]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_restricted_release failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_goodwill_data(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            if isinstance(symbol, list):
                dfs = []
                codes = [self._normalize_symbol(s) for s in symbol]
                # fs/non_financial supports up to 100 stockCodes per call
                batch_size = 100
                for i in range(0, len(codes), batch_size):
                    batch = codes[i : i + batch_size]
                    params = {
                        "stockCodes": batch,
                        "metricsList": ["q.bs.g.t", "q.bs.ta.t", "q.bs.tl.t"],
                    }
                    if start_date:
                        params["startDate"] = start_date
                    if end_date:
                        params["endDate"] = end_date
                    if not start_date and not end_date:
                        params["date"] = "latest"

                    resp = self._query("cn/company/fs/non_financial", params)
                    if resp.get("code") == 1 and resp.get("data"):
                        batch_df = pd.json_normalize(resp["data"])
                        col_map = {
                            "date": "date",
                            "stockCode": "symbol",
                            "q.bs.g.t": "goodwill",
                            "q.bs.ta.t": "total_assets",
                            "q.bs.tl.t": "total_liabilities",
                        }
                        batch_df = batch_df.rename(
                            columns={
                                k: v
                                for k, v in col_map.items()
                                if k in batch_df.columns
                            }
                        )
                        dfs.append(batch_df)

                if not dfs:
                    return pd.DataFrame()
                df = pd.concat(dfs, ignore_index=True)
                if "date" not in df.columns:
                    return pd.DataFrame()
                df = self._set_datetime_index(df, "date")
                df = self._to_numeric_cols(
                    df, ["goodwill", "total_assets", "total_liabilities"]
                )
                if start_date:
                    df = df[df.index >= pd.Timestamp(start_date)]
                if end_date:
                    df = df[df.index <= pd.Timestamp(end_date)]
                return df.sort_index()

            code = self._normalize_symbol(symbol)
            params = {
                "stockCodes": [code],
                "metricsList": ["q.bs.g.t", "q.bs.ta.t", "q.bs.tl.t"],
            }
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date and not end_date:
                params["date"] = "latest"

            resp = self._query("cn/company/fs/non_financial", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "stockCode": "symbol",
                "q.bs.g.t": "goodwill",
                "q.bs.ta.t": "total_assets",
                "q.bs.tl.t": "total_liabilities",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            num_cols = ["goodwill", "total_assets", "total_liabilities"]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_goodwill_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_repurchase_data(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "stockCode": code,
                "startDate": start_date,
                "endDate": end_date,
                "types": ["gp"],
            }

            resp = self._query("cn/company/announcement", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.DataFrame(data)

            col_map = {
                "date": "date",
                "linkText": "title",
                "linkUrl": "url",
                "linkType": "link_type",
                "types": "announcement_types",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            return df.sort_index()
        except Exception as e:
            logger.error("get_repurchase_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_performance_forecast(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "stockCode": code,
                "startDate": start_date,
                "endDate": end_date,
                "types": ["fsfc"],
            }

            resp = self._query("cn/company/announcement", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.DataFrame(data)

            col_map = {
                "date": "date",
                "linkText": "title",
                "linkUrl": "url",
                "linkType": "link_type",
                "types": "announcement_types",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            return df.sort_index()
        except Exception as e:
            logger.error("get_performance_forecast failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_performance_express(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "stockCode": code,
                "startDate": start_date,
                "endDate": end_date,
                "types": ["fs"],
            }

            resp = self._query("cn/company/announcement", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.DataFrame(data)

            col_map = {
                "date": "date",
                "linkText": "title",
                "linkUrl": "url",
                "linkType": "link_type",
                "types": "announcement_types",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            return df.sort_index()
        except Exception as e:
            logger.error("get_performance_express failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_institutional_research(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        logger.warning("Lixinger does not support institutional research data")
        return pd.DataFrame()

    def get_concept_list(self) -> pd.DataFrame:
        known_concept_indices = [
            "884032",
            "884034",
            "884035",
            "884036",
            "884037",
            "884038",
            "884039",
            "884040",
            "884041",
            "884042",
            "884043",
            "884044",
            "884045",
            "884046",
            "884047",
            "884048",
            "884049",
            "884050",
            "884051",
            "884052",
            "884053",
            "884054",
            "884055",
            "884056",
            "884057",
            "884058",
            "884059",
            "884060",
            "884061",
            "884062",
            "884063",
            "884064",
            "884065",
            "884066",
            "884067",
            "884068",
            "884069",
            "884070",
            "884071",
            "884072",
            "884073",
            "884074",
            "884075",
            "884076",
            "884077",
            "884078",
            "884079",
            "884080",
            "884081",
            "884082",
            "884083",
            "884084",
            "884085",
            "884086",
            "884087",
            "884088",
            "884089",
            "884090",
            "884091",
            "884092",
            "884093",
            "884094",
            "884095",
            "884096",
            "884097",
            "884098",
            "884099",
            "884100",
            "884101",
            "884102",
            "884103",
            "884104",
            "884105",
            "884106",
            "884107",
            "884108",
            "884109",
            "884110",
            "884111",
            "884112",
            "884113",
            "884114",
            "884115",
            "884116",
            "884117",
            "884118",
            "884119",
            "884120",
            "884121",
            "884122",
            "884123",
            "884124",
            "884125",
            "884126",
            "884127",
            "884128",
            "884129",
            "884130",
        ]
        self._require_available()
        try:
            batch_size = 100
            all_concepts = []
            for i in range(0, len(known_concept_indices), batch_size):
                batch = known_concept_indices[i : i + batch_size]
                resp = self._query(
                    "cn/index/constituents", {"stockCodes": batch, "date": "latest"}
                )
                if resp.get("code") != 1:
                    continue
                data = resp.get("data", [])
                for item in data:
                    stock_code = item.get("stockCode", "")
                    if stock_code:
                        all_concepts.append(
                            {"concept_code": stock_code, "concept_name": stock_code}
                        )
            return pd.DataFrame(all_concepts)
        except Exception as e:
            logger.error("get_concept_list failed: %s", e)
            return pd.DataFrame()

    def get_concept_constituents(self, concept_code) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(concept_code)
            params = {"stockCodes": [code], "date": "latest"}

            resp = self._query("cn/index/constituents", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            for item in data:
                if item.get("stockCode") == code and "constituents" in item:
                    constituents = item["constituents"]
                    if isinstance(constituents, list) and constituents:
                        df = pd.json_normalize(constituents)
                        col_map = {
                            "stockCode": "symbol",
                            "areaCode": "area_code",
                            "market": "market",
                        }
                        df = df.rename(
                            columns={
                                k: v for k, v in col_map.items() if k in df.columns
                            }
                        )
                        return df

            return pd.DataFrame()
        except Exception as e:
            logger.error("get_concept_constituents failed for %s: %s", concept_code, e)
            return pd.DataFrame()

    def get_stock_industry(self, symbol) -> dict:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            resp = self._query("cn/company/industries", {"stockCode": code})
            if resp.get("code") != 1 or not resp.get("data"):
                return {}

            industries = resp["data"]
            result = {}
            for item in industries:
                source = item.get("source", "")
                if source in ("sw", "sw_2021", "cni"):
                    result["industry"] = item.get("name", "")
                    result["industry_code"] = item.get("stockCode", "")
                    result["source"] = source
                    break
            if not result and industries:
                result["industry"] = industries[0].get("name", "")
                result["industry_code"] = industries[0].get("stockCode", "")
                result["source"] = industries[0].get("source", "")
            return result
        except Exception as e:
            logger.error("get_stock_industry failed for %s: %s", symbol, e)
            return {}

    def get_name_history(self, symbol) -> pd.DataFrame:
        logger.warning("Lixinger does not support name history data")
        return pd.DataFrame()

    def get_st_stocks(self) -> list:
        self._require_available()
        try:
            all_stocks = []
            page = 1
            page_size = 100
            while True:
                params = {"page": page, "pageSize": page_size}
                resp = self._query("cn/company", params)
                if resp.get("code") != 1:
                    break
                data = resp.get("data", [])
                if not data:
                    break
                for item in data:
                    if item.get("specialTreatment"):
                        code = item.get("stockCode", "")
                        if code:
                            all_stocks.append(code)
                if len(data) < page_size:
                    break
                page += 1
            return all_stocks
        except Exception as e:
            logger.error("get_st_stocks failed: %s", e)
            return []

    def get_etf_list(self) -> pd.DataFrame:
        """ETF列表 - 使用 cn/fund API"""
        self._require_available()
        try:
            resp = self._query("cn/fund", {"pageIndex": 0})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "name": "name",
                "fundSecondLevel": "fund_type",
                "exchange": "exchange",
                "inceptionDate": "inception_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_etf_list failed: %s", e)
            return pd.DataFrame()

    def get_etf_hist(
        self, symbol, start_date=None, end_date=None, count=None
    ) -> pd.DataFrame:
        """ETF历史行情 - 使用 cn/fund/candlestick API"""
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/fund/candlestick", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
                "change": "change_pct",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" not in df.columns:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )
            return df
        except Exception as e:
            logger.error("get_etf_hist failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_nav(self, symbol, start_date=None, end_date=None) -> pd.DataFrame:
        """基金净值历史 - 使用 cn/fund/net-value API"""
        self._require_available()
        try:
            params = {"stockCode": symbol, "startDate": start_date or "2000-01-01"}
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/fund/net-value", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "netValue": "nav"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" not in df.columns:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["nav"])
            return df
        except Exception as e:
            logger.error("get_fund_nav failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_convert_bond_list(self) -> pd.DataFrame:
        """可转债列表 - 理杏仁不支持，返回空DataFrame"""
        return pd.DataFrame()

    def get_convert_bond_hist(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        """可转债历史 - 理杏仁不支持，返回空DataFrame"""
        return pd.DataFrame()

    def get_fund_portfolio(self, fund_code) -> pd.DataFrame:
        """基金持仓 - 使用 cn/fund/shareholdings API"""
        self._require_available()
        try:
            params = {"stockCode": fund_code, "startDate": "2000-01-01"}
            resp = self._query("cn/fund/shareholdings", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "stockCode": "stock_code",
                "stockAreaCode": "stock_area",
                "holdings": "holdings",
                "marketCap": "market_cap",
                "netValueRatio": "ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" not in df.columns:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["holdings", "market_cap", "ratio"])
            return df
        except Exception as e:
            logger.error("get_fund_portfolio failed for %s: %s", fund_code, e)
            return pd.DataFrame()

    def get_lof_list(self) -> pd.DataFrame:
        """LOF列表 - 使用 cn/fund API（LOF也在场内基金中）"""
        self._require_available()
        try:
            resp = self._query("cn/fund", {"pageIndex": 0})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "name": "name",
                "fundSecondLevel": "fund_type",
                "exchange": "exchange",
                "inceptionDate": "inception_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_lof_list failed: %s", e)
            return pd.DataFrame()

    def get_fund_list(self) -> pd.DataFrame:
        """全量公募基金列表 - 使用 cn/fund API"""
        self._require_available()
        try:
            resp = self._query("cn/fund", {"pageIndex": 0})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "name": "name",
                "fundSecondLevel": "fund_type",
                "exchange": "exchange",
                "inceptionDate": "inception_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_list failed: %s", e)
            return pd.DataFrame()

    def get_cpi_data(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": ["m.cpi.t"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/price-index", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "cpi" in col.lower():
                    col_map[col] = "cpi"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            if "cpi" in df.columns:
                df = self._to_numeric_cols(df, ["cpi"])

            return df
        except Exception as e:
            logger.error("get_cpi_data failed: %s", e)
            return pd.DataFrame()

    def get_ppi_data(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": ["m.ppi.t"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/price-index", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "ppi" in col.lower():
                    col_map[col] = "ppi"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            if "ppi" in df.columns:
                df = self._to_numeric_cols(df, ["ppi"])

            return df
        except Exception as e:
            logger.error("get_ppi_data failed: %s", e)
            return pd.DataFrame()

    def get_pmi_index(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": ["m.mi_pmi.t", "m.n_mi_pmi.t", "m.c_pmi.t"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/price-index", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "mi_pmi" in col.lower():
                    col_map[col] = "manufacturing_pmi"
                elif "n_mi_pmi" in col.lower():
                    col_map[col] = "non_manufacturing_pmi"
                elif "c_pmi" in col.lower():
                    col_map[col] = "composite_pmi"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            pmi_cols = [
                c
                for c in ["manufacturing_pmi", "non_manufacturing_pmi", "composite_pmi"]
                if c in df.columns
            ]
            if pmi_cols:
                df = self._to_numeric_cols(df, pmi_cols)

            return df
        except Exception as e:
            logger.error("get_pmi_index failed: %s", e)
            return pd.DataFrame()

    def get_m2_supply(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": ["m.m2.t"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/money-supply", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "m2" in col.lower():
                    col_map[col] = "m2"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            if "m2" in df.columns:
                df = self._to_numeric_cols(df, ["m2"])

            return df
        except Exception as e:
            logger.error("get_m2_supply failed: %s", e)
            return pd.DataFrame()

    def get_gdp(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": ["q.gdp.t"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/gdp", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "gdp" in col.lower():
                    col_map[col] = "gdp"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            if "gdp" in df.columns:
                df = self._to_numeric_cols(df, ["gdp"])

            return df
        except Exception as e:
            logger.error("get_gdp failed: %s", e)
            return pd.DataFrame()

    def get_gold_price(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": ["sge_pm_cny"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/gold-price", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "sge_pm_cny" in col.lower():
                    col_map[col] = "gold_price_cny"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            if "gold_price_cny" in df.columns:
                df = self._to_numeric_cols(df, ["gold_price_cny"])

            return df
        except Exception as e:
            logger.error("get_gold_price failed: %s", e)
            return pd.DataFrame()

    def get_crude_oil(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "us",
                "metricsList": ["wti_co_sp", "brent_co_sp"],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/crude-oil", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)
            if "date" not in df.columns:
                return pd.DataFrame()

            col_map = {}
            for col in df.columns:
                if "wti_co_sp" in col.lower():
                    col_map[col] = "wti_crude_oil"
                elif "brent_co_sp" in col.lower():
                    col_map[col] = "brent_crude_oil"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            df = self._set_datetime_index(df, "date")
            oil_cols = [
                c for c in ["wti_crude_oil", "brent_crude_oil"] if c in df.columns
            ]
            if oil_cols:
                df = self._to_numeric_cols(df, oil_cols)

            return df
        except Exception as e:
            logger.error("get_crude_oil failed: %s", e)
            return pd.DataFrame()

    def get_shibor_rate(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": [
                    "shibor_on",
                    "shibor_w1",
                    "shibor_w2",
                    "shibor_m1",
                    "shibor_m3",
                    "shibor_m6",
                    "shibor_m9",
                    "shibor_y1",
                ],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/interest-rates", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {"date": "date"}
            metric_map = {
                "shibor_on": "shibor_on",
                "shibor_w1": "shibor_1w",
                "shibor_w2": "shibor_2w",
                "shibor_m1": "shibor_1m",
                "shibor_m3": "shibor_3m",
                "shibor_m6": "shibor_6m",
                "shibor_m9": "shibor_9m",
                "shibor_y1": "shibor_1y",
            }
            for key, col_name in metric_map.items():
                for col in df.columns:
                    if key in col:
                        col_map[col] = col_name

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            shibor_cols = [
                c
                for c in [
                    "shibor_on",
                    "shibor_1w",
                    "shibor_2w",
                    "shibor_1m",
                    "shibor_3m",
                    "shibor_6m",
                    "shibor_9m",
                    "shibor_1y",
                ]
                if c in df.columns
            ]
            df = self._to_numeric_cols(df, shibor_cols)

            return df
        except Exception as e:
            logger.error("get_shibor_rate failed: %s", e)
            return pd.DataFrame()

    def get_social_financing(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": [
                    "m.sf.t",
                    "m.sf_rmbl.t",
                    "m.sf_fl.t",
                    "m.sf_el.t",
                    "m.sf_tl.t",
                    "m.sf_ubc.t",
                    "m.sf_nf_cb.t",
                    "m.sf_gb.t",
                    "m.sf_nfef_dsm.t",
                ],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/social-financing", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {"date": "date"}
            metric_map = {
                "m.sf.t": "total_social_financing",
                "m.sf_rmbl.t": "rmb_loan",
                "m.sf_fl.t": "foreign_currency_loan",
                "m.sf_el.t": "entrust_loan",
                "m.sf_tl.t": "trust_loan",
                "m.sf_ubc.t": "unaccepted_bill",
                "m.sf_nf_cb.t": "corporate_bond",
                "m.sf_gb.t": "government_bond",
                "m.sf_nfef_dsm.t": "equity_financing",
            }
            for key, col_name in metric_map.items():
                for col in df.columns:
                    if key in col:
                        col_map[col] = col_name

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            numeric_cols = [c for c in df.columns if c != "date"]
            df = self._to_numeric_cols(df, numeric_cols)

            return df
        except Exception as e:
            logger.error("get_social_financing failed: %s", e)
            return pd.DataFrame()

    def get_foreign_trade(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "areaCode": "cn",
                "metricsList": [
                    "m.tiae_rmb.t",
                    "m.te_rmb.t",
                    "m.ti_rmb.t",
                    "m.tiae_usd.t",
                    "m.te_usd.t",
                    "m.ti_usd.t",
                ],
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/foreign-trade", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {"date": "date"}
            metric_map = {
                "m.tiae_rmb.t": "total_trade_rmb",
                "m.te_rmb.t": "export_rmb",
                "m.ti_rmb.t": "import_rmb",
                "m.tiae_usd.t": "total_trade_usd",
                "m.te_usd.t": "export_usd",
                "m.ti_usd.t": "import_usd",
            }
            for key, col_name in metric_map.items():
                for col in df.columns:
                    if key in col:
                        col_map[col] = col_name

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            numeric_cols = [c for c in df.columns if c != "date"]
            df = self._to_numeric_cols(df, numeric_cols)

            return df
        except Exception as e:
            logger.error("get_foreign_trade failed: %s", e)
            return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=365)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            params = {
                "fromCurrency": "USD",
                "toCurrency": "CNY",
                "startDate": start_date,
                "endDate": end_date,
            }

            resp = self._query("macro/currency-exchange-rate", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {"date": "date"}
            for col in df.columns:
                if "usdToCny" in col.lower() or "usd_cny" in col.lower():
                    col_map[col] = "usd_cny"

            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            numeric_cols = [c for c in df.columns if c != "date"]
            df = self._to_numeric_cols(df, numeric_cols)

            return df
        except Exception as e:
            logger.error("get_currency_exchange_rate failed: %s", e)
            return pd.DataFrame()

    def get_macro_series(
        self, indicators, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            if not indicators:
                return pd.DataFrame()

            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")

            macro_configs = {
                "cpi": {"api": "macro/price-index", "metrics": ["m.cpi.t"]},
                "ppi": {"api": "macro/price-index", "metrics": ["m.ppi.t"]},
                "gdp": {"api": "macro/gdp", "metrics": ["gdp"]},
                "money_supply": {"api": "macro/money-supply", "metrics": ["m.m2.t"]},
                "social_financing": {
                    "api": "macro/social-financing",
                    "metrics": ["m.sf.t"],
                },
                "shibor": {
                    "api": "macro/interest-rates",
                    "metrics": ["shibor_on", "shibor_m3", "shibor_y1"],
                },
                "lpr": {"api": "macro/interest-rates", "metrics": ["lpr_y1", "lpr_y5"]},
                "deposit_rate": {
                    "api": "macro/interest-rates",
                    "metrics": ["rmb_bdirofi_y1"],
                },
                "loan_rate": {
                    "api": "macro/interest-rates",
                    "metrics": ["rmb_blrofi_wy1"],
                },
            }

            dfs = []
            for indicator in indicators:
                config = macro_configs.get(indicator.lower())
                if not config:
                    logger.warning(
                        "Unsupported macro indicator in get_macro_series: %s", indicator
                    )
                    continue

                params = {
                    "areaCode": "cn",
                    "metricsList": config["metrics"],
                    "startDate": start_date,
                    "endDate": end_date,
                }

                resp = self._query(config["api"], params)
                if resp.get("code") != 1:
                    continue

                data = resp.get("data", [])
                if not data:
                    continue

                df = pd.json_normalize(data)
                if "date" not in df.columns:
                    continue

                for col in df.columns:
                    if col != "date" and not col.startswith(indicator.lower()):
                        df = df.rename(
                            columns={col: f"{indicator.lower()}_{col.split('.')[-1]}"}
                        )

                df = self._set_datetime_index(df, "date")
                dfs.append(df)

            if not dfs:
                return pd.DataFrame()

            result = dfs[0]
            for df in dfs[1:]:
                result = result.join(df, how="outer")

            return result.sort_index()
        except Exception as e:
            logger.error("get_macro_series failed: %s", e)
            return pd.DataFrame()

    def get_top_shareholders(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/majority-shareholders", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "name": "shareholder_name",
                "holdings": "holding_shares",
                "property": "shareholder_type",
                "capitalization": "total_capital",
                "proportionOfCapitalization": "holding_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            # Add rank column if not present
            if "holding_shares" in df.columns and "rank" not in df.columns:
                df = df.sort_values("holding_shares", ascending=False)
                df["rank"] = range(1, len(df) + 1)

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["holding_shares", "total_capital", "holding_ratio", "rank"]
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_top_shareholders failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_top10_float_shareholders(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/nolimit-shareholders", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "name": "shareholder_name",
                "holdings": "holdings",
                "property": "property_type",
                "outstandingSharesA": "float_shares",
                "proportionOfOutstandingSharesA": "float_proportion",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["holdings", "float_shares", "float_proportion"]
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_top10_float_shareholders failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_institution_holdings(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/fund-shareholders", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "date",
                "fundCode": "institution_code",
                "name": "institution_name",
                "holdings": "holding_shares",
                "marketCap": "market_cap",
                "marketCapRank": "market_cap_rank",
                "netValueRatio": "net_value_ratio",
                "outstandingSharesA": "float_shares",
                "proportionOfCapitalization": "holding_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                [
                    "holding_shares",
                    "market_cap",
                    "market_cap_rank",
                    "net_value_ratio",
                    "float_shares",
                    "holding_ratio",
                ],
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_institution_holdings failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_shareholder_changes(
        self, symbol, start_date=None, end_date=None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date

            resp = self._query("cn/company/major-shareholders-shares-change", params)
            if resp.get("code") != 1:
                return pd.DataFrame()

            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()

            df = pd.json_normalize(data)

            col_map = {
                "date": "announce_date",
                "shareholderName": "shareholder",
                "changeQuantity": "change_shares",
                "sharesChangeRatio": "change_ratio",
                "priceFloor": "price_min",
                "priceCeiling": "price_max",
                "avgPrice": "avg_price",
                "quantityHeldAfterChange": "after_shares",
                "sharesHeldAfterChange": "proportion_after_change",
                "sharesChangeAmount": "change_amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )

            if "announce_date" not in df.columns:
                return pd.DataFrame()

            df = self._set_datetime_index(df, "announce_date")
            df = self._to_numeric_cols(
                df,
                [
                    "change_shares",
                    "change_ratio",
                    "price_min",
                    "price_max",
                    "avg_price",
                    "after_shares",
                    "proportion_after_change",
                    "change_amount",
                ],
            )

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error("get_shareholder_changes failed for %s: %s", symbol, e)
            return pd.DataFrame()

    # =========================================================================
    # 7. cn/company 扩展 API
    # =========================================================================

    def get_company_profile(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            codes = [self._normalize_symbol(s) for s in symbols]
            resp = self._query("cn/company/profile", {"stockCodes": codes})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            return pd.json_normalize(data)
        except Exception as e:
            logger.error("get_company_profile failed: %s", e)
            return pd.DataFrame()

    def get_operating_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/operating-data", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_operating_data failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_measures(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/measures", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_measures failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_company_inquiry(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/inquiry", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_company_inquiry failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_company_suppliers(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/suppliers", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_company_suppliers failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_company_customers(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/customers", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_company_customers failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_company_allotment(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/allotment", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "exDate": "ex_date",
                "allotmentRatio": "allotment_ratio",
                "allotmentPrice": "allotment_price",
                "allotmentShares": "allotment_shares",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["allotment_ratio", "allotment_price", "allotment_shares"]
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_company_allotment failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_company_indices(self, symbol: str, date: str | None = None) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if date:
                params["date"] = date
            resp = self._query("cn/company/indices", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "index_name",
                "areaCode": "area_code",
                "stockCode": "index_code",
                "source": "source",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_company_indices failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_company_mutual_market(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=365)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/company/mutual-market", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "shareholdings": "hold_shares",
                "shareholdingsMoney": "hold_amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["hold_shares", "hold_amount"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_company_mutual_market failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_operation_revenue_constitution(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/operation-revenue-constitution", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error(
                "get_operation_revenue_constitution failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_senior_executive_shares_change(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/senior-executive-shares-change", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "change_date",
                "name": "executive_name",
                "changeAmount": "change_shares",
                "changeReason": "change_reason",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "change_date" in df.columns:
                df = self._set_datetime_index(df, "change_date")
            df = self._to_numeric_cols(df, ["change_shares"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_senior_executive_shares_change failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_fund_collection_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/company/fund-collection-shareholders", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "marketCap": "market_cap",
                "name": "fund_company_name",
                "holdings": "holdings",
                "fundCollectionCode": "fund_collection_code",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["market_cap", "holdings"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_fund_collection_shareholders failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_company_hot_tr_dri(self, symbols: list[str]) -> pd.DataFrame:
        """分红再投入收益率 (A股)"""
        self._require_available()
        try:
            codes = [self._normalize_symbol(s) for s in symbols]
            resp = self._query("cn/company/hot/tr_dri", {"stockCodes": codes[:100]})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "p_r": "return",
                "cagr_p_r_fys": "return_ytd",
                "cagr_p_r_d7": "return_7d",
                "cagr_p_r_d14": "return_14d",
                "cagr_p_r_d30": "return_30d",
                "cagr_p_r_d60": "return_60d",
                "cagr_p_r_d90": "return_90d",
                "cagr_p_r_y1": "return_1y",
                "cagr_p_r_y3": "return_3y",
                "cagr_p_r_y5": "return_5y",
                "cagr_p_r_y10": "return_10y",
                "cagr_p_r_y20": "return_20y",
                "cagr_p_r_fs": "return_since_ipo",
                "p_r_fs": "total_return_since_ipo",
                "period_date": "period_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            num_cols = [
                c
                for c in col_map.values()
                if c not in ("symbol", "date", "period_date")
            ]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_company_hot_tr_dri failed: %s", e)
            return pd.DataFrame()

    # =========================================================================
    # 8. cn/fund 扩展 API
    # =========================================================================

    def get_fund_announcement(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/announcement", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.DataFrame(data)
            col_map = {
                "date": "date",
                "linkText": "title",
                "linkUrl": "url",
                "linkType": "link_type",
                "types": "types",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_announcement failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_asset_combination(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/asset-combination", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_fund_asset_combination failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_asset_industry_combination(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/asset-industry-combination", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error(
                "get_fund_asset_industry_combination failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_fund_dividend(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/dividend", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "exDate": "ex_date", "dividend": "dividend"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["dividend"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_dividend failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_drawdown(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        granularity: str = "y1",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "granularity": granularity}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/drawdown", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "value": "drawdown"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["drawdown"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_drawdown failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_exchange_traded_close_price(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/exchange-traded-close-price", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "open": "open",
                "close": "close",
                "low": "low",
                "high": "high",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["open", "close", "low", "high"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_fund_exchange_traded_close_price failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_fund_fees(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/fees", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "m_f_r": "management_fee_ratio",
                "m_f": "management_fee",
                "c_f_r": "custodian_fee_ratio",
                "c_f": "custodian_fee",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            num_cols = [
                "management_fee_ratio",
                "management_fee",
                "custodian_fee_ratio",
                "custodian_fee",
            ]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_fees failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_hot_f_nlacan(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund/hot/f_nlacan", {"stockCodes": [str(s) for s in symbols[:100]]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "f_c_d": "price_date",
                "f_c_c": "close",
                "f_c_cr": "close_change_pct",
                "f_c_a": "amount",
                "f_nv_eicpd": "nav_estimate_date",
                "f_nv_esnv": "nav_estimate_prev",
                "f_nv_esvd": "nav_estimate_prev_date",
                "f_nv_eicpcr": "nav_estimate_index_change",
                "f_nv_env": "nav_estimate",
                "f_nv_d": "nav_date",
                "f_nv": "nav",
                "f_nv_cr": "nav_change_pct",
                "f_pnv_pr": "premium_rate",
                "f_pnv_pr_avg_d5": "premium_avg_5d",
                "f_pnv_pr_avg_d10": "premium_avg_10d",
                "f_pnv_pr_avg_d20": "premium_avg_20d",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_hot_f_nlacan failed: %s", e)
            return pd.DataFrame()

    def get_fund_manager(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund/manager", {"stockCodes": [str(s) for s in symbols[:100]]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            return df
        except Exception as e:
            logger.error("get_fund_manager failed: %s", e)
            return pd.DataFrame()

    def get_fund_net_value_of_dividend_reinvestment(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/net-value-of-dividend-reinvestment", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "netValue": "nav_dividend_reinvest"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["nav_dividend_reinvest"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_fund_net_value_of_dividend_reinvestment failed for %s: %s",
                symbol,
                e,
            )
            return pd.DataFrame()

    def get_fund_profile(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund/profile", {"stockCodes": [str(s) for s in symbols[:100]]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "c_name": "custodian",
                "e_t_short_name": "short_name",
                "f_c_name": "fund_company",
                "inception_date": "inception_date",
                "op_mode": "operating_mode",
                "m_stock_code": "main_code",
                "investment_o": "investment_objective",
                "investment_s": "investment_strategy",
                "p_c_benchmark": "benchmark",
                "risk_r_c": "risk_return",
                "ipo_date": "listing_date",
                "s_f_stock_codes": "sub_fund_codes",
                "feeder_funds": "feeder_funds",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_profile failed: %s", e)
            return pd.DataFrame()

    def get_fund_shareholders_structure(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/shareholders-structure", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "h_a": "holder_count",
                "h_s_a": "avg_share_per_holder",
                "ins_h_s": "institution_shares",
                "ins_h_s_r": "institution_ratio",
                "ind_h_s": "individual_shares",
                "ind_h_s_r": "individual_ratio",
                "f_f_s": "feeder_fund_shares",
                "f_f_s_r": "feeder_fund_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            num_cols = [c for c in col_map.values() if c != "date"]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_shareholders_structure failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_shares(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/shares", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "s": "total_shares",
                "as": "total_asset_scale",
                "et_shares": "etf_shares",
                "et_as": "etf_asset_scale",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                ["total_shares", "total_asset_scale", "etf_shares", "etf_asset_scale"],
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_shares failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_split(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/split", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "splitRatio": "split_ratio"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["split_ratio"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_split failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_total_net_value(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/total-net-value", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "totalNetValue": "total_net_value"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["total_net_value"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_total_net_value failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_turnover_rate(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund/turnover-rate", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "value": "turnover_rate"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["turnover_rate"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_turnover_rate failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_company(self, stock_codes: list[str] | None = None) -> pd.DataFrame:
        self._require_available()
        try:
            params = {}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("cn/fund-company", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "code",
                "inceptionDate": "inception_date",
                "fundsNum": "fund_count",
                "assetScale": "asset_scale",
                "fundCollectionType": "type",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_company failed: %s", e)
            return pd.DataFrame()

    def get_fund_company_asset_scale(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund-company/asset-scale", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "equityAssetScale": "equity_scale",
                "hybridAssetScale": "hybrid_scale",
                "qdiiAssetScale": "qdii_scale",
                "bondAssetScale": "bond_scale",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["equity_scale", "hybrid_scale", "qdii_scale", "bond_scale"]
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_company_asset_scale failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_company_fund_list(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund-company/fund-list",
                {"stockCodes": [str(s) for s in symbols[:100]]},
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            return pd.json_normalize(data)
        except Exception as e:
            logger.error("get_fund_company_fund_list failed: %s", e)
            return pd.DataFrame()

    def get_fund_company_fund_manager_list(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund-company/fund-manager-list",
                {"stockCodes": [str(s) for s in symbols[:100]]},
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            return pd.json_normalize(data)
        except Exception as e:
            logger.error("get_fund_company_fund_manager_list failed: %s", e)
            return pd.DataFrame()

    def get_fund_company_hot_fc_as(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund-company/hot/fc_as",
                {"stockCodes": [str(s) for s in symbols[:100]]},
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "fc_as_d": "date",
                "fc_as": "total_asset_scale",
                "fc_nb_as": "non_bond_scale",
                "fc_h_as": "hybrid_scale",
                "fc_e_as": "equity_scale",
                "fc_q_as": "qdii_scale",
                "fc_b_as": "bond_scale",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_company_hot_fc_as failed: %s", e)
            return pd.DataFrame()

    def get_fund_company_shareholdings(
        self,
        symbol: str,
        market: str = "a",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "market": market}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund-company/shareholdings", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "holdings": "holdings",
                "marketCap": "market_cap",
                "stockCode": "symbol",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["holdings", "market_cap"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_company_shareholdings failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_manager_info(
        self, stock_codes: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("cn/fund-manager", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "birthYear": "birth_year",
                "resume": "resume",
                "stockCode": "code",
                "gender": "gender",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_manager_info failed: %s", e)
            return pd.DataFrame()

    def get_fund_manager_hot_fmp(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund-manager/hot/fmp",
                {"stockCodes": [str(s) for s in symbols[:100]]},
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "fm_p_r_d": "date",
                "fm_p_r_fys": "return_ytd",
                "fm_p_r_m1": "return_1m",
                "fm_p_r_m3": "return_3m",
                "fm_p_r_m6": "return_6m",
                "fm_p_r_y1": "return_1y",
                "fm_p_r_y3": "return_3y",
                "fm_p_r_y5": "return_5y",
                "fm_p_r_y10": "return_10y",
                "fm_cagr_p_r_fs": "return_cagr",
                "fm_p_r_fys_rp": "rank_ytd",
                "fm_p_r_m1_rp": "rank_1m",
                "fm_p_r_m3_rp": "rank_3m",
                "fm_p_r_m6_rp": "rank_6m",
                "fm_p_r_y1_rp": "rank_1y",
                "fm_p_r_y3_rp": "rank_3y",
                "fm_p_r_y5_rp": "rank_5y",
                "fm_p_r_y10_rp": "rank_10y",
                "fm_cagr_p_r_fs_rp": "rank_cagr",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_fund_manager_hot_fmp failed: %s", e)
            return pd.DataFrame()

    def get_fund_manager_management_funds(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/fund-manager/management-funds",
                {"stockCodes": [str(s) for s in symbols[:100]]},
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            return pd.json_normalize(data)
        except Exception as e:
            logger.error("get_fund_manager_management_funds failed: %s", e)
            return pd.DataFrame()

    def get_fund_manager_profit_ratio(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund-manager/profit-ratio", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "startDate": "start_date", "value": "value"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["value"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_manager_profit_ratio failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_fund_manager_shareholdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/fund-manager/shareholdings", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "marketCap": "market_cap",
                "holdings": "holdings",
                "holdingsToCcRatio": "holdings_ratio",
                "stockCode": "symbol",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["market_cap", "holdings", "holdings_ratio"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_fund_manager_shareholdings failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_hot_mm_ha(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            codes = [self._normalize_symbol(s) for s in symbols]
            resp = self._query("cn/index/hot/mm_ha", {"stockCodes": codes[:100]})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "cpc": "change_pct",
                "mm_sha": "hold_amount",
                "mm_sha_mc_r": "hold_market_cap_ratio",
                "mm_sh_nba_q1": "net_buy_q1",
                "mm_sh_nba_q2": "net_buy_q2",
                "mm_sh_nba_q3": "net_buy_q3",
                "mm_sh_nba_q4": "net_buy_q4",
                "mm_sha_mc_rc_q1": "hold_change_q1",
                "mm_sha_mc_rc_q2": "hold_change_q2",
                "mm_sha_mc_rc_q3": "hold_change_q3",
                "mm_sha_mc_rc_q4": "hold_change_q4",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_index_hot_mm_ha failed: %s", e)
            return pd.DataFrame()

    def get_index_constituent_weightings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/index/constituent-weightings", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "stockCode": "symbol", "weighting": "weight"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["weight"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_index_constituent_weightings failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_index_drawdown(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        granularity: str = "y",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code, "granularity": granularity}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/index/drawdown", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "value": "drawdown"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["drawdown"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_index_drawdown failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_tracking_fund(self, symbol: str) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            resp = self._query("cn/index/tracking-fund", {"stockCode": code})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "symbol",
                "shortName": "short_name",
                "areaCode": "area_code",
                "market": "market",
                "exchange": "exchange",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_index_tracking_fund failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_index_margin_trading(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            code = self._normalize_symbol(symbol)
            params = {"stockCode": code}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=90)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/index/margin-trading-and-securities-lending", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "financingBalance": "margin_balance",
                "securitiesBalance": "short_balance",
                "financingBalanceToMarketCap": "margin_market_cap_ratio",
                "securitiesBalanceToMarketCap": "short_market_cap_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                [
                    "margin_balance",
                    "short_balance",
                    "margin_market_cap_ratio",
                    "short_market_cap_ratio",
                ],
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_index_margin_trading failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_industry_info(
        self,
        source: str = "sw_2021",
        level: str | None = "one",
        stock_codes: list[str] | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"source": source}
            if level:
                params["level"] = level
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("cn/industry", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "code",
                "name": "name",
                "launchDate": "launch_date",
                "areaCode": "area_code",
                "market": "market",
                "fsTableType": "fs_table_type",
                "level": "level",
                "source": "source",
                "currency": "currency",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_industry_info failed: %s", e)
            return pd.DataFrame()

    def get_industry_constituents_sw_2021(
        self, stock_codes: list[str] | None = None, date: str = "latest"
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"date": date}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("cn/industry/constituents/sw_2021", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            results = []
            for item in data:
                idx_code = item.get("stockCode", "")
                for c in item.get("constituents", []):
                    if isinstance(c, dict):
                        results.append(
                            {
                                "index_code": idx_code,
                                "symbol": c.get("stockCode", ""),
                                "area_code": c.get("areaCode", ""),
                                "market": c.get("market", ""),
                            }
                        )
            if not results:
                return pd.DataFrame()
            return pd.DataFrame(results)
        except Exception as e:
            logger.error("get_industry_constituents_sw_2021 failed: %s", e)
            return pd.DataFrame()

    def get_industry_fs_sw_2021_hybrid(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/industry/fs/sw_2021/hybrid", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_industry_fs_sw_2021_hybrid failed: %s", e)
            return pd.DataFrame()

    def get_industry_fundamental_sw_2021(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("cn/industry/fundamental/sw_2021", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_industry_fundamental_sw_2021 failed: %s", e)
            return pd.DataFrame()

    def get_industry_hot_mm_ha_sw_2021(self, stock_codes: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "cn/industry/hot/mm_ha/sw_2021", {"stockCodes": stock_codes[:100]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "mm_sha": "hold_amount",
                "mm_sha_mc_r": "hold_market_cap_ratio",
                "mm_sh_nba_q1": "net_buy_q1",
                "mm_sh_nba_q2": "net_buy_q2",
                "mm_sh_nba_q3": "net_buy_q3",
                "mm_sh_nba_q4": "net_buy_q4",
                "mm_sha_mc_rc_q1": "hold_change_q1",
                "mm_sha_mc_rc_q2": "hold_change_q2",
                "mm_sha_mc_rc_q3": "hold_change_q3",
                "mm_sha_mc_rc_q4": "hold_change_q4",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_industry_hot_mm_ha_sw_2021 failed: %s", e)
            return pd.DataFrame()

    def get_industry_margin_trading_sw_2021(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=90)
                ).strftime("%Y-%m-%d")
            resp = self._query(
                "cn/industry/margin-trading-and-securities-lending/sw_2021", params
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "financingBalance": "margin_balance",
                "securitiesBalance": "short_balance",
                "financingBalanceToMarketCap": "margin_market_cap_ratio",
                "securitiesBalanceToMarketCap": "short_market_cap_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                [
                    "margin_balance",
                    "short_balance",
                    "margin_market_cap_ratio",
                    "short_market_cap_ratio",
                ],
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_industry_margin_trading_sw_2021 failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_industry_mutual_market_sw_2021(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=365)
                ).strftime("%Y-%m-%d")
            resp = self._query("cn/industry/mutual-market/sw_2021", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "shareholdingsMoney": "hold_amount",
                "shareholdingsMoneyToMarketCap": "hold_amount_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["hold_amount", "hold_amount_ratio"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_industry_mutual_market_sw_2021 failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    # =========================================================================
    # 9. hk/company API
    # =========================================================================

    def get_hk_stock_info(
        self, stock_codes: list[str] | None = None, page_index: int = 0
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"pageIndex": page_index}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("hk/company", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "symbol",
                "areaCode": "area_code",
                "market": "market",
                "exchange": "exchange",
                "fsTableType": "fs_table_type",
                "ipoDate": "list_date",
                "delistedDate": "delist_date",
                "sharesPerLot": "shares_per_lot",
                "stockCodeA": "a_share_code",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_stock_info failed: %s", e)
            return pd.DataFrame()

    def get_hk_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        adjust: str = "lxr_fc_rights",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "type": adjust}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/company/candlestick", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "open": "open",
                "close": "close",
                "high": "high",
                "low": "low",
                "volume": "volume",
                "amount": "amount",
                "change": "change_pct",
                "to_r": "turnover_rate",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df,
                [
                    "open",
                    "close",
                    "high",
                    "low",
                    "volume",
                    "amount",
                    "change_pct",
                    "turnover_rate",
                ],
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_daily failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_dividend(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/dividend", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "content": "content",
                "bonusSharesFromProfit": "stock_dividend",
                "bonusSharesFromCapitalReserve": "stock_split",
                "dividend": "cash_dividend",
                "currency": "currency",
                "dividendAmount": "dividend_amount_hkd",
                "annualNetProfit": "annual_net_profit",
                "annualNetProfitDividendRatio": "dividend_ratio",
                "registerDate": "register_date",
                "exDate": "ex_date",
                "paymentDate": "payment_date",
                "fsEndDate": "fs_end_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            num_cols = [
                "stock_dividend",
                "stock_split",
                "cash_dividend",
                "dividend_amount_hkd",
                "annual_net_profit",
                "dividend_ratio",
            ]
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_dividend failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_allotment(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/allotment", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "exDate": "ex_date",
                "currency": "currency",
                "allotmentRatio": "allotment_ratio",
                "allotmentPrice": "allotment_price",
                "allotmentShares": "allotment_shares",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["allotment_ratio", "allotment_price", "allotment_shares"]
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_allotment failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_announcement(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/announcement", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.DataFrame(data)
            col_map = {
                "date": "date",
                "linkText": "title",
                "linkUrl": "url",
                "linkType": "link_type",
                "types": "types",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_announcement failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_employee(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/employee", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_employee failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_equity_change(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/equity-change", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "capitalization": "total_shares",
                "capitalizationH": "h_shares",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["total_shares", "h_shares"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_equity_change failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_fs_non_financial(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/company/fs/non_financial", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_fs_non_financial failed: %s", e)
            return pd.DataFrame()

    def get_hk_fundamental_non_financial(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/company/fundamental/non_financial", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_fundamental_non_financial failed: %s", e)
            return pd.DataFrame()

    def get_hk_company_hot_tr_dri(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "hk/company/hot/tr_dri", {"stockCodes": [str(s) for s in symbols[:100]]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "p_r": "return",
                "cagr_p_r_fys": "return_ytd",
                "cagr_p_r_d7": "return_7d",
                "cagr_p_r_d14": "return_14d",
                "cagr_p_r_d30": "return_30d",
                "cagr_p_r_d60": "return_60d",
                "cagr_p_r_d90": "return_90d",
                "cagr_p_r_y1": "return_1y",
                "cagr_p_r_y3": "return_3y",
                "cagr_p_r_y5": "return_5y",
                "cagr_p_r_y10": "return_10y",
                "cagr_p_r_fs": "return_since_ipo",
                "period_date": "period_date",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_company_hot_tr_dri failed: %s", e)
            return pd.DataFrame()

    def get_hk_company_indices(
        self, symbol: str, date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if date:
                params["date"] = date
            resp = self._query("hk/company/indices", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "index_name",
                "areaCode": "area_code",
                "stockCode": "index_code",
                "source": "source",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_company_indices failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_company_industries(
        self, symbol: str, date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if date:
                params["date"] = date
            resp = self._query("hk/company/industries", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "industry_name",
                "areaCode": "area_code",
                "stockCode": "industry_code",
                "source": "source",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_company_industries failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_latest_shareholders(self, symbol: str) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query("hk/company/latest-shareholders", {"stockCode": symbol})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            return pd.json_normalize(data)
        except Exception as e:
            logger.error("get_hk_latest_shareholders failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_mutual_market(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=365)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/mutual-market", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"shareholdings": "holdings"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_mutual_market failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_operation_revenue_constitution(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/operation-revenue-constitution", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error(
                "get_hk_operation_revenue_constitution failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_hk_company_profile(self, symbols: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "hk/company/profile", {"stockCodes": [str(s) for s in symbols[:100]]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "listingDate": "listing_date",
                "chairman": "chairman",
                "classAdescription": "class_a_desc",
                "classBdescription": "class_b_desc",
                "capitalStructureClassA": "capital_a",
                "capitalStructureClassB": "capital_b",
                "fiscalYearEnd": "fiscal_year_end",
                "summary": "summary",
                "listingCategory": "listing_category",
                "registrar": "registrar",
                "website": "website",
                "registeredAddress": "registered_address",
                "officeAddress": "office_address",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_company_profile failed: %s", e)
            return pd.DataFrame()

    def get_hk_repurchase(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/repurchase", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "methodOfRepurchase": "method",
                "highestPrice": "highest_price",
                "lowestPrice": "lowest_price",
                "avgPrice": "avg_price",
                "num": "shares",
                "totalPaid": "total_amount",
                "numPurchasedInYearSinceResolution": "year_total_shares",
                "ratioPurchasedSinceResolution": "ratio_shares",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            num_cols = [
                "highest_price",
                "lowest_price",
                "avg_price",
                "shares",
                "total_amount",
                "year_total_shares",
                "ratio_shares",
            ]
            df = self._to_numeric_cols(df, [c for c in num_cols if c in df.columns])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_repurchase failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_shareholders_equity_change(
        self,
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        symbol: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {}
            if symbol:
                params["stockCode"] = symbol
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/company/shareholders-equity-change", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            return pd.json_normalize(data)
        except Exception as e:
            logger.error("get_hk_shareholders_equity_change failed: %s", e)
            return pd.DataFrame()

    def get_hk_short_selling(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/short-selling", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "shares": "short_shares",
                "shareMoney": "short_amount",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["short_shares", "short_amount"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_short_selling failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_split(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/split", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "exDate": "ex_date",
                "content": "content",
                "splitRatio": "split_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["split_ratio"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_split failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_fund_collection_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/fund-collection-shareholders", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "marketCap": "market_cap",
                "name": "name",
                "holdings": "holdings",
                "fundCollectionCode": "fund_collection_code",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["market_cap", "holdings"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_hk_fund_collection_shareholders failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    def get_hk_fund_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/company/fund-shareholders", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "fundCode": "fund_code",
                "marketCap": "market_cap",
                "marketCapRank": "market_cap_rank",
                "holdings": "holdings",
                "netValueRatio": "net_value_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["market_cap", "market_cap_rank", "holdings", "net_value_ratio"]
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_fund_shareholders failed for %s: %s", symbol, e)
            return pd.DataFrame()

    # =========================================================================
    # 10. hk/index & hk/industry API
    # =========================================================================

    def get_hk_index_info(self, stock_codes: list[str] | None = None) -> pd.DataFrame:
        self._require_available()
        try:
            params = {}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("hk/index", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "code",
                "areaCode": "area_code",
                "market": "market",
                "fsTableType": "fs_table_type",
                "source": "source",
                "currency": "currency",
                "series": "series",
                "launchDate": "launch_date",
                "rebalancingFrequency": "rebalancing_freq",
                "caculationMethod": "calc_method",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_index_info failed: %s", e)
            return pd.DataFrame()

    def get_hk_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        price_type: str = "normal",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "type": price_type}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/index/candlestick", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "open": "open",
                "close": "close",
                "high": "high",
                "low": "low",
                "volume": "volume",
                "amount": "amount",
                "change": "change_pct",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "close", "high", "low", "volume", "amount", "change_pct"]
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_index_daily failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_index_constituents(
        self, stock_codes: list[str] | None = None, date: str = "latest"
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"date": date}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("hk/index/constituents", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            results = []
            for item in data:
                idx_code = item.get("stockCode", "")
                for c in item.get("constituents", []):
                    if isinstance(c, dict):
                        results.append(
                            {
                                "index_code": idx_code,
                                "symbol": c.get("stockCode", ""),
                                "area_code": c.get("areaCode", ""),
                                "market": c.get("market", ""),
                            }
                        )
            if not results:
                return pd.DataFrame()
            return pd.DataFrame(results)
        except Exception as e:
            logger.error("get_hk_index_constituents failed: %s", e)
            return pd.DataFrame()

    def get_hk_index_drawdown(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        granularity: str = "y",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "granularity": granularity}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/index/drawdown", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "value": "drawdown"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["drawdown"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_index_drawdown failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_index_fs_hybrid(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/index/fs/hybrid", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_index_fs_hybrid failed: %s", e)
            return pd.DataFrame()

    def get_hk_index_fundamental(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/index/fundamental", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_index_fundamental failed: %s", e)
            return pd.DataFrame()

    def get_hk_index_mutual_market(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=365)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/index/mutual-market", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "shareholdingsMoney": "hold_amount",
                "shareholdingsMoneyToMarketCap": "hold_amount_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["hold_amount", "hold_amount_ratio"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_hk_index_mutual_market failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_index_tracking_fund(self, symbol: str) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query("hk/index/tracking-fund", {"stockCode": symbol})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "symbol",
                "shortName": "short_name",
                "areaCode": "area_code",
                "market": "market",
                "exchange": "exchange",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_index_tracking_fund failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_hk_industry_info(
        self,
        source: str = "hsi",
        level: str | None = "one",
        stock_codes: list[str] | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"source": source}
            if level:
                params["level"] = level
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("hk/industry", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "code",
                "name": "name",
                "launchDate": "launch_date",
                "areaCode": "area_code",
                "market": "market",
                "fsTableType": "fs_table_type",
                "level": "level",
                "source": "source",
                "currency": "currency",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_industry_info failed: %s", e)
            return pd.DataFrame()

    def get_hk_industry_constituents_hsi(
        self, stock_codes: list[str] | None = None, date: str = "latest"
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"date": date}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("hk/industry/constituents/hsi", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            results = []
            for item in data:
                idx_code = item.get("stockCode", "")
                for c in item.get("constituents", []):
                    if isinstance(c, dict):
                        results.append(
                            {
                                "index_code": idx_code,
                                "symbol": c.get("stockCode", ""),
                                "area_code": c.get("areaCode", ""),
                                "market": c.get("market", ""),
                            }
                        )
            if not results:
                return pd.DataFrame()
            return pd.DataFrame(results)
        except Exception as e:
            logger.error("get_hk_industry_constituents_hsi failed: %s", e)
            return pd.DataFrame()

    def get_hk_industry_fs_hsi_hybrid(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/industry/fs/hsi/hybrid", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_industry_fs_hsi_hybrid failed: %s", e)
            return pd.DataFrame()

    def get_hk_industry_fundamental_hsi(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("hk/industry/fundamental/hsi", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_hk_industry_fundamental_hsi failed: %s", e)
            return pd.DataFrame()

    def get_hk_industry_hot_mm_ah_hsi(self, stock_codes: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "hk/industry/hot/mm_ah/hsi", {"stockCodes": stock_codes[:100]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "mm_sha": "hold_amount",
                "mm_sha_mc_r": "hold_market_cap_ratio",
                "mm_sh_nba_d1": "net_buy_d1",
                "mm_sh_nba_d5": "net_buy_d5",
                "mm_sh_nba_d20": "net_buy_d20",
                "mm_sh_nba_d60": "net_buy_d60",
                "mm_sh_nba_d120": "net_buy_d120",
                "mm_sh_nba_d240": "net_buy_d240",
                "mm_sh_nba_ys": "net_buy_ytd",
                "mm_sha_mc_rc_d1": "hold_change_d1",
                "mm_sha_mc_rc_d5": "hold_change_d5",
                "mm_sha_mc_rc_d20": "hold_change_d20",
                "mm_sha_mc_rc_d60": "hold_change_d60",
                "mm_sha_mc_rc_d120": "hold_change_d120",
                "mm_sha_mc_rc_d240": "hold_change_d240",
                "mm_sha_mc_rc_ys": "hold_change_ytd",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_hk_industry_hot_mm_ah_hsi failed: %s", e)
            return pd.DataFrame()

    def get_hk_industry_mutual_market_hsi(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=365)
                ).strftime("%Y-%m-%d")
            resp = self._query("hk/industry/mutual-market/hsi", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "shareholdingsMoney": "hold_amount",
                "shareholdingsMoneyToMarketCap": "hold_amount_ratio",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["hold_amount", "hold_amount_ratio"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error(
                "get_hk_industry_mutual_market_hsi failed for %s: %s", symbol, e
            )
            return pd.DataFrame()

    # =========================================================================
    # 11. macro 扩展 API
    # =========================================================================

    def _macro_query(
        self,
        api_suffix: str,
        area_code: str,
        metrics_list: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        if not start_date:
            start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                "%Y-%m-%d"
            )
        if not end_date:
            end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
        params = {
            "areaCode": area_code,
            "metricsList": metrics_list,
            "startDate": start_date,
            "endDate": end_date,
        }
        resp = self._query(api_suffix, params)
        if resp.get("code") != 1:
            return pd.DataFrame()
        data = resp.get("data", [])
        if not data:
            return pd.DataFrame()
        df = pd.json_normalize(data)
        if "date" in df.columns:
            df = self._set_datetime_index(df, "date")
        numeric_cols = [c for c in df.columns if c != "date"]
        df = self._to_numeric_cols(df, numeric_cols)
        return df.sort_index() if not df.empty else df

    def get_bop(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/bop",
                "cn",
                metrics_list or ["m.bop_cura.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_bop failed: %s", e)
            return pd.DataFrame()

    def get_central_bank_balance_sheet(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/central-bank-balance-sheet",
                "cn",
                metrics_list or ["m.t_a.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_central_bank_balance_sheet failed: %s", e)
            return pd.DataFrame()

    def get_credit_securities_account(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/credit-securities-account",
                "cn",
                metrics_list or ["ncsa"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_credit_securities_account failed: %s", e)
            return pd.DataFrame()

    def get_domestic_debt_securities(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/domestic-debt-securities",
                "cn",
                metrics_list or ["m.gs_i.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_domestic_debt_securities failed: %s", e)
            return pd.DataFrame()

    def get_domestic_trade(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/domestic-trade",
                "cn",
                metrics_list or ["m.src.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_domestic_trade failed: %s", e)
            return pd.DataFrame()

    def get_energy(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/energy", "cn", metrics_list or ["m.ep.t"], start_date, end_date
            )
        except Exception as e:
            logger.error("get_energy failed: %s", e)
            return pd.DataFrame()

    def get_foreign_assets(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/foreign-assets",
                "cn",
                metrics_list or ["m.f_e.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_foreign_assets failed: %s", e)
            return pd.DataFrame()

    def get_industrialization(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/industrialization",
                "cn",
                metrics_list or ["m.adsietp.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_industrialization failed: %s", e)
            return pd.DataFrame()

    def get_investment_in_fixed_assets(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/investment-in-fixed-assets",
                "cn",
                metrics_list or ["m.fai_ef.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_investment_in_fixed_assets failed: %s", e)
            return pd.DataFrame()

    def get_investor(
        self,
        start_date=None,
        end_date=None,
        granularity: str = "m",
        metrics_list: list[str] | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
            params = {
                "areaCode": "cn",
                "metricsList": metrics_list or ["ni"],
                "startDate": start_date,
                "endDate": end_date,
                "granularity": granularity,
            }
            resp = self._query("macro/investor", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_investor failed: %s", e)
            return pd.DataFrame()

    def get_leverage_ratio(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/leverage-ratio",
                "cn",
                metrics_list or ["lr_h"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_leverage_ratio failed: %s", e)
            return pd.DataFrame()

    def get_national_debt(
        self,
        area_code: str = "cn",
        start_date=None,
        end_date=None,
        metrics_list: list[str] | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/national-debt",
                area_code,
                metrics_list or ["tcm_y10"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_national_debt failed: %s", e)
            return pd.DataFrame()

    def get_natural_gas(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/natural-gas", "us", ["hh_ng_sp"], start_date, end_date
            )
        except Exception as e:
            logger.error("get_natural_gas failed: %s", e)
            return pd.DataFrame()

    def get_non_ferrous_metals(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/non-ferrous-metals",
                "us",
                metrics_list or ["l_cu_p"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_non_ferrous_metals failed: %s", e)
            return pd.DataFrame()

    def get_official_reserve_assets(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/official-reserve-assets",
                "cn",
                metrics_list or ["m.ora.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_official_reserve_assets failed: %s", e)
            return pd.DataFrame()

    def get_petroleum(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/petroleum",
                "us",
                metrics_list or ["y.w_petaol_sto.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_petroleum failed: %s", e)
            return pd.DataFrame()

    def get_platinum_price(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/platinum-price", "us", ["pl_usd"], start_date, end_date
            )
        except Exception as e:
            logger.error("get_platinum_price failed: %s", e)
            return pd.DataFrame()

    def get_population(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/population",
                "cn",
                metrics_list or ["y.tp.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_population failed: %s", e)
            return pd.DataFrame()

    def get_real_estate(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/real-estate",
                "cn",
                metrics_list or ["m.rei.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_real_estate failed: %s", e)
            return pd.DataFrame()

    def get_required_reserves(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/required-reserves",
                "cn",
                metrics_list or ["lfi_drr"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_required_reserves failed: %s", e)
            return pd.DataFrame()

    def get_rmb_deposits(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/rmb-deposits",
                "cn",
                metrics_list or ["m.rmb_d.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_rmb_deposits failed: %s", e)
            return pd.DataFrame()

    def get_rmb_loans(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/rmb-loans",
                "cn",
                metrics_list or ["m.rmb_l.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_rmb_loans failed: %s", e)
            return pd.DataFrame()

    def get_rmb_index(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
            resp = self._query(
                "macro/rmbidx", {"startDate": start_date, "endDate": end_date}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_rmb_index failed: %s", e)
            return pd.DataFrame()

    def get_silver_price(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/silver-price", "us", ["si_eur"], start_date, end_date
            )
        except Exception as e:
            logger.error("get_silver_price failed: %s", e)
            return pd.DataFrame()

    def get_stamp_duty(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/stamp-duty",
                "cn",
                metrics_list or ["sdsha"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_stamp_duty failed: %s", e)
            return pd.DataFrame()

    def get_traffic_transportation(
        self, start_date=None, end_date=None, metrics_list: list[str] | None = None
    ) -> pd.DataFrame:
        self._require_available()
        try:
            return self._macro_query(
                "macro/traffic-transportation",
                "cn",
                metrics_list or ["m.rfv.t"],
                start_date,
                end_date,
            )
        except Exception as e:
            logger.error("get_traffic_transportation failed: %s", e)
            return pd.DataFrame()

    def get_usd_index(self, start_date=None, end_date=None) -> pd.DataFrame:
        self._require_available()
        try:
            if not start_date:
                start_date = (pd.Timestamp.today() - pd.Timedelta(days=3650)).strftime(
                    "%Y-%m-%d"
                )
            if not end_date:
                end_date = pd.Timestamp.today().strftime("%Y-%m-%d")
            resp = self._query(
                "macro/usdx", {"startDate": start_date, "endDate": end_date}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_usd_index failed: %s", e)
            return pd.DataFrame()

    # =========================================================================
    # 12. us/index API
    # =========================================================================

    def get_us_index_info(self, stock_codes: list[str] | None = None) -> pd.DataFrame:
        self._require_available()
        try:
            params = {}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("us/index", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "code",
                "areaCode": "area_code",
                "market": "market",
                "fsTableType": "fs_table_type",
                "source": "source",
                "currency": "currency",
                "series": "series",
                "launchDate": "launch_date",
                "rebalancingFrequency": "rebalancing_freq",
                "caculationMethod": "calc_method",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_us_index_info failed: %s", e)
            return pd.DataFrame()

    def get_us_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        price_type: str = "normal",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "type": price_type}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("us/index/candlestick", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "date": "date",
                "open": "open",
                "close": "close",
                "high": "high",
                "low": "low",
                "volume": "volume",
                "amount": "amount",
                "change": "change_pct",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "close", "high", "low", "volume", "amount", "change_pct"]
            )
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_us_index_daily failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_us_index_constituents(
        self, stock_codes: list[str] | None = None, date: str = "latest"
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"date": date}
            if stock_codes:
                params["stockCodes"] = stock_codes[:100]
            resp = self._query("us/index/constituents", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            results = []
            for item in data:
                idx_code = item.get("stockCode", "")
                for c in item.get("constituents", []):
                    if isinstance(c, dict):
                        results.append(
                            {
                                "index_code": idx_code,
                                "symbol": c.get("stockCode", ""),
                                "area_code": c.get("areaCode", ""),
                                "market": c.get("market", ""),
                            }
                        )
            if not results:
                return pd.DataFrame()
            return pd.DataFrame(results)
        except Exception as e:
            logger.error("get_us_index_constituents failed: %s", e)
            return pd.DataFrame()

    def get_us_index_drawdown(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        granularity: str = "y",
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {"stockCode": symbol, "granularity": granularity}
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            if not start_date:
                params["startDate"] = (
                    pd.Timestamp.today() - pd.Timedelta(days=3650)
                ).strftime("%Y-%m-%d")
            resp = self._query("us/index/drawdown", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {"date": "date", "value": "drawdown"}
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(df, ["drawdown"])
            return df.sort_index() if not df.empty else df
        except Exception as e:
            logger.error("get_us_index_drawdown failed for %s: %s", symbol, e)
            return pd.DataFrame()

    def get_us_index_fs_non_financial(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("us/index/fs/non_financial", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_us_index_fs_non_financial failed: %s", e)
            return pd.DataFrame()

    def get_us_index_fundamental(
        self,
        stock_codes: list[str],
        metrics_list: list[str],
        date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        self._require_available()
        try:
            params = {
                "stockCodes": stock_codes[:1] if start_date else stock_codes[:100],
                "metricsList": metrics_list,
            }
            if date:
                params["date"] = date
            if start_date:
                params["startDate"] = start_date
            if end_date:
                params["endDate"] = end_date
            resp = self._query("us/index/fundamental", params)
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            if "date" in df.columns:
                df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error("get_us_index_fundamental failed: %s", e)
            return pd.DataFrame()

    def get_us_index_hot_cp(self, stock_codes: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query("us/index/hot/cp", {"stockCodes": stock_codes[:100]})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "cpc": "change_pct",
                "cpc_fys": "change_ytd",
                "cpc_w1": "change_1w",
                "cpc_w2": "change_2w",
                "cpc_m1": "change_1m",
                "cpc_m3": "change_3m",
                "cpc_m6": "change_6m",
                "cpc_y1": "change_1y",
                "cp_cac_y2": "cagr_2y",
                "cp_cac_y3": "cagr_3y",
                "cp_cac_y5": "cagr_5y",
                "cp_cac_y10": "cagr_10y",
                "cp_cac_fs": "cagr_since_launch",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_us_index_hot_cp failed: %s", e)
            return pd.DataFrame()

    def get_us_index_hot_ifet_sni(self, stock_codes: list[str]) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query(
                "us/index/hot/ifet_sni", {"stockCodes": stock_codes[:100]}
            )
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "stockCode": "symbol",
                "last_data_date": "date",
                "cpc": "change_pct",
                "ifet_as": "fund_asset_scale",
                "ifet_sni_ytd": "net_inflow_d1",
                "ifet_sni_w1": "net_inflow_w1",
                "ifet_sni_w2": "net_inflow_w2",
                "ifet_ssni_m1": "net_inflow_m1",
                "ifet_sni_m3": "net_inflow_m3",
                "ifet_sni_m6": "net_inflow_m6",
                "ifet_sni_y1": "net_inflow_y1",
                "ifet_sni_y2": "net_inflow_y2",
                "ifet_sni_fys": "net_inflow_ytd",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_us_index_hot_ifet_sni failed: %s", e)
            return pd.DataFrame()

    def get_us_index_tracking_fund(self, symbol: str) -> pd.DataFrame:
        self._require_available()
        try:
            resp = self._query("us/index/tracking-fund", {"stockCode": symbol})
            if resp.get("code") != 1:
                return pd.DataFrame()
            data = resp.get("data", [])
            if not data:
                return pd.DataFrame()
            df = pd.json_normalize(data)
            col_map = {
                "name": "name",
                "stockCode": "symbol",
                "shortName": "short_name",
                "areaCode": "area_code",
                "market": "market",
                "exchange": "exchange",
            }
            df = df.rename(
                columns={k: v for k, v in col_map.items() if k in df.columns}
            )
            return df
        except Exception as e:
            logger.error("get_us_index_tracking_fund failed for %s: %s", symbol, e)
            return pd.DataFrame()


def init_lixinger_data_source() -> None:
    """初始化理杏仁数据源"""
    from .abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(LixingerDataSource())


SOURCE_SPEC = SourceSpec(
    name="lixinger",
    adapter_type=LixingerDataSource,
    bindings=(
        SourceBinding(contract="ah_premium", priority=1000, method="get_ah_premium", role="backup"),
        SourceBinding(contract="block_trade", priority=1000, method="get_block_deal", role="backup"),
        SourceBinding(contract="dragon_tiger_detail", priority=1000, method="get_dragon_tiger_summary", role="backup"),
        SourceBinding(contract="equity_pledge", priority=1000, method="get_equity_pledge", role="backup"),
        SourceBinding(contract="goodwill", priority=1000, method="get_goodwill_data", role="backup"),
        SourceBinding(contract="index_valuation", priority=0, method="get_index_valuation"),
        SourceBinding(contract="institution_holdings", priority=1000, method="get_institution_holdings", role="backup"),
        SourceBinding(contract="restricted_release", priority=1000, method="get_restricted_release", role="backup"),
        SourceBinding(contract="shareholder_changes", priority=1000, method="get_shareholder_changes", role="backup"),
        SourceBinding(contract="st_history", priority=1000, method="get_st_stocks", role="backup"),
        SourceBinding(contract="stock_valuation", priority=1002, method="get_valuation", role="backup"),
        SourceBinding(contract="top_shareholders", priority=1000, method="get_top_shareholders", role="backup"),
    ),
)


def create_source() -> LixingerDataSource:
    return LixingerDataSource()
