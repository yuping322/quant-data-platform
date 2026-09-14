"""BaoStock 数据源实现

通过 BaoStock 库提供数据，侧重：财务数据、宏观指标、交易日历、长历史行情。
BaoStock 需要登录后才能使用，使用前会自动调用 bs.login()。
"""

from __future__ import annotations

import logging

import numpy as np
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


def _bs_result_to_df(result) -> pd.DataFrame:
    """将 BaoStock 查询结果转为 DataFrame"""
    data_list = []
    while result.error_code == "0" and result.next():
        data_list.append(result.get_row_data())
    if not data_list:
        return pd.DataFrame()
    df = pd.DataFrame(data_list, columns=result.fields)
    return df


class BaoStockDataSource(AbstractDataSource):
    """BaoStock 数据源实现"""

    def __init__(self):
        self._bs = None
        self._connected = False
        self._login_attempted = False
        self._import_available = self._check_import()

    @staticmethod
    def _check_import() -> bool:
        """Check if baostock package can be imported without connecting."""
        try:
            import baostock  # noqa: F401
            return True
        except ImportError:
            return False

    def is_available(self) -> bool:
        return self._import_available

    def _ensure_connected(self):
        if self._connected:
            return True
        if self._login_attempted:
            return False
        self._login_attempted = True

        from concurrent.futures import ThreadPoolExecutor
        from concurrent.futures import TimeoutError as FutureTimeout

        def _login():
            import socket

            import baostock as bs

            # Patch the underlying socket used by baostock with an explicit timeout
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(10)
            try:
                sock.connect(("www.baostock.com", 10030))
            except Exception:
                logger.warning(
                    "BaoStock socket connection to www.baostock.com:10030 failed"
                )
                return None
            import baostock.common.context as ctx

            ctx.default_socket = sock
            bs.login()
            return bs

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(_login)
            try:
                bs_module = future.result(timeout=15)
                if bs_module is None:
                    logger.warning("BaoStock login failed: socket connection error")
                    return False
                self._bs = bs_module
                self._connected = True
                return True
            except FutureTimeout:
                logger.warning("BaoStock login timed out after 15s")
                return False
            except Exception as e:
                logger.warning(f"BaoStock login failed: {e}")
                return False

    # ==================== 辅助方法 ====================

    def _normalize_symbol(self, symbol: str) -> str:
        """标准化为 BaoStock 格式: sh.600000 / sz.000001

        入参可为多种形态（依赖 core.field_mapping.normalize_symbol canonical 化）：
        - 000001 / 000001.SZ / sz000001 / sh.600000 / 000001.XSHE / 600000.XSHG 等
        """
        from ..core.field_mapping import normalize_symbol

        canonical = normalize_symbol(symbol)  # 000001.SZ
        code = canonical.split(".", maxsplit=1)[0]
        if code.startswith("6"):
            return f"sh.{code}"
        if code.startswith(("0", "3")):
            return f"sz.{code}"
        if code.startswith("8"):
            return f"bj.{code}"
        return f"sz.{code}"

    def _normalize_index_symbol(self, symbol: str) -> str:
        """指数代码标准化"""
        from ..core.field_mapping import normalize_symbol

        canonical = normalize_symbol(symbol)
        code = canonical.split(".", maxsplit=1)[0]
        # 指数代码：000001=上证综指其实是 sh.000001，399001=深成指 sz.399001，
        # 简化处理：sh 系指数代码以 000/880 开头，sz 系以 399 开头
        if code.startswith("399"):
            return f"sz.{code}"
        return f"sh.{code}"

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
            return {
                s: self.get_stock_daily(s, start_date, end_date, count, adjust)
                for s in symbol
            }
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            adjust_map = {"qfq": "2", "hfq": "1", "none": "3"}
            adj = adjust_map.get(adjust, "2")
            fields = "date,open,high,low,close,volume,amount,turn"

            # Estimate start_date based on count to avoid fetching all history
            if count is not None and start_date is None:
                end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
                # Use ~252 trading days per year, add 50% buffer
                estimated_days = int(count * 1.5) + 30
                start_est = pd.Timestamp(end) - pd.Timedelta(days=estimated_days)
                start_date = start_est.strftime("%Y-%m-%d")

            start = start_date or "1990-01-01"
            end = end_date or "2050-01-01"

            result = self._bs.query_history_k_data_plus(
                bs_symbol,
                fields,
                start_date=start,
                end_date=end,
                frequency="d",
                adjustflag=adj,
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            df = df.rename(columns={"turn": "turnover_rate"})
            df = self._to_numeric_cols(
                df,
                ["open", "high", "low", "close", "volume", "amount", "turnover_rate"],
            )
            if "turnover_rate" in df.columns:
                df["turnover_rate"] = df["turnover_rate"] / 100.0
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
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            freq_map = {
                "1min": "1",
                "5min": "5",
                "15min": "15",
                "30min": "30",
                "60min": "60",
            }
            frequency = freq_map.get(freq, "5")
            fields = "date,open,high,low,close,volume,amount"
            result = self._bs.query_history_k_data_plus(
                bs_symbol,
                fields,
                start_date=date,
                end_date=date,
                frequency=frequency,
                adjustflag="3",
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            return df
        except Exception as e:
            logger.error(f"get_stock_minute for {symbol}: {e}")
            return pd.DataFrame()

    def get_call_auction(self, symbol: str, date: str) -> pd.DataFrame:
        logger.warning("BaoStock does not support call auction data")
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
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            # BaoStock only supports peTTM and psTTM fields    # pb and pcfTTM fields return error_code 10004012
            fields = "date,peTTM,psTTM"

            # Estimate date range if not provided
            start = start_date or (
                pd.Timestamp.today() - pd.Timedelta(days=365 * 3)
            ).strftime("%Y-%m-%d")
            end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")

            result = self._bs.query_history_k_data_plus(
                bs_symbol,
                fields,
                start_date=start,
                end_date=end,
                frequency="d",
                adjustflag="2",
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            df = df.rename(columns={"peTTM": "pe_ratio", "psTTM": "ps_ratio"})
            df = self._to_numeric_cols(df, ["pe_ratio", "ps_ratio"])
            # Add pb_ratio and pcf_ratio as NaN since BaoStock doesn't support them
            # Bug 27: 用 np.nan 而非 None 保持 float64 类型
            df["pb_ratio"] = np.nan
            df["pcf_ratio"] = np.nan
            # Remove rows where all valuation fields are empty
            val_cols = [c for c in ["pe_ratio", "ps_ratio"] if c in df.columns]
            if val_cols:
                df = df.dropna(subset=val_cols, how="all")
            if df.empty:
                return pd.DataFrame()
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df
        except Exception as e:
            logger.error(f"get_valuation for {symbol}: {e}")
            return pd.DataFrame()

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_index_valuation")

    # ==================== 3. 财务数据 ====================

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
        max_quarters: int = 40,
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()

            # BaoStock does not provide standard balance sheet / cash flow statement data.
            # Its financial APIs return ratio-based indicators, not account-level absolute values.
            if table in ("balance", "cashflow"):
                raise NotImplementedError(
                    f"BaoStock does not support standard {table} statement data. "
                    "BaoStock's query_balance_data / query_cash_flow_data APIs return ratio-based "
                    "financial indicators (e.g., current_ratio, debt_to_asset, cash_to_asset), "
                    "not the standard financial statement account values required by the "
                    f"financial_{table} schema. "
                    "Use get_finance_indicators() for ratio-based financial indicator data instead."
                )

            bs_symbol = self._normalize_symbol(symbol)
            now = pd.Timestamp.today()

            # Determine year and quarter based on period
            if period == "annual":
                # Get last 3 years of annual data
                years = [now.year - 1, now.year - 2, now.year - 3]
                quarters = [4, 4, 4]
            elif period == "ttm":
                # Get last 4 quarters for TTM
                current_q = (now.month - 1) // 3 + 1
                if current_q == 1:
                    years = [now.year - 1, now.year - 1, now.year - 1, now.year - 1]
                    quarters = [1, 2, 3, 4]
                elif current_q == 2:
                    years = [now.year - 1, now.year - 1, now.year - 1, now.year]
                    quarters = [2, 3, 4, 1]
                elif current_q == 3:
                    years = [now.year - 1, now.year - 1, now.year, now.year]
                    quarters = [3, 4, 1, 2]
                else:
                    years = [now.year - 1, now.year, now.year, now.year]
                    quarters = [4, 1, 2, 3]
            else:  # quarterly
                current_q = (now.month - 1) // 3 + 1
                years = []
                quarters = []
                for i in range(max_quarters):
                    q = current_q - i
                    y = now.year
                    while q <= 0:
                        q += 4
                        y -= 1
                    quarters.append(q)
                    years.append(y)

            # balance / cashflow raise NotImplementedError at method entry;
            # only "income" reaches here.
            all_data = []
            for y, q in zip(years, quarters):
                if table != "income":
                    return pd.DataFrame()
                result = self._bs.query_profit_data(code=bs_symbol, year=y, quarter=q)
                qdf = _bs_result_to_df(result)
                if not qdf.empty:
                    all_data.append(qdf)

            if not all_data:
                return pd.DataFrame()

            df = pd.concat(all_data, ignore_index=True)

            # Set date index from statDate if available
            if "statDate" in df.columns:
                df["date"] = pd.to_datetime(df["statDate"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            elif "pubDate" in df.columns:
                df["date"] = pd.to_datetime(df["pubDate"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)

            # Convert numeric columns
            for col in df.columns:
                if col not in ("statDate", "pubDate", "code", "code_name", "date"):
                    df[col] = pd.to_numeric(df[col], errors="coerce")

            # Add standard field name mappings for income statement
            # (balance / cashflow not supported — see NotImplementedError above)
            field_map = {
                "roeAvg": "roe",
                "npMargin": "net_profit_margin",
                "gpMargin": "gross_profit_margin",
                "netProfit": "net_profit",
                "epsTTM": "eps",
                "revenue": "operating_revenue",
                "operateProfit": "operating_profit",
                "totalProfit": "total_profit",
                "nprofit": "net_profit_parent",
            }
            for old, new in field_map.items():
                if old in df.columns:
                    df[new] = df[old]

            return df.sort_index()
        except NotImplementedError:
            raise
        except Exception as e:
            logger.error(f"get_financial for {symbol}, table={table}: {e}")
            return pd.DataFrame()

    def get_finance_indicators(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            now = pd.Timestamp.today()

            current_q = (now.month - 1) // 3 + 1
            years = []
            quarters = []
            for i in range(8):
                q = current_q - i
                y = now.year
                while q <= 0:
                    q += 4
                    y -= 1
                quarters.append(q)
                years.append(y)

            all_profit = []
            all_operation = []
            all_dupont = []
            all_balance = []
            all_cashflow = []

            for y, q in zip(years, quarters):
                r = self._bs.query_profit_data(code=bs_symbol, year=y, quarter=q)
                df = _bs_result_to_df(r)
                if not df.empty:
                    all_profit.append(df)

                r = self._bs.query_operation_data(code=bs_symbol, year=y, quarter=q)
                df = _bs_result_to_df(r)
                if not df.empty:
                    all_operation.append(df)

                r = self._bs.query_dupont_data(code=bs_symbol, year=y, quarter=q)
                df = _bs_result_to_df(r)
                if not df.empty:
                    all_dupont.append(df)

                # balance ratio data — complements get_financial(table="balance")
                # which raises NotImplementedError for BaoStock
                r = self._bs.query_balance_data(code=bs_symbol, year=y, quarter=q)
                df = _bs_result_to_df(r)
                if not df.empty:
                    all_balance.append(df)

                # cashflow ratio data — complements get_financial(table="cashflow")
                r = self._bs.query_cash_flow_data(code=bs_symbol, year=y, quarter=q)
                df = _bs_result_to_df(r)
                if not df.empty:
                    all_cashflow.append(df)

            dfs = []
            if all_profit:
                profit_df = pd.concat(all_profit, ignore_index=True)
                profit_df = profit_df.rename(
                    columns={
                        "roeAvg": "roe",
                        "npMargin": "net_profit_margin",
                        "gpMargin": "gross_profit_margin",
                    }
                )
                dfs.append(profit_df)

            if all_operation:
                op_df = pd.concat(all_operation, ignore_index=True)
                op_df = op_df.rename(
                    columns={
                        "NRTurnDays": "receivables_turnover_days",
                        "INVTurnDays": "inventory_turnover_days",
                        "NRTurnRatio": "receivables_turnover",
                        "INVTurnRatio": "inventory_turnover",
                        "AssetTurnRatio": "asset_turnover",
                    }
                )
                dfs.append(op_df)

            if all_dupont:
                dupont_df = pd.concat(all_dupont, ignore_index=True)
                dupont_df = dupont_df.rename(
                    columns={
                        "dupontROE": "roe",
                        "dupontAssetTurn": "asset_turnover",
                    }
                )
                dfs.append(dupont_df)

            if all_balance:
                bal_df = pd.concat(all_balance, ignore_index=True)
                bal_df = bal_df.rename(
                    columns={
                        "currentRatio": "current_ratio",
                        "quickRatio": "quick_ratio",
                        "cashRatio": "cash_ratio",
                        "liabilityToAsset": "debt_to_asset",
                        "assetToEquity": "asset_to_equity",
                    }
                )
                dfs.append(bal_df)

            if all_cashflow:
                cf_df = pd.concat(all_cashflow, ignore_index=True)
                cf_df = cf_df.rename(
                    columns={
                        "CAToAsset": "cash_to_asset",
                        "NCAToAsset": "net_current_asset_to_asset",
                        "tangibleAssetToAsset": "tangible_asset_to_asset",
                        "ebitToInterest": "ebit_to_interest",
                        "CFOToOR": "cash_flow_to_revenue",
                        "CFOToNP": "cash_flow_to_net_profit",
                        "CFOToGr": "cash_flow_to_gross_profit",
                    }
                )
                dfs.append(cf_df)

            if not dfs:
                return pd.DataFrame()

            df = dfs[0]
            for other in dfs[1:]:
                if "code" in other.columns and "statDate" in other.columns:
                    other = other.drop(columns=["code"])
                cols_to_add = [
                    c
                    for c in other.columns
                    if c not in df.columns and c not in ["pubDate", "statDate"]
                ]
                if cols_to_add:
                    df = df.merge(
                        other[["statDate"] + cols_to_add], on="statDate", how="outer"
                    )

            if "statDate" in df.columns:
                df["date"] = pd.to_datetime(df["statDate"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)

            numeric_cols = [
                c
                for c in df.columns
                if c not in ("code", "code_name", "statDate", "pubDate", "date")
            ]
            df = self._to_numeric_cols(df, numeric_cols)

            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]

            return df.sort_index()
        except Exception as e:
            logger.error(f"get_finance_indicators for {symbol}: {e}")
            return pd.DataFrame()

    def get_dividend(self, symbol: str) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            now = pd.Timestamp.today()
            all_data = []
            for year in range(now.year - 10, now.year + 1):
                result = self._bs.query_dividend_data(
                    bs_symbol, year=str(year), yearType="report"
                )
                df = _bs_result_to_df(result)
                if not df.empty:
                    all_data.append(df)
            if not all_data:
                return pd.DataFrame()
            df = pd.concat(all_data, ignore_index=True)
            df = df.drop_duplicates()
            if "dividYear" in df.columns:
                df = df.sort_values("dividYear").reset_index(drop=True)
            df = df.rename(
                columns={
                    "dividCashPsBeforeTax": "cash_dividend",
                    "dividStocksPs": "stock_dividend",
                    "dividCashStock": "stock_split",
                    "dividOperateDate": "ex_date",
                }
            )
            numeric_cols = ["cash_dividend", "stock_dividend", "stock_split"]
            for col in numeric_cols:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            if "ex_date" in df.columns:
                df["date"] = pd.to_datetime(df["ex_date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_dividend for {symbol}: {e}")
            return pd.DataFrame()

    # ==================== 4. 指数与行业 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_index_symbol(symbol)
            fields = "date,open,high,low,close,volume,amount"
            result = self._bs.query_history_k_data_plus(
                bs_symbol,
                fields,
                start_date=start_date or "1990-01-01",
                end_date=end_date or "2050-01-01",
                frequency="d",
                adjustflag="3",
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            df = self._set_datetime_index(df, "date")
            df = self._to_numeric_cols(
                df, ["open", "high", "low", "close", "volume", "amount"]
            )
            if count is not None:
                df = df.tail(count)
            return df
        except Exception as e:
            logger.error(f"get_index_daily for {symbol}: {e}")
            return pd.DataFrame()

    def get_index_components(self, index_symbol: str, date: str) -> list[str]:
        try:
            if not self._ensure_connected():
                return []
            code = index_symbol
            if "." in code:
                code = code.split(".")[0]
            code = code.upper()
            index_map = {
                "000016": "sz50",
                "000300": "hs300",
                "000905": "zz500",
                "SZ50": "sz50",
                "HS300": "hs300",
                "ZZ500": "zz500",
            }
            idx_type = index_map.get(code, code.lower())
            if idx_type == "hs300":
                result = self._bs.query_hs300_stocks(date=date)
            elif idx_type == "sz50":
                result = self._bs.query_sz50_stocks(date=date)
            elif idx_type == "zz500":
                result = self._bs.query_zz500_stocks(date=date)
            else:
                logger.warning(f"Unsupported index: {index_symbol}")
                return []
            df = _bs_result_to_df(result)
            if df.empty:
                return []
            col = "code" if "code" in df.columns else df.columns[0]
            return df[col].tolist()
        except Exception as e:
            logger.error(f"get_index_components for {index_symbol}: {e}")
            return []

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_industry_daily")

    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        raise NotImplementedError("BaoStock does not support get_industry_list")

    def get_industry_classification(
        self, symbols: list[str], level: IndustryLevel = "sw_l1"
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            result = self._bs.query_stock_industry()
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if symbols:
                bs_symbols = [self._normalize_symbol(s) for s in symbols]
                df = df[df["code"].isin(bs_symbols)]
            return df
        except Exception as e:
            logger.error(f"get_industry_classification: {e}")
            return pd.DataFrame()

    # ==================== 5. 宏观与情绪 ====================

    def get_bond_yield(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_bond_yield")

    def get_market_spot(self, date: str) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_market_spot")

    def get_money_flow(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_money_flow")

    def get_north_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_north_money")

    def get_north_money_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_north_money_holdings")

    def get_analyst_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_analyst_forecast")

    def get_shareholder_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_shareholder_data")

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            indicator_type = indicator_type.lower()
            if indicator_type in ["deposit_rate"]:
                result = self._bs.query_deposit_rate_data(
                    start_date=start_date or "", end_date=end_date or ""
                )
            elif indicator_type in ["loan_rate", "interest_rate", "shibor"]:
                result = self._bs.query_loan_rate_data(
                    start_date=start_date or "", end_date=end_date or ""
                )
            elif indicator_type in ["money_supply", "m2", "m1", "m0"]:
                result = self._bs.query_money_supply_data_month(
                    start_date=start_date or "", end_date=end_date or ""
                )
            elif indicator_type == "cpi":
                import baostock.macroscopic.economic_data as macro_module

                result = macro_module.query_cpi_data(
                    start_date=start_date or "", end_date=end_date or ""
                )
            elif indicator_type == "ppi":
                import baostock.macroscopic.economic_data as macro_module

                result = macro_module.query_ppi_data(
                    start_date=start_date or "", end_date=end_date or ""
                )
            elif indicator_type == "pmi":
                import baostock.macroscopic.economic_data as macro_module

                result = macro_module.query_pmi_data(
                    start_date=start_date or "", end_date=end_date or ""
                )
            elif indicator_type in ["required_reserve_ratio", "rrr"]:
                result = self._bs.query_required_reserve_ratio_data(
                    start_date=start_date or "", end_date=end_date or ""
                )
            else:
                logger.warning(f"Unsupported macro indicator type: {indicator_type}")
                return pd.DataFrame()
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if (
                "stat_year" in df.columns
                or "year" in df.columns
                or "month" in df.columns
            ):
                date_col = (
                    "stat_year"
                    if "stat_year" in df.columns
                    else ("year" if "year" in df.columns else "month")
                )
                df["date"] = pd.to_datetime(df[date_col].astype(str), errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_macro_indicator for {indicator_type}: {e}")
            return pd.DataFrame()

    # ==================== 6. 辅助数据 ====================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        try:
            if not self._ensure_connected():
                # Bug 28: 返回 DatetimeIndex 而非 DataFrame，符合签名
                return pd.DatetimeIndex([])
            # If count is specified, estimate start_date
            if count is not None and start_date is None:
                from datetime import datetime, timedelta

                if end_date is None:
                    end_date = datetime.now().strftime("%Y-%m-%d")
                start_date = (
                    datetime.strptime(end_date, "%Y-%m-%d") - timedelta(days=count * 2)
                ).strftime("%Y-%m-%d")
            result = self._bs.query_trade_dates(
                start_date=start_date or "1990-01-01",
                end_date=end_date or "2050-01-01",
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DatetimeIndex([])
            # BaoStock: 1=trading day, 0=non-trading
            trading_days = df[df["is_trading_day"] == "1"]["calendar_date"]
            dates = pd.to_datetime(trading_days)
            dates = dates.sort_values()
            if start_date:
                dates = dates[dates >= pd.Timestamp(start_date)]
            if end_date:
                dates = dates[dates <= pd.Timestamp(end_date)]
            return pd.DatetimeIndex(dates)
        except Exception as e:
            logger.error(f"get_trading_calendar: {e}")
            return pd.DatetimeIndex([])

    def get_stock_info(self, symbol: str) -> dict:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            result = self._bs.query_stock_basic(bs_symbol)
            df = _bs_result_to_df(result)
            if df.empty:
                return {}
            info = df.iloc[0].to_dict()
            return {
                "name": info.get("code_name"),
                "industry": info.get("industry"),
                "list_date": info.get("ipoDate"),
                "delist_date": info.get("outDate"),
                "special_name": None,
            }
        except Exception as e:
            logger.error(f"get_stock_info for {symbol}: {e}")
            return {}

    def get_ah_premium(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_ah_premium")

    def get_margin_trading(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_margin_trading")

    # ==================== 7-12. 扩展方法 ====================

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_dragon_tiger_summary(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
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

    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_limit_list")

    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_block_deal")

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_block_deal_summary")

    def get_equity_pledge(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_equity_pledge")

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_restricted_release")

    def get_goodwill_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_goodwill_data")

    def get_repurchase_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_performance_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            start = start_date or "1990-01-01"
            end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            result = self._bs.query_forecast_report(
                bs_symbol, start_date=start, end_date=end
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "profitForcastExpPubDate": "pub_date",
                    "profitForcastExpStatDate": "stat_date",
                    "profitForcastType": "forecast_type",
                    "profitForcastAbstract": "abstract",
                    "profitForcastChgPctUp": "change_pct_up",
                    "profitForcastChgPctDwn": "change_pct_down",
                }
            )
            if "stat_date" in df.columns:
                df["date"] = pd.to_datetime(df["stat_date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            numeric_cols = ["change_pct_up", "change_pct_down"]
            df = self._to_numeric_cols(df, numeric_cols)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_performance_forecast for {symbol}: {e}")
            return pd.DataFrame()

    def get_performance_express(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            bs_symbol = self._normalize_symbol(symbol)
            start = start_date or "1990-01-01"
            end = end_date or pd.Timestamp.today().strftime("%Y-%m-%d")
            result = self._bs.query_performance_express_report(
                bs_symbol, start_date=start, end_date=end
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            df = df.rename(
                columns={
                    "performanceExpPubDate": "pub_date",
                    "performanceExpStatDate": "stat_date",
                    "performanceExpUpdateDate": "update_date",
                    "performanceExpressTotalAsset": "total_asset",
                    "performanceExpressNetAsset": "net_asset",
                    "performanceExpressEPSChgPct": "eps_change_pct",
                    "performanceExpressROEWa": "roe",
                    "performanceExpressEPSDiluted": "eps_diluted",
                    "performanceExpressGRYOY": "revenue_yoy",
                    "performanceExpressOPYOY": "operating_profit_yoy",
                }
            )
            if "stat_date" in df.columns:
                df["date"] = pd.to_datetime(df["stat_date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            numeric_cols = [
                "total_asset",
                "net_asset",
                "eps_change_pct",
                "roe",
                "eps_diluted",
                "revenue_yoy",
                "operating_profit_yoy",
            ]
            df = self._to_numeric_cols(df, numeric_cols)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_performance_express for {symbol}: {e}")
            return pd.DataFrame()

    def get_institutional_research(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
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
        raise NotImplementedError("BaoStock does not support get_etf_hist")

    def get_fund_nav(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_fund_nav")

    def get_convert_bond_list(self) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_convert_bond_list")

    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_convert_bond_hist")

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_fund_portfolio")

    def get_lof_list(self) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_lof_list")

    def get_fund_list(self) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_fund_list")

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            import baostock.macroscopic.economic_data as macro_module

            result = macro_module.query_cpi_data(
                start_date=start_date or "", end_date=end_date or ""
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_cpi_data: {e}")
            return pd.DataFrame()

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            import baostock.macroscopic.economic_data as macro_module

            result = macro_module.query_ppi_data(
                start_date=start_date or "", end_date=end_date or ""
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_ppi_data: {e}")
            return pd.DataFrame()

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            import baostock.macroscopic.economic_data as macro_module

            result = macro_module.query_pmi_data(
                start_date=start_date or "", end_date=end_date or ""
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_pmi_index: {e}")
            return pd.DataFrame()

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            result = self._bs.query_money_supply_data_month(
                start_date=start_date or "", end_date=end_date or ""
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if "stat_year" in df.columns:
                df["date"] = pd.to_datetime(df["stat_year"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            if start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df.index <= pd.Timestamp(end_date)]
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_m2_supply: {e}")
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
        try:
            if not self._ensure_connected():
                return pd.DataFrame()
            result = self._bs.query_loan_rate_data(
                start_date=start_date or "", end_date=end_date or ""
            )
            df = _bs_result_to_df(result)
            if df.empty:
                return pd.DataFrame()
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            elif "stat_year" in df.columns:
                df["date"] = pd.to_datetime(
                    df["stat_year"].astype(str), errors="coerce"
                )
                df = df.set_index("date")
                df.index = pd.DatetimeIndex(df.index)
            return df.sort_index()
        except Exception as e:
            logger.error(f"get_shibor_rate: {e}")
            return pd.DataFrame()

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_social_financing")

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_foreign_trade")

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "BaoStock does not support get_currency_exchange_rate"
        )

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "BaoStock does not support get_macro_series (missing social_financing, foreign_trade, currency_exchange_rate)"
        )

    def get_top_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_top_shareholders")

    def get_top10_float_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError(
            "BaoStock does not support get_top10_float_shareholders"
        )

    def get_institution_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_institution_holdings")

    def get_shareholder_changes(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        raise NotImplementedError("BaoStock does not support get_shareholder_changes")


def init_baostock_data_source() -> None:
    from .abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(BaoStockDataSource())


SOURCE_SPEC = SourceSpec(
    name="baostock",
    adapter_type=BaoStockDataSource,
    bindings=(
        SourceBinding(contract="finance_indicators", priority=1001, method="get_finance_indicators", role="backup"),
        SourceBinding(contract="financial_balance", priority=1, method="get_financial"),
        SourceBinding(contract="financial_cashflow", priority=1, method="get_financial"),
        SourceBinding(contract="financial_income", priority=1, method="get_financial"),
        SourceBinding(contract="index_components", priority=3, method="get_index_components"),
        SourceBinding(contract="index_daily", priority=1001, method="get_index_daily", role="backup"),
        SourceBinding(contract="stock_minute", priority=1, method="get_stock_minute"),
    ),
)


def create_source() -> BaoStockDataSource:
    return BaoStockDataSource()
