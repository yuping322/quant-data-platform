"""资金流向加载器 — 统一入口，不做缓存

已有 adapter 方法（在 data/__init__.py 暴露）:
    get_money_flow(symbol, start, end)      — 个股
    get_north_money(start, end)             — 北向
    get_sector_fund_flow(type, indicator)   — 板块（akshare_adapter 新增）

MoneyFlowLoader 做两件事:
    1. 统一入口（不走 adapter 签名差异）
    2. 提供 stock_flow_panel() 多股面板

单位统一由 adapter 层负责（get_money_flow 的路由是 eastmoney → tushare，
两者现在都稳定输出"元"），这里不再做基于数值量级的猜测式二次缩放——
那种猜测（"绝对值 < 5e5 就当作万元乘 1e4"）在 adapter 已经统一单位后完全
多余，而且是逐列独立判断，同一行里小单流入可能被猜中而净流入没被猜中，
导致四档资金流之和不再等于净额。"""

from __future__ import annotations

import pandas as pd

from qdata.data.router import AutoDataSource


class MoneyFlowLoader:
    def __init__(self, data_source=None):
        self._ds = data_source or AutoDataSource()

    def stock_flow(
        self, symbol: str, start: str | None = None, end: str | None = None
    ) -> pd.DataFrame:
        """个股资金流向，单位为元（由 adapter 层保证）"""
        return self._ds.get_money_flow(symbol, start_date=start, end_date=end)

    def stock_flow_panel(
        self, symbols: list[str], start: str | None = None, end: str | None = None
    ) -> pd.DataFrame:
        """多个股资金流入净额面板（date × symbol）

        只返回 net_inflow 列，供因子计算使用
        """
        panels = {}
        for sym in symbols:
            df = self.stock_flow(sym, start, end)
            if df.empty:
                continue
            if "date" in df.columns:
                df = df.set_index("date")
            if "net_inflow" in df.columns:
                panels[sym] = df["net_inflow"]
        if not panels:
            return pd.DataFrame()
        result = pd.DataFrame(panels)
        result.index = pd.to_datetime(result.index)
        return result.sort_index()

    def north_flow(
        self, start: str | None = None, end: str | None = None
    ) -> pd.DataFrame:
        """北向资金日频净流入"""
        return self._ds.get_north_money(start_date=start, end_date=end)

    def sector_flow_rank(
        self, sector_type: str = "industry", indicator: str = "今日"
    ) -> pd.DataFrame:
        """板块资金流向排名"""
        return self._ds.get_sector_fund_flow(
            sector_type=sector_type, indicator=indicator
        )
