"""ETF 池定义与面板加载 — 统一 27 ETF 策略池。

提供:
- 27 ETF 完整池定义（含行业映射）
- 日期自适应 ETF 池选择
- Parquet 面板加载

用法:
    from qdata.data.etf_pool import (
        ETF_POOL_27, ETF_POOL_17, etf_pool_for_date,
        load_etf_panel, load_etf_close_panel,
    )
"""

from __future__ import annotations

import logging

import duckdb
import pandas as pd

from qdata.core.config import MARKET_DATA_DIR

logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────
# ETF 池定义（27 ETF → 显示名）
# ──────────────────────────────────────────────

ETF_POOL_27: dict[str, str] = {
    # 宽基 (6)
    "510300.SH": "沪深300",
    "510050.SH": "上证50",
    "510500.SH": "中证500",
    "512100.SH": "中证1000",
    "159915.SZ": "创业板",
    "588000.SH": "科创50",
    # 行业 (10)
    "512880.SH": "证券",
    "512800.SH": "银行",
    "512200.SH": "房地产",
    "512690.SH": "酒",
    "159928.SZ": "消费",
    "512010.SH": "医药",
    "512170.SH": "医疗",
    "512760.SH": "芯片",
    "512480.SH": "半导体",
    "515700.SH": "新能源车",
    "515030.SH": "新能源车2",
    "515050.SH": "通信",
    "159980.SZ": "有色",
    # 商品 (1)
    "518880.SH": "黄金",
    # 跨境 (4)
    "513100.SH": "纳指",
    "513500.SH": "标普500",
    "513050.SH": "中概互联网",
    "513180.SH": "恒生科技",
    # 固收 (3)
    "511010.SH": "国债",
    "511220.SH": "城投债",
    "511880.SH": "货币",
}

# HS300 成分股作为个股选股 proxy 时所用的 ETF→申万行业映射
# 用于 ETF 动量轮动 + 行业内选股管道
# "__b__" = 宽基 → 选 HS300 全pool
# "__e__" = 跨境/商品 → 持有 ETF 本身（不选股）
# "__c__" = 固收 → 持有 ETF 本身
ETF_INDUSTRY_MAP: dict[str, str | list[str]] = {
    "512010.SH": "医药生物",
    "512170.SH": "医药生物",
    "512690.SH": "食品饮料",
    "512760.SH": "电子",
    "512480.SH": "电子",
    "512880.SH": "非银金融",
    "512800.SH": "银行",
    "512200.SH": "房地产",
    "515700.SH": "汽车",
    "515030.SH": "汽车",
    "515050.SH": "通信",
    "159980.SZ": "有色金属",
    "159928.SZ": ["食品饮料", "商贸零售", "家用电器"],
    # 宽基 → 选 HS300 全 pool
    "510300.SH": "__b__",
    "510050.SH": "__b__",
    "510500.SH": "__b__",
    "512100.SH": "__b__",
    "159915.SZ": "__b__",
    "588000.SH": "__b__",
    # 跨境/商品 → 持有 ETF 本身
    "513100.SH": "__e__",
    "513500.SH": "__e__",
    "513050.SH": "__e__",
    "513180.SH": "__e__",
    "518880.SH": "__e__",
    # 固收 → 持有 ETF 本身
    "511010.SH": "__c__",
    "511220.SH": "__c__",
    "511880.SH": "__c__",
}

# 2018 年前已上市的 ETF 子集（用于全样本回测）
ETF_POOL_17: dict[str, str] = {k: v for k, v in ETF_POOL_27.items() if k in {
    "510300.SH", "510050.SH", "510500.SH",
    "159915.SZ",
    "512880.SH", "512800.SH",
    "518880.SH",
    "513100.SH", "513500.SH",
    "511010.SH", "511880.SH",
    "512010.SH", "510150.SH",
    "159928.SZ",
    "510880.SH",
}}


def etf_pool_for_date(date: str) -> dict[str, str]:
    """按日期返回适用的 ETF 池。

    2020 年之前使用 17 ETF 子集（仅含 2018 前上市的 ETF），
    之后使用完整的 27 ETF 池。
    """
    cutoff = pd.Timestamp("2020-01-01")
    dt = pd.Timestamp(date)
    if dt < cutoff:
        return dict(ETF_POOL_17)
    return dict(ETF_POOL_27)


def load_etf_panel(
    symbols: list[str] | None = None,
    start: str = "2018-01-01",
    end: str = "2026-06-30",
    columns: list[str] | None = None,
) -> pd.DataFrame:
    """加载多只 ETF 的多列面板数据。

    Args:
        symbols: ETF 代码列表，默认全部 27 只。
        start: 开始日期（含）。
        end: 结束日期（含）。
        columns: 要加载的列，默认 ("open","high","low","close","volume","amount")。

    Returns:
        MultiIndex DataFrame (date, symbol) × columns。
    """
    if symbols is None:
        symbols = list(ETF_POOL_27)
    if columns is None:
        columns = ["open", "high", "low", "close", "volume", "amount"]

    if not symbols:
        return pd.DataFrame()
    from qdata.core.store.parquet import is_valid_parquet_file

    col_list = ", ".join(columns)
    etf_dir = MARKET_DATA_DIR / "daily" / "etf_hist"
    if not etf_dir.exists():
        return pd.DataFrame()
    files = sorted(p for p in etf_dir.rglob("*.parquet") if is_valid_parquet_file(p))
    if not files:
        return pd.DataFrame()
    from qdata.core.store.duckdb import build_parquet_from_clause

    etf_from = build_parquet_from_clause(files, hive_partitioning=True, union_by_name=True)
    placeholders = ", ".join("?" for _ in symbols)
    sym_params = [s.upper() for s in symbols]

    con = duckdb.connect()
    try:
        rows = con.execute(
            f"SELECT etf_code AS symbol, date, {col_list} "
            f"FROM {etf_from} "
            f"WHERE UPPER(etf_code) IN ({placeholders}) "
            f"AND CAST(date AS DATE) >= CAST(? AS DATE) "
            f"AND CAST(date AS DATE) <= CAST(? AS DATE)",
            [*sym_params, start, end],
        ).fetchdf()
    finally:
        con.close()

    if rows.empty:
        return pd.DataFrame()

    rows = rows.drop_duplicates(["date", "symbol"])
    rows = rows.pivot_table(index="date", columns="symbol", values=columns, aggfunc="first")
    rows.columns = [f"{col}_{sym}" for col, sym in rows.columns]
    rows.index = pd.to_datetime(rows.index)
    return rows.sort_index()


def load_etf_close_panel(
    symbols: list[str] | None = None,
    start: str = "2018-01-01",
    end: str = "2026-06-30",
) -> pd.DataFrame:
    """加载多只 ETF 的收盘价面板。

    返回 date × symbol 的 DataFrame，相较于 load_etf_panel 更简单直接。
    """
    if symbols is None:
        symbols = list(ETF_POOL_27)

    if not symbols:
        return pd.DataFrame()
    from qdata.core.store.parquet import is_valid_parquet_file

    etf_dir = MARKET_DATA_DIR / "daily" / "etf_hist"
    if not etf_dir.exists():
        return pd.DataFrame()
    files = sorted(p for p in etf_dir.rglob("*.parquet") if is_valid_parquet_file(p))
    if not files:
        return pd.DataFrame()
    from qdata.core.store.duckdb import build_parquet_from_clause

    etf_from = build_parquet_from_clause(files, hive_partitioning=True, union_by_name=True)
    placeholders = ", ".join("?" for _ in symbols)
    sym_params = [s.upper() for s in symbols]

    con = duckdb.connect()
    try:
        rows = con.execute(
            f"SELECT etf_code AS symbol, date, close "
            f"FROM {etf_from} "
            f"WHERE UPPER(etf_code) IN ({placeholders}) "
            f"AND CAST(date AS DATE) >= CAST(? AS DATE) "
            f"AND CAST(date AS DATE) <= CAST(? AS DATE)",
            [*sym_params, start, end],
        ).fetchdf()
    finally:
        con.close()

    if rows.empty:
        return pd.DataFrame()

    rows = rows.drop_duplicates(["date", "symbol"])
    panel = rows.pivot_table(index="date", columns="symbol", values="close").sort_index()
    panel.index = pd.to_datetime(panel.index)
    return panel


def load_etf_ohlcv_panel(
    symbols: list[str] | None = None,
    start: str = "2018-01-01",
    end: str = "2026-06-30",
) -> dict[str, pd.DataFrame]:
    """加载多只 ETF 的 OHLCV 面板，按列返回。

    Returns:
        {"close": date×symbol, "open": ..., "high": ..., "low": ..., "volume": ..., "amount": ...}
    """
    multi = load_etf_panel(symbols, start, end)
    if multi.empty:
        return {}

    result = {}
    for col in ["open", "high", "low", "close", "volume", "amount"]:
        sub = multi.filter(like=f"_{col}_")
        if not sub.empty:
            sub.columns = [c.split("_")[1] for c in sub.columns]
            result[col] = sub
        else:
            result[col] = pd.DataFrame()

    return result


__all__ = [
    "ETF_INDUSTRY_MAP",
    "ETF_POOL_17",
    "ETF_POOL_27",
    "etf_pool_for_date",
    "load_etf_close_panel",
    "load_etf_ohlcv_panel",
    "load_etf_panel",
]
