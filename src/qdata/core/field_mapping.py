"""字段标准化映射配置

定义数据源列名到标准列名的映射，供数据适配器使用。
提供运行时列名校验，防止 KeyError 崩溃。

数据源字段说明:
- 新浪API: date, open, high, low, close, volume, amount (完整OHLCVA)
  - volume: 成交量(股)
  - amount: 成交额(元)

- 腾讯API: date, open, close, high, low, amount (无volume)
  - amount: 成交额(万元)，需要 * 10000 转换为元
  - volume: 通过 amount / close 推算
"""

from __future__ import annotations

import re

import pandas as pd

STANDARD_COLUMNS = [
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
]

REQUIRED_OHLCV = {"open", "high", "low", "close", "amount"}
REQUIRED_OHLCVA = {"open", "high", "low", "close", "volume", "amount"}
NUMERIC_COLS = {"open", "high", "low", "close", "volume", "amount", "pre_close"}

FIELD_UNITS: dict[str, str] = {
    "open": "元",
    "high": "元",
    "low": "元",
    "close": "元",
    "volume": "股",
    "amount": "元",
}

# 注意: schema 中 volume 统一用 float64（因 DuckDB 读 Parquet 时 int64 自动升为 float64）
FIELD_TYPES: dict[str, str] = {
    "date": "date",
    "open": "float64",
    "high": "float64",
    "low": "float64",
    "close": "float64",
    "volume": "float64",
    "amount": "float64",
}

TX_API_MAPPING: dict[str, str] = {
    "date": "date",
    "open": "open",
    "close": "close",
    "high": "high",
    "low": "low",
    "amount": "amount",
}

SINA_API_MAPPING: dict[str, str] = {
    "date": "date",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "amount": "amount",
}

VOLUME_ALIASES = {"volume", "vol"}
AMOUNT_ALIASES = {"amount", "money"}

# 估值字段读侧别名（MC-021）：registered schema 列 -> 磁盘上可能出现的替代列名。
# 用于统一 daily_basic（tushare 命名）与 stock_valuation（canonical 命名）两套
# 列名规范，StoreManager._align_read_schema 读数据时自动对齐。
VALUATION_FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "pe_ratio": ("pe",),
    "pb_ratio": ("pb",),
    "ps_ratio": ("ps", "ps_ttm"),
    "pcf_ratio": ("pcf", "pcf_ttm"),
    "market_cap": ("total_mv",),
    "circulating_market_cap": ("circ_mv",),
    "turnover_ratio": ("turnover_rate",),
}


def normalize_symbol(s: str) -> str:
    """标准化 symbol 格式：统一为 000001.SZ / 600000.SH / 600000.BJ 格式

    处理不同数据源的格式差异：
    - sz000001 / SZ000001 -> 000001.SZ
    - sh600000 / SH600000 -> 600000.SH
    - bj600000 / BJ600000 -> 600000.BJ
    - 000001.XSHE -> 000001.SZ
    - 600000.XSHG -> 600000.SH
    - 600000.sh / 600000.SH -> 600000.SH （大写归一）
    - 600000（纯数字6位）-> 推断交易所：6→SH，0/3/4→SZ，8→BJ
    """
    s = s.upper().strip()
    # 前缀格式: sz000001 -> 000001.SZ；sh.600000 / sz.000001 -> 600000.SH / 000001.SZ
    for prefix, exchange in [("SZ", ".SZ"), ("SH", ".SH"), ("BJ", ".BJ")]:
        if s.startswith(prefix) and len(s) > 2 and s[2:].isdigit():
            return s[2:] + exchange
        if s.startswith(prefix + ".") and len(s) > 3 and s[3:].isdigit():
            return s[3:] + exchange
    # 后缀格式: 000001.XSHE -> 000001.SZ, 600000.XSHG -> 600000.SH, 835305.BJSE -> 835305.BJ
    for suffix, exchange in [(".XSHE", ".SZ"), (".XSHG", ".SH"), (".BJSE", ".BJ")]:
        if s.endswith(suffix):
            code = s[: -len(suffix)]
            if code.isdigit():
                return code + exchange
    # 标准格式已带 .SH/.SZ/.BJ：归一化大小写
    if re.match(r"^\d{6}\.(SH|SZ|BJ)$", s):
        return s
    # 纯数字格式: 委托给 market_prefix SSoT（6/5/90->SH, 8/4/92->BJ, 0/1/2/3->SZ）
    if s.isdigit() and len(s) >= 6:
        from qdata.core.market_rules import market_prefix

        code = s[:6]
        if code.startswith(("6", "5", "90", "0", "1", "2", "3", "8", "4", "92")):
            return f"{code}.{market_prefix(code, uppercase=True)}"
    raise ValueError(
        f"无法解析 symbol 格式: {s!r}。期望格式: 600000.SH / 000001.SZ 或 6位数字代码"
    )


def normalize_symbols(symbols: list[str] | set[str]) -> set[str]:
    """标准化 symbol 列表，返回标准格式的集合"""
    for s in symbols:
        if not isinstance(s, str):
            raise TypeError(
                f"normalize_symbols: expected str, got {type(s).__name__}: {s!r}"
            )
    return {normalize_symbol(s) for s in symbols}


def apply_field_mapping(df: pd.DataFrame, mapping: dict[str, str]) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    rename_map = {k: v for k, v in mapping.items() if k in df.columns}
    return df.rename(columns=rename_map)


def get_df_column_set(df: pd.DataFrame) -> set[str]:
    return {col.lower() for col in df.columns}


def require_columns(df: pd.DataFrame, *required: str) -> None:
    if df.empty:
        raise ValueError("DataFrame is empty, cannot validate required columns")
    df_cols = get_df_column_set(df)
    missing = [col for col in required if col.lower() not in df_cols]
    if missing:
        raise KeyError(
            f"Missing required columns: {missing}, available: {list(df.columns)}"
        )


def get_missing_columns(df: pd.DataFrame, required: list[str]) -> list[str]:
    if df.empty:
        return required
    df_cols = get_df_column_set(df)
    return [col for col in required if col.lower() not in df_cols]


def get_optional_columns(df: pd.DataFrame, candidates: list[str]) -> str | None:
    if df.empty:
        return None
    df_cols = get_df_column_set(df)
    for col in candidates:
        if col.lower() in df_cols:
            return col
    return None


def resolve_volume_or_amount(df: pd.DataFrame) -> str:
    col = get_optional_columns(df, list(VOLUME_ALIASES))
    if col is None:
        raise KeyError(
            f"Neither volume nor money column found in DataFrame. "
            f"Available columns: {list(df.columns)}"
        )
    return col


def validate_ohlcva_columns(df: pd.DataFrame, require_volume: bool = True) -> bool:
    if df.empty:
        return False
    required = {"open", "high", "low", "close", "amount"}
    if require_volume:
        required.update({"volume"})
    df_cols = get_df_column_set(df)
    return required.issubset(df_cols)


def standardize_ohlcva(df: pd.DataFrame, require_volume: bool = True) -> pd.DataFrame:
    require_columns(df, "open", "high", "low", "close", "amount")
    df = df.copy()
    df.columns = df.columns.str.lower()
    if require_volume:
        vol_col = get_optional_columns(df, list(VOLUME_ALIASES))
        if vol_col is not None and vol_col != "volume":
            df = df.rename(columns={vol_col: "volume"})
        else:
            require_columns(df, "volume")
    return df
