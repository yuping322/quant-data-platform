"""
工具函数模块
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable

logger = logging.getLogger(__name__)

_bypass_proxy_lock = threading.Lock()
_warned_lock = threading.Lock()

_CHINESE_HOLIDAYS: set[str] = {
    "20240101",
    "20240210","20240211","20240212","20240213","20240214","20240215","20240216","20240217","20240218",
    "20240404","20240405","20240406",
    "20240501","20240502","20240503","20240504","20240505",
    "20240608","20240609","20240610",
    "20240915","20240916","20240917",
    "20241001","20241002","20241003","20241004","20241005","20241006","20241007",
    "20250101",
    "20250128","20250129","20250130","20250131","20250201","20250202","20250203","20250204",
    "20250404","20250405","20250406",
    "20250501","20250502","20250503","20250504","20250505",
    "20250531","20250601","20250602",
    "20251001","20251002","20251003","20251004","20251005","20251006","20251007","20251008",
    "20260101",
    "20260218","20260219","20260220","20260221","20260222","20260223","20260224",
    "20260405","20260406","20260407",
    "20260501","20260502","20260503","20260504","20260505",
    "20260619","20260620","20260621","20260622",
    "20270101",
    "20270206","20270207","20270208","20270209","20270210","20270211","20270212","20270213","20270214",
    "20270405","20270406","20270407",
    "20270501","20270502","20270503","20270504","20270505",
    "20270527","20270528","20270529","20270530","20270531",
    "20271001","20271002","20271003","20271004","20271005","20271006","20271007",
    "20280101",
    "20280126","20280127","20280128","20280129","20280130","20280131","20280201","20280202",
    "20280404","20280405","20280406",
    "20280501","20280502","20280503","20280504","20280505",
    "20281001","20281002","20281003","20281004","20281005","20281006","20281007",
    "20290101",
    "20290213","20290214","20290215","20290216","20290217","20290218","20290219","20290220",
    "20290404","20290405","20290406",
    "20290501","20290502","20290503","20290504","20290505",
    "20291001","20291002","20291003","20291004","20291005","20291006","20291007",
}


@contextmanager
def bypass_proxy() -> Generator[None, None, None]:
    """Temporarily bypass system proxy settings (thread-safe)."""
    _vars = ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY"]
    saved = {}
    with _bypass_proxy_lock:
        for v in _vars:
            saved[v] = os.environ.pop(v, None)
        try:
            yield
        finally:
            for v, val in saved.items():
                if val is not None:
                    os.environ[v] = val
                else:
                    os.environ.pop(v, None)


def safe_divide(
    a: pd.Series | np.ndarray | float,
    b: pd.Series | np.ndarray | float,
    fill_value: float = np.nan,
    near_zero_threshold: float = 1e-12,
) -> pd.Series | np.ndarray | float:
    """
    安全除法，避免除零错误

    Args:
        a: 被除数
        b: 除数
        fill_value: 除零时的填充值
        near_zero_threshold: 近零阈值，小于此值的分母视为零

    Returns:
        计算结果，除零时返回fill_value
    """
    with np.errstate(divide="ignore", invalid="ignore"):
        # 两个都是 Series
        if isinstance(a, pd.Series) and isinstance(b, pd.Series):
            b_protected = b.where(np.abs(b) > near_zero_threshold, np.nan)
            result = a / b_protected
            result = result.where(np.isfinite(result), fill_value)
        # a 是 Series, b 是标量
        elif isinstance(a, pd.Series) and not isinstance(b, pd.Series):
            if np.abs(b) <= near_zero_threshold:
                return pd.Series(fill_value, index=a.index, dtype=float)
            result = a / b
            result = result.where(np.isfinite(result), fill_value)
        # b 是 Series, a 是标量
        elif isinstance(b, pd.Series) and not isinstance(a, pd.Series):
            b_protected = b.where(np.abs(b) > near_zero_threshold, np.nan)
            result = a / b_protected
            result = result.where(np.isfinite(result), fill_value)
        # 涉及 ndarray
        elif isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
            a_np = np.asarray(a) if not isinstance(a, np.ndarray) else a
            b_np = np.asarray(b) if not isinstance(b, np.ndarray) else b
            b_protected = np.where(np.abs(b_np) > near_zero_threshold, b_np, np.nan)
            result = np.divide(a_np, b_protected)
            result = np.where(np.isfinite(result), result, fill_value)
        # 涉及 DataFrame（如 compute_batch 返回的 DataFrame 做 scalar/DataFrame 除法）
        elif isinstance(b, pd.DataFrame) and not isinstance(a, pd.DataFrame):
            b_protected = b.where(np.abs(b) > near_zero_threshold, np.nan)
            result = a / b_protected
            result = result.where(np.isfinite(result), fill_value)
        elif isinstance(a, pd.DataFrame) and not isinstance(b, pd.DataFrame):
            if np.abs(b) <= near_zero_threshold:
                return pd.DataFrame(fill_value, index=a.index, columns=a.columns)
            result = a / b
            result = result.where(np.isfinite(result), fill_value)
        elif isinstance(a, pd.DataFrame) and isinstance(b, pd.DataFrame):
            b_protected = b.where(np.abs(b) > near_zero_threshold, np.nan)
            result = a / b_protected
            result = result.where(np.isfinite(result), fill_value)
        # 都是标量
        elif np.abs(b) <= near_zero_threshold:
            result = fill_value
        else:
            result = a / b
            if not np.isfinite(result):
                result = fill_value
    return result


def validate_ohlcv(df: pd.DataFrame) -> bool:
    """
    验证OHLCV数据格式

    Args:
        df: 待验证的DataFrame

    Returns:
        是否包含必需的列
    """
    if df.empty:
        return False
    required_cols = {"open", "high", "low", "close", "volume"}
    df_cols = {col.lower() for col in df.columns}
    return required_cols.issubset(df_cols)


def extract_ohlcv(df: pd.DataFrame) -> dict[str, pd.Series]:
    """
    从DataFrame提取OHLCV列（包括amount）

    自动处理列名大小写差异

    Args:
        df: 包含OHLCV数据的DataFrame

    Returns:
        包含各列的字典
    """
    result = {}
    col_map = {col.lower(): col for col in df.columns}

    for name in ["open", "high", "low", "close", "volume"]:
        if name in col_map:
            result[name] = df[col_map[name]]

    return result


def normalize_date(date: str | pd.Timestamp | datetime | None) -> pd.Timestamp | None:
    """
    统一日期格式

    Args:
        date: 日期字符串、Timestamp或datetime对象

    Returns:
        统一的pd.Timestamp对象
    """
    if date is None:
        return None
    try:
        return pd.Timestamp(date)
    except (ValueError, TypeError) as e:
        msg = f"无法解析日期 '{date}': {e}"
        raise ValueError(msg) from e


def normalize_date_str(date: str | pd.Timestamp | datetime | None) -> str | None:
    """
    统一日期格式为 YYYY-MM-DD 字符串

    Args:
        date: 日期字符串、Timestamp或datetime对象

    Returns:
        YYYY-MM-DD 格式的字符串，若 date 为 None 则返回 None；若日期格式无法识别则返回当前日期
    """
    if date is None:
        return None
    ts = normalize_date(date)
    if ts is None:
        raise ValueError(f"无法解析日期格式: {date!r}")
    return ts.strftime("%Y-%m-%d")


def normalize_chinese_date(
    date_str: str | pd.DataFrame | pd.Series,
) -> str | pd.DataFrame | pd.Series:
    """
    将中文日期格式转换为标准 YYYY-MM-DD 格式

    支持格式:
        - "2026年03月份"  → "2026-03"
        - "2026年03月"    → "2026-03"
        - "2026年1月"     → "2026-01"
        - "2026年第1季度" → "2026-03"
        - "2026年第2季度" → "2026-06"
        - "2026年第3季度" → "2026-09"
        - "2026年第4季度" → "2026-12"
        - "2026-01-15"    → "2026-01-15" (保持不变)
        - "20260115"      → "2026-01-15" (保持不变)

    Args:
        date_str: 日期字符串、包含 date 列的 DataFrame 或 Series

    Returns:
        转换后的同类型对象
    """
    import re

    def _convert_single(date_val: str) -> str:
        if not isinstance(date_val, str):
            return str(date_val)

        original = date_val
        date_val = date_val.strip()

        try:
            pd.Timestamp(date_val)
            return date_val
        except Exception as e:
            logger.debug(
                "normalize_chinese_date: timestamp parse failed for %s: %s", date_val, e
            )

        patterns = [
            (
                r"^(\d{4})年第(\d)季度$",
                lambda m: f"{m.group(1)}-{int(m.group(2)) * 3:02d}"
                if 1 <= int(m.group(2)) <= 4 else m.group(0),
            ),
            (
                r"^(\d{4})年第(\d+)季度$",
                lambda m: f"{m.group(1)}-{int(m.group(2)) * 3:02d}"
                if 1 <= int(m.group(2)) <= 4 else m.group(0),
            ),
            (
                r"^(\d{4})年(\d{1,2})月份?$",
                lambda m: f"{m.group(1)}-{int(m.group(2)):02d}"
                if 1 <= int(m.group(2)) <= 12 else m.group(0),
            ),
            (
                r"^(\d{4})年(\d{1,2})月$",
                lambda m: f"{m.group(1)}-{int(m.group(2)):02d}"
                if 1 <= int(m.group(2)) <= 12 else m.group(0),
            ),
        ]

        for pattern, converter in patterns:
            m = re.match(pattern, date_val)
            if m:
                return converter(m)

        if re.match(r"^\d{8}$", date_val):
            return f"{date_val[:4]}-{date_val[4:6]}-{date_val[6:8]}"

        return original

    if isinstance(date_str, pd.DataFrame):
        df = date_str.copy()
        if "date" in df.columns:
            df["date"] = df["date"].apply(_convert_single)
        return df
    if isinstance(date_str, pd.Series):
        return date_str.apply(_convert_single)
    return _convert_single(date_str)


def ensure_dataframe(data: pd.DataFrame | pd.Series | dict) -> pd.DataFrame:
    """
    确保返回DataFrame

    Args:
        data: 数据

    Returns:
        DataFrame
    """
    if isinstance(data, pd.DataFrame):
        return data
    if isinstance(data, pd.Series):
        return data.to_frame()
    if isinstance(data, dict):
        return pd.DataFrame(data)
    raise ValueError(f"Cannot convert {type(data)} to DataFrame")


def rolling_window(data: pd.Series, window: int) -> np.ndarray:
    """
    创建滚动窗口视图（不复制数据）

    Args:
        data: 数据序列
        window: 窗口大小

    Returns:
        滚动窗口数组
    """
    if len(data) < window:
        return np.array([])
    return np.lib.stride_tricks.sliding_window_view(data.values, window)


def compute_returns(prices: pd.Series, method: str = "simple") -> pd.Series:
    """
    计算收益率

    Args:
        prices: 价格序列
        method: "simple" 或 "log"

    Returns:
        收益率序列
    """
    if method == "log":
        filled = prices.ffill()
        ratio = safe_divide(filled, filled.shift(1))
        ratio = ratio.replace(0, np.nan)
        return np.log(ratio.clip(lower=1e-15))
    filled = prices.ffill()
    return filled.pct_change(fill_method=None)


def calc_ttm(series: pd.Series) -> pd.Series:
    """
    计算 TTM (Trailing Twelve Months)。
    专门处理中国财报的累计值逻辑（Q1, Q1+Q2, Q1+Q2+Q3, Q1+Q2+Q3+Q4）。

    算法：TTM = 当前累计值 + (上年年报值 - 上年同期累计值)

    Args:
        series: 原始财务报表序列（通常按季度报告期索引，如 03-31, 06-30...）

    Returns:
        TTM 序列
    """
    if series is None or series.empty:
        return series

    if len(series) < 4:
        logger.warning("calc_ttm: only %d data points, need >= 4", len(series))

    # 确保索引是日期
    series = series.copy()
    series.index = pd.to_datetime(series.index)
    series = series.sort_index()

    # 计算去累计值（每个季度的独立值）
    # 如果是 Q1 (month=3)，独立值 = 累计值
    # 否则，独立值 = 当前累计值 - 前一期累计值
    is_q1 = series.index.month == 3
    discrete = series.diff()
    discrete[is_q1] = series[is_q1]

    # 检测是否为年报数据（仅12月有值），只警告一次
    report_months = set(series.index.month)
    if report_months == {12}:
        with _warned_lock:
            if not getattr(calc_ttm, "_warned", False):
                logger.warning(
                    "TTM calculation may be incorrect for annual-only data "
                    "(only month=12 found). Use quarterly data (months 3,6,9,12) for proper TTM."
                )
                calc_ttm._warned = True

    # TTM 是最近 4 个独立季度的和
    return discrete.rolling(window=4, min_periods=4).sum()


def calc_ttm_batch(
    series_dict: dict[str, pd.Series],
) -> dict[str, pd.Series]:
    """
    批量计算 TTM (Trailing Twelve Months)。

    对多个财务指标Series批量计算TTM，避免逐个调用 calc_ttm 的开销。

    Args:
        series_dict: dict[str, pd.Series]，key为指标名，value为财务报表序列

    Returns:
        dict[str, pd.Series]，TTM计算后的结果
    """
    result = {}
    for name, series in series_dict.items():
        if series is None or series.empty:
            result[name] = series
            continue
        s = series.copy()
        s.index = pd.to_datetime(s.index)
        s = s.sort_index()
        is_q1 = s.index.month == 3
        discrete = s.diff()
        discrete[is_q1] = s[is_q1]
        result[name] = discrete.rolling(window=4, min_periods=4).sum()
    return result


def trim_result(result, count):
    """Trim result to requested count (return only the last `count` rows)."""
    if count is not None and count > 0:
        return result.tail(count)
    return result


def forward_fill_to_calendar(
    data: pd.DataFrame | pd.Series,
    trading_calendar: pd.DatetimeIndex,
    ffill_limit: int = 10,
) -> pd.DataFrame | pd.Series:
    """
    将只包含交易日的数据向前填充到完整日历（含非交易日）。

    当因子的时间序列只包含交易日索引时，调用方可以使用此函数
    将结果 reindex 到包含所有日期的日历上，非交易日使用前一个
    交易日的值填充（forward-fill），避免在非交易日的查询中返回空值。

    Args:
        data: DataFrame/Series，index 为交易日 DatetimeIndex
        trading_calendar: 目标日期范围，通常来自 get_trading_calendar()
        ffill_limit: 最大连续填充天数，超过此限制的非交易日保留 NaN。
                     设为 None 表示不限制。

    Returns:
        与 input 同类型的 DataFrame/Series，index 为 trading_calendar

    示例:
        cal = data_source.get_trading_calendar("2024-01-01", "2024-12-31")
        result = forward_fill_to_calendar(factor_series, cal)
    """
    if data is None or (hasattr(data, "empty") and data.empty):
        return data
    if trading_calendar is None or len(trading_calendar) == 0:
        if isinstance(data, (pd.DataFrame, pd.Series)):
            return data.iloc[:0]
        return data

    target = pd.DatetimeIndex(trading_calendar)
    result = data.reindex(target)
    if ffill_limit is not None and ffill_limit > 0:
        result = result.ffill(limit=ffill_limit)
    elif ffill_limit is None:
        result = result.ffill()
    return result


def rename_columns_safe(df: pd.DataFrame, col_map: dict) -> pd.DataFrame:
    """
    安全重命名 DataFrame 列，只映射存在的列。

    Args:
        df: 待处理的 DataFrame
        col_map: 列名映射字典 {原列名: 新列名}

    Returns:
        重命名后的 DataFrame

    示例:
        col_map = {"日期": "date", "开盘": "open", "最高": "high"}
        df = rename_columns_safe(df, col_map)
    """
    if df is None or df.empty:
        return df
    rename_dict = {k: v for k, v in col_map.items() if k in df.columns}
    return df.rename(columns=rename_dict)


def ensure_numeric(df: pd.DataFrame, cols: list) -> pd.DataFrame:
    """
    批量将指定列转换为数值类型。

    Args:
        df: 待处理的 DataFrame
        cols: 需要转换的列名列表

    Returns:
        转换后的 DataFrame

    示例:
        df = ensure_numeric(df, ["open", "high", "low", "close"])
    """
    if df is None or df.empty:
        return df
    df = df.copy()
    for col in cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def ensure_datetime_index(
    df: pd.DataFrame,
    date_col: str = "date",
    drop_col: bool = True,
) -> pd.DataFrame:
    """
    将指定列转换为 DatetimeIndex。

    Args:
        df: 待处理的 DataFrame
        date_col: 作为日期的列名，默认 "date"
        drop_col: 是否删除原日期列，默认 True

    Returns:
        以日期为索引的 DataFrame

    示例:
        df = ensure_datetime_index(df, "date")
    """
    if df is None or df.empty:
        return df
    df = df.copy()
    if date_col in df.columns:
        df[date_col] = pd.to_datetime(df[date_col])
        df = df.set_index(date_col, drop=drop_col)
    df.index = pd.DatetimeIndex(df.index)
    return df.sort_index()


def keep_columns(
    df: pd.DataFrame, columns: list, fill_na: bool = False
) -> pd.DataFrame:
    """
    只保留指定的列，过滤掉其他列。

    Args:
        df: 待处理的 DataFrame
        columns: 要保留的列名列表
        fill_na: 是否用 NaN 填充不存在的列，默认 False

    Returns:
        只包含指定列的 DataFrame

    示例:
        df = keep_columns(df, ["open", "high", "low", "close", "volume"])
    """
    if df is None or df.empty:
        return df
    df = df.copy()
    if fill_na:
        for col in columns:
            if col not in df.columns:
                df[col] = np.nan
    existing_cols = [col for col in columns if col in df.columns]
    return df[existing_cols]


def invert_direction(direction: str) -> str:
    """反转信号方向。

    Args:
        direction: "buy", "sell", 或 "hold"

    Returns:
        反转后的方向
    """
    if direction == "buy":
        return "sell"
    if direction == "sell":
        return "buy"
    return direction


def trading_days(start: str, end: str) -> list[str]:
    """生成 YYYYMMDD 格式的交易日列表，优先从缓存数据中获取。

    Args:
        start: 起始日期 "YYYYMMDD"
        end: 结束日期 "YYYYMMDD"

    Returns:
        YYYYMMDD 格式日期列表
    """
    try:
        from pathlib import Path

        import duckdb

        base = (
            Path(__file__).resolve().parent.parent.parent
            / "data_cache"
            / "market_data"
            / "daily"
            / "stock_daily"
        )
        if base.exists():
            from qdata.core.store.duckdb import build_parquet_from_clause
            from qdata.core.store.parquet import is_valid_parquet_file

            files = sorted(p for p in base.rglob("*.parquet") if is_valid_parquet_file(p))
            if files:
                from_clause = build_parquet_from_clause(
                    files, hive_partitioning=True, union_by_name=True
                )
                with duckdb.connect() as con:
                    # ruff: noqa: S608
                    rows = con.execute(
                        f"SELECT DISTINCT date::VARCHAR FROM {from_clause} WHERE date >= ? AND date <= ? ORDER BY date",
                        [start, end],
                    ).fetchall()
                if rows:
                    return [r[0] for r in rows]
    except Exception:
        pass
    days: list[str] = []
    cur = datetime.strptime(start, "%Y%m%d")
    deadline = datetime.strptime(end, "%Y%m%d")
    if cur > deadline:
        raise ValueError(f"start ({start}) must be <= end ({end})")
    while cur <= deadline:
        date_str = cur.strftime("%Y%m%d")
        if cur.weekday() < 5 and date_str not in _CHINESE_HOLIDAYS:
            days.append(date_str)
        cur += timedelta(days=1)
    return days


def parse_tick_row(row: pd.Series, symbol: str):
    """将 mootdx 交易数据行转换为 TickEvent。

    统一处理四种不同格式的 tick 数据行：
    - time 为 int HHMMSS (tick_buffer)
    - time 为 string "HH:MM:SS" (replay_verifier)
    - 有 DatetimeIndex 索引 (bar_builder)
    - time 为 "HH:MM" (demo)

    Args:
        row: DataFrame 的一行
        symbol: 股票代码

    Returns:
        TickEvent 或 None（解析失败）
    """
    from .types import TickEvent

    try:
        ts = None

        has_dt_index = isinstance(getattr(row, "name", None), pd.Timestamp)
        if has_dt_index and not pd.isna(row.name):
            ts = row.name.to_pydatetime()

        if ts is None:
            time_val = row.get("time")
            if time_val is not None and not pd.isna(time_val):
                time_str = str(time_val).strip()
                if ":" in time_str:
                    parts = time_str.split(":")
                    h = int(parts[0])
                    m = int(parts[1])
                    s = int(parts[2]) if len(parts) > 2 else 0
                else:
                    t = int(float(time_str))
                    h, m, s = t // 10000, (t // 100) % 100, t % 100
                ts = datetime.now().replace(hour=h, minute=m, second=s, microsecond=0)

        if ts is None:
            return None

        price = float(row.get("price", 0))
        vol_col = (
            "volume"
            if "volume" in row.index
            else ("vol" if "vol" in row.index else None)
        )
        volume = int(float(row[vol_col])) if vol_col else 0
        amount = (
            float(row.get("amount", 0)) if "amount" in row.index else price * volume
        )

        dir_col = (
            "direction"
            if "direction" in row.index
            else ("buyorsell" if "buyorsell" in row.index else None)
        )
        direction = "neutral"
        if dir_col:
            d = int(row[dir_col])
            if d == 1:
                direction = "buy"
            elif d == 2:
                direction = "sell"

        return TickEvent(
            symbol=symbol,
            price=price,
            volume=volume,
            amount=amount,
            timestamp=ts,
            direction=direction,
        )
    except (ValueError, TypeError, KeyError):
        return None


def bar_to_dataframe(bar) -> pd.DataFrame:
    """将 BarEvent 转换为单行 DataFrame。

    Args:
        bar: BarEvent 或具有 open/high/low/close/volume/amount/timestamp 属性的对象

    Returns:
        包含 OHLCV 数据的单行 DataFrame，以 bar.timestamp 为索引
    """
    return pd.DataFrame(
        [
            {
                "open": bar.open,
                "high": bar.high,
                "low": bar.low,
                "close": bar.close,
                "volume": bar.volume,
                "amount": bar.amount,
            }
        ],
        index=pd.DatetimeIndex([bar.timestamp]),
    )


def merge_on_date(
    dfs: list,
    how: str = "outer",
    date_col: str = "date",
) -> pd.DataFrame:
    """
    合并多个 DataFrame，按日期列对齐。

    Args:
        dfs: DataFrame 列表
        how: 合并方式，"inner", "outer", "left", "right"
        date_col: 日期列名

    Returns:
        合并后的 DataFrame
    """
    if not dfs:
        return pd.DataFrame()
    result = dfs[0]
    for df in dfs[1:]:
        if df is None or df.empty:
            continue
        if result.empty:
            result = df
            continue
        if date_col in result.columns and date_col in df.columns:
            result = pd.merge(result, df, on=date_col, how=how, suffixes=("", "_drop"))
        elif date_col in result.columns:
            result = pd.merge(
                result,
                df,
                left_on=date_col,
                right_index=True,
                how=how,
                suffixes=("", "_drop"),
            )
        elif date_col in df.columns:
            result = pd.merge(
                result,
                df,
                left_index=True,
                right_on=date_col,
                how=how,
                suffixes=("", "_drop"),
            )
        else:
            result = pd.concat([result, df], axis=1)
    return result


# ── 跨模块共享的常量与校验 ──────────────────────────────────────────

# ML 训练流程必需的列
REQUIRED_ML_COLUMNS = {
    "trade_date",
    "instrument",
    "close",
    "volume",
    "is_suspended",
    "is_st",
    "risk_flag",
    "future_return_1d",
}


def validate_required_columns(columns: Iterable[str]) -> None:
    """校验 DataFrame 是否包含必需的列。"""
    missing = REQUIRED_ML_COLUMNS.difference(set(columns))
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")


# ── 可重复性 ────────────────────────────────────────────────────────


def set_seed(seed: int = 42) -> None:
    """设置随机种子以确保可重复性。"""
    import random

    random.seed(seed)
    np.random.seed(seed)


# ── 文件 I/O ────────────────────────────────────────────────────────


def read_table(path: str) -> pd.DataFrame:
    """按扩展名自动读取 parquet 或 CSV 文件。"""
    from .store.normalize import compat_after_read

    local_path = Path(path)
    if local_path.suffix == ".parquet":
        return compat_after_read(pd.read_parquet(local_path))
    if local_path.suffix == ".csv":
        return pd.read_csv(local_path)
    raise ValueError(f"Unsupported input format: {path}")


def write_table(df: pd.DataFrame, path: str) -> None:
    """按扩展名自动写入 parquet 或 CSV 文件。"""
    from .store.normalize import normalize_for_storage

    local_path = Path(path)
    local_path.parent.mkdir(parents=True, exist_ok=True)
    if local_path.suffix == ".parquet":
        from .store.parquet import write_atomic_parquet

        normalized = normalize_for_storage(df)
        write_atomic_parquet(normalized, local_path, compression="zstd")
    elif local_path.suffix == ".csv":
        df.to_csv(local_path, index=False)
    else:
        raise ValueError(f"Unsupported output format: {path}")


# ── 交易日历 ────────────────────────────────────────────────────────


def get_sorted_trade_dates(df: pd.DataFrame) -> list[pd.Timestamp]:
    """从 DataFrame 的 trade_date 列获取排序后的交易日列表。"""
    return sorted(pd.to_datetime(df["trade_date"]).unique().tolist())


# ── 日志 ────────────────────────────────────────────────────────────


def get_logger(name: str) -> logging.Logger:
    """获取或创建命名 logger，添加 StreamHandler（如尚无 handler）。"""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
        handler.setFormatter(fmt)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger
