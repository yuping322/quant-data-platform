"""财务因子计算中间结果缓存

在单次 SessionDataSource 计算会话期间，
对同一 (symbol, table) 的 normalize/_get_col/_ttm 操作只执行一次，
消除跨因子重复的 DataFrame copy + 列映射 + TTM rolling 开销。

缓存以 _df_key(obj) 生成唯一键，通过 weakref 检测对象存活状态，
彻底避免对象回收后 id() 复用导致的错误缓存命中。
"""

from __future__ import annotations

import itertools
import logging
import threading
import weakref
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

_norm_income_cache: dict[tuple[str, int, int], Any] = {}
_norm_balance_cache: dict[tuple[str, int, int], Any] = {}
_norm_cashflow_cache: dict[tuple[str, int, int], Any] = {}
_col_cache: dict[tuple[str, int, int, tuple], Any] = {}
_ttm_cache: dict[tuple[str, int, int], Any] = {}
_cache_lock = threading.Lock()

_df_key_map: dict[int, tuple[int, weakref.ref]] = {}
_df_counter = itertools.count()


def _df_key(df: Any) -> int:
    """返回 DataFrame 生命周期内唯一的整数键。

    使用 weakref.ref 检测对象是否存活，同一 DataFrame 每次返回相同键值，
    对象被 GC 后可安全为该 id() 分配新键（计数器永不回退）。

    调用方（financials.py）用该方法替换 id() 作为缓存键。
    """
    did = id(df)
    entry = _df_key_map.get(did)
    if entry is not None:
        key, wref = entry
        if wref() is not None:
            return key
        del _df_key_map[did]
    key = next(_df_counter)
    _df_key_map[did] = (key, weakref.ref(df))
    return key


def clear() -> None:
    """清空所有中间结果缓存（SessionDataSource 初始化时调用）"""
    with _cache_lock:
        n_income = len(_norm_income_cache)
        n_balance = len(_norm_balance_cache)
        n_cashflow = len(_norm_cashflow_cache)
        n_col = len(_col_cache)
        n_ttm = len(_ttm_cache)
        n_keys = len(_df_key_map)
        _norm_income_cache.clear()
        _norm_balance_cache.clear()
        _norm_cashflow_cache.clear()
        _col_cache.clear()
        _ttm_cache.clear()
        _df_key_map.clear()
    if n_income or n_balance or n_cashflow or n_col or n_ttm:
        logger.info(
            "fin cache cleared: income=%d balance=%d cashflow=%d col=%d ttm=%d "
            "keys=%d",
            n_income,
            n_balance,
            n_cashflow,
            n_col,
            n_ttm,
            n_keys,
        )


def get_ttm(series: pd.Series, namespace: str = "default") -> pd.Series:
    """计算 TTM 并缓存结果，避免相同 series 重复计算。"""
    if series is None or series.empty:
        return pd.Series(dtype=float)
    key = (namespace, _df_key(series), len(series))
    cached = _ttm_cache.get(key)
    if cached is not None:
        return cached
    from qdata.core.utils import calc_ttm as _calc_ttm

    result = _calc_ttm(series)
    _ttm_cache[key] = result
    return result


def get_col(
    df: pd.DataFrame, candidates: list[str], namespace: str = "default"
) -> pd.Series | None:
    """从 DataFrame 按候选列名查找 Series 并缓存结果。"""
    if df is None or df.empty:
        return None
    key = (namespace, _df_key(df), len(df), tuple(candidates))
    cached = _col_cache.get(key)
    if cached is not None:
        return cached
    for col in candidates:
        if col in df.columns:
            result = df[col].astype(float)
            _col_cache[key] = result
            return result
    return None
