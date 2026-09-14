"""因子预处理工具 — 去极值、标准化

原定义在 factors/preprocess.py，下沉到 core 层以消除 data→factors 反向依赖。
"""

from __future__ import annotations

import pandas as pd


def winsorize_panel(
    panel: pd.DataFrame,
    factor_cols: list[str],
    n: float = 3.0,
) -> pd.DataFrame:
    """对长格式 Panel (MultiIndex(date,symbol)) 的 factor 列做逐日期 MAD 缩尾

    Parameters
    ----------
    panel : pd.DataFrame
        MultiIndex(date, symbol) + factor columns.
    factor_cols : list[str]
        需要处理的因子列名.
    n : float, default 3.0
        MAD multiplier.

    Returns
    -------
    pd.DataFrame
    """
    for col in factor_cols:
        if col not in panel.columns:
            continue

        def _clip(s: pd.Series) -> pd.Series:
            med = s.median()
            mad = (s - med).abs().median()
            if mad < 1e-12:
                return s
            upper = med + n * mad * 1.4826
            lower = med - n * mad * 1.4826
            return s.clip(lower, upper)

        panel[col] = panel.groupby("date")[col].transform(_clip)
    return panel


def standardize_panel(
    panel: pd.DataFrame,
    factor_cols: list[str],
) -> pd.DataFrame:
    """对长格式 Panel (MultiIndex(date,symbol)) 的 factor 列做逐日期 z-score

    Parameters
    ----------
    panel : pd.DataFrame
        MultiIndex(date, symbol) + factor columns.
    factor_cols : list[str]
        需要处理的因子列名.

    Returns
    -------
    pd.DataFrame
    """
    for col in factor_cols:
        if col not in panel.columns:
            continue

        def _zscore(s: pd.Series) -> pd.Series:
            m = s.mean()
            st = s.std()
            if st < 1e-12:
                return pd.Series(0.0, index=s.index)
            return (s - m) / st

        panel[col] = panel.groupby("date")[col].transform(_zscore)
    return panel
