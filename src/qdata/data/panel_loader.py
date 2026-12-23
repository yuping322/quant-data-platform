"""数据面板加载器 — 从 Parquet 缓存读取因子面板 + 前向收益。

从 qdata.mining.factor_panel 提取的缓存读取与收益率计算逻辑，
下沉到 data/ 层，消除 evaluation → mining 的反向依赖。
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from qdata.core.config import FACTOR_CACHE_DIR

logger = logging.getLogger(__name__)

FACTORS_TO_EXCLUDE = {
    "date",
    "symbol",
}


def build_factor_panel(
    start_date: str,
    end_date: str,
    cache_dir: str | None = None,
    max_symbols: int | None = None,
    return_horizon: int = 1,
    winsorize: bool = True,
    standardize: bool = True,
) -> pd.DataFrame:
    """从缓存 Parquet 文件构建因子面板，适用于挖掘/评估/回测。

    返回 MultiIndex DataFrame (date, symbol)，包含：
      - 每个基础因子一列
      - "returns" 列表示前向收益（T+return_horizon）

    Args:
        start_date: 开始日期（含），格式 YYYY-MM-DD。
        end_date: 结束日期（含），格式 YYYY-MM-DD。
        cache_dir: 因子缓存目录。默认 FACTOR_CACHE_DIR。
        max_symbols: 若指定，按市值保留前 N 个标的。
        return_horizon: 前向收益持有天数（默认 1 = T+1）。
        winsorize: 是否横截面去极值。
        standardize: 是否横截面标准化。

    Returns:
        MultiIndex (date, symbol) 的 DataFrame。
    """
    cache_root = Path(cache_dir or FACTOR_CACHE_DIR)
    if not cache_root.exists():
        raise FileNotFoundError(f"Factor cache not found: {cache_root}")

    # ── Step 1: Read all factor parquet files for the date range ──────
    logger.info(
        "Reading factor data from %s to %s from %s",
        start_date,
        end_date,
        cache_root,
    )

    factor_dfs = []
    factor_cols: set[str] = set()
    years = set()
    for y in range(int(start_date[:4]), int(end_date[:4]) + 1):
        years.add(str(y))

    for year in sorted(years):
        year_dir = cache_root / year
        if not year_dir.exists():
            continue
        for date_dir in sorted(year_dir.iterdir()):
            if not date_dir.is_dir():
                continue
            d = date_dir.name
            if d < start_date or d > end_date:
                continue
            parquet_path = date_dir / "factors.parquet"
            if not parquet_path.exists():
                continue
            try:
                df = pd.read_parquet(parquet_path)
                if df.empty:
                    continue
                factor_dfs.append(df)
                factor_cols.update(df.columns)
            except Exception as e:
                logger.warning("Failed to read %s: %s", parquet_path, e)

    if not factor_dfs:
        raise ValueError(f"No factor data found between {start_date} and {end_date}")

    # ── Step 2: Select columns with sufficient coverage ───────────────
    n_dates = len(factor_dfs)
    col_coverage: dict[str, int] = {}
    for cols in (set(df.columns) for df in factor_dfs):
        for c in cols:
            col_coverage[c] = col_coverage.get(c, 0) + 1

    coverage_threshold = max(0.8 * n_dates, 2)
    selected_cols = {c for c, cnt in col_coverage.items() if cnt >= coverage_threshold}
    selected_cols -= FACTORS_TO_EXCLUDE

    if not selected_cols:
        raise ValueError(
            "No factor columns meet coverage threshold "
            f"{coverage_threshold:.0f}/{n_dates} dates"
        )

    lost = set(col_coverage) - selected_cols - FACTORS_TO_EXCLUDE
    if lost:
        logger.warning(
            "Dropped %d columns below 80%% coverage threshold: %s",
            len(lost),
            sorted(lost)[:10],
        )

    factor_names = sorted(selected_cols)
    logger.info(
        "Selected %d factor columns (threshold: %.0f/%d dates, "
        "%d/%d unique columns kept)",
        len(factor_names),
        coverage_threshold,
        n_dates,
        len(selected_cols),
        len(col_coverage),
    )

    # ── Step 3: Concatenate all dates, filling missing columns with NaN ─
    frames = []
    for df in factor_dfs:
        cols = ["date", "symbol"] + [c for c in factor_names if c in df.columns]
        if cols:
            frames.append(df[cols].copy())
    if not frames:
        raise ValueError("No dates have the selected factor columns")
    panel = pd.concat(frames, ignore_index=True)
    panel["date"] = pd.to_datetime(panel["date"])

    del factor_dfs

    # ── Step 4: Add forward returns from market data ──────────────────
    panel = _add_forward_returns(
        panel, cache_root, start_date, end_date, return_horizon
    )

    # ── Step 5: Set MultiIndex ────────────────────────────────────────
    panel = panel.set_index(["date", "symbol"]).sort_index()

    # ── Step 6: Limit symbols if requested ────────────────────────────
    if (
        max_symbols is not None
        and max_symbols < panel.index.get_level_values("symbol").nunique()
    ):
        if "market_cap" in panel.columns:
            median_cap = (
                panel["market_cap"]
                .groupby(level="symbol")
                .median()
                .sort_values(ascending=False)
            )
            top_symbols = set(median_cap.head(max_symbols).index)
            panel = panel.loc[panel.index.get_level_values("symbol").isin(top_symbols)]
            logger.info("Limited to top %d symbols by market_cap", max_symbols)
        else:
            symbols = panel.index.get_level_values("symbol").unique()
            chosen = set(
                np.random.choice(symbols, min(max_symbols, len(symbols)), replace=False)
            )
            panel = panel.loc[panel.index.get_level_values("symbol").isin(chosen)]
            logger.info("Randomly sampled %d symbols", max_symbols)

    # ── Step 7: Winsorize + standardize ───────────────────────────────
    factor_only = [c for c in factor_names if c in panel.columns]
    if winsorize:
        from qdata.core.preprocess import winsorize_panel as _pan_ws
        _pan_ws(panel, factor_only)

    if standardize:
        from qdata.core.preprocess import standardize_panel as _pan_zs
        _pan_zs(panel, factor_only)

    # ── Step 8: Drop fully-null rows, fill sparse nulls ──────────────
    panel = panel.dropna(subset=factor_only, how="all")
    for col in factor_only:
        null_ratio = panel[col].isna().mean()
        if null_ratio > 0.3:
            logger.warning(
                "  Column '%s' has %.0f%% NaN, consider excluding",
                col,
                null_ratio * 100,
            )
    logger.info(
        "Final panel shape: %s, symbols: %d, dates: %d",
        panel.shape,
        panel.index.get_level_values("symbol").nunique(),
        panel.index.get_level_values("date").nunique(),
    )

    return panel


def _add_forward_returns(
    panel: pd.DataFrame,
    cache_root: Path,
    start_date: str,
    end_date: str,
    horizon: int,
) -> pd.DataFrame:
    """计算前向收益并添加为 'returns' 列。返回修改后的面板。"""
    market_base = _find_market_data_dir(cache_root)
    if market_base is None:
        logger.error("Cannot find market data, returns will be NaN")
        panel["returns"] = np.nan
        return panel

    _ = sorted(panel["date"].unique())
    extra_end = pd.Timestamp(end_date) + pd.Timedelta(days=horizon * 5 + 10)
    fetch_end = extra_end.strftime("%Y-%m-%d")

    logger.info("Reading market data for forward returns (up to %s)...", fetch_end)

    try:
        from qdata.core.store.parquet import is_valid_parquet_file

        paths = [
            str(pf)
            for pf in sorted(market_base.glob("*.parquet"))
            if is_valid_parquet_file(pf)
        ]
        year_dirs = sorted(market_base.iterdir())
        filtered_dirs = [
            d
            for d in year_dirs
            if d.is_dir() and start_date <= d.name.replace("date=", "") <= fetch_end
        ]
        for d in filtered_dirs:
            for pf in sorted(d.iterdir()):
                if is_valid_parquet_file(pf):
                    paths.append(str(pf))

        if not paths:
            logger.error("No parquet files found in market data")
            panel["returns"] = np.nan
            return panel

        conn = duckdb.connect()
        try:
            path_list = ", ".join(
                f"'{p.replace(chr(39), chr(39) + chr(39))}'" for p in paths
            )
            close_df = conn.execute(
                f"SELECT symbol, date, close FROM read_parquet([{path_list}], hive_partitioning=true, union_by_name=true) "
                f"WHERE close IS NOT NULL AND adjust = 'hfq' "
                f"AND CAST(date AS DATE) >= CAST(? AS DATE) "
                f"AND CAST(date AS DATE) <= CAST(? AS DATE) "
                f"ORDER BY symbol, date",
                [start_date, fetch_end],
            ).fetchdf()
            if close_df.empty:
                # Real lakes (e.g. FullA) store raw adjust='none' + separate adj_factor table.
                close_df = conn.execute(
                    f"SELECT symbol, date, close FROM read_parquet([{path_list}], hive_partitioning=true, union_by_name=true) "
                    f"WHERE close IS NOT NULL "
                    f"AND (adjust IS NULL OR LOWER(CAST(adjust AS VARCHAR)) IN ('none', 'hfq', 'qfq', '')) "
                    f"AND CAST(date AS DATE) >= CAST(? AS DATE) "
                    f"AND CAST(date AS DATE) <= CAST(? AS DATE) "
                    f"ORDER BY symbol, date",
                    [start_date, fetch_end],
                ).fetchdf()
                adj_dir = market_base.parent / "adj_factor"
                if not close_df.empty and adj_dir.is_dir():
                    adj_paths = [
                        str(pf)
                        for pf in sorted(adj_dir.rglob("*.parquet"))
                        if is_valid_parquet_file(pf)
                    ]
                    if adj_paths:
                        adj_list = ", ".join(
                            f"'{p.replace(chr(39), chr(39) + chr(39))}'" for p in adj_paths
                        )
                        adj_df = conn.execute(
                            f"SELECT symbol, date, adj_factor FROM read_parquet([{adj_list}], hive_partitioning=true, union_by_name=true) "
                            f"WHERE adj_factor IS NOT NULL "
                            f"AND CAST(date AS DATE) >= CAST(? AS DATE) "
                            f"AND CAST(date AS DATE) <= CAST(? AS DATE)",
                            [start_date, fetch_end],
                        ).fetchdf()
                        if not adj_df.empty:
                            close_df["date"] = pd.to_datetime(close_df["date"])
                            adj_df["date"] = pd.to_datetime(adj_df["date"])
                            adj_df = adj_df.drop_duplicates(subset=["symbol", "date"], keep="last")
                            close_df = close_df.merge(
                                adj_df[["symbol", "date", "adj_factor"]],
                                on=["symbol", "date"],
                                how="left",
                            )
                            close_df["close"] = close_df["close"] * close_df["adj_factor"].fillna(1.0)
                            close_df = close_df.drop(columns=["adj_factor"])
        finally:
            conn.close()

        if close_df.empty:
            logger.error("Empty market data")
            panel["returns"] = np.nan
            return panel

        close_df["date"] = pd.to_datetime(close_df["date"])
        dedup_count = close_df.duplicated(subset=["symbol", "date"]).sum()
        if dedup_count:
            logger.warning(
                "Found %d duplicate (symbol, date) rows after adjust filter; dropping duplicates.",
                dedup_count,
            )
            close_df = close_df.drop_duplicates(subset=["symbol", "date"])

        close_df.sort_values(["symbol", "date"], inplace=True)
        close_df["date_fwd"] = close_df.groupby("symbol")["date"].shift(-horizon)
        close_df["close_fwd"] = close_df.groupby("symbol")["close"].shift(-horizon)
        close_df["gap_days"] = (close_df["date_fwd"] - close_df["date"]).dt.days
        close_df["returns"] = close_df["close_fwd"] / close_df["close"] - 1.0
        close_df.replace([np.inf, -np.inf], np.nan, inplace=True)
        close_df.loc[close_df["gap_days"] > horizon * 3, "returns"] = np.nan
        close_df.drop(columns=["close_fwd", "date_fwd", "gap_days"], inplace=True)

        panel = panel.merge(
            close_df[["symbol", "date", "returns"]],
            on=["symbol", "date"],
            how="left",
        )
    except Exception as e:
        logger.error("Failed to compute forward returns: %s", e)
        panel["returns"] = np.nan

    return panel


def _find_market_data_dir(cache_root: Path) -> Path | None:
    """Locate the market data stock_daily directory."""
    parents = cache_root.parents
    candidates = [
        cache_root / "market_data" / "daily" / "stock_daily",
        cache_root / "daily" / "stock_daily",
        cache_root.parent / "market_data" / "daily" / "stock_daily",
    ]
    if len(parents) > 1:
        candidates.append(parents[1] / "data_cache" / "market_data" / "daily" / "stock_daily")
    if len(parents) > 2:
        candidates.append(parents[2] / "data_cache" / "market_data" / "daily" / "stock_daily")
    candidates.append(
        Path(__file__).resolve().parent.parent.parent
        / "data_cache"
        / "market_data"
        / "daily"
        / "stock_daily"
    )
    for p in candidates:
        if p.exists():
            return p
    return None


__all__ = [
    "FACTORS_TO_EXCLUDE",
    "build_factor_panel",
]
