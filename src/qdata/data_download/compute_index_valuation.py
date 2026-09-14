"""指数 PE/PB 聚合计算。

数据来源优先级:
  1. Tushare index_dailybasic（直接估值，7 个主要指数）
  2. 成分股聚合（stock_valuation + index_components，其余指数）

用法:
  uv run python -m qdata.data_download.compute_index_valuation --start 2018-01-01 --end 2026-05-25
  uv run python -m qdata.data_download.compute_index_valuation --validate
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from qdata.core.config import MARKET_DATA_DIR
from qdata.schemas import TABLES
from qdata.core.store.manager import StoreManager
from qdata.data.router import AutoDataSource
from qdata.data.tushare_adapter import TushareDataSource
from qdata.data_download.config import INDEX_VALUATION_CODES

logger = logging.getLogger(__name__)

# Tushare index_dailybasic 支持的指数（直接估值，最准确）
TUSHARE_INDICES = {
    "000001.SH",  # 上证指数
    "000016.SH",  # 上证50
    "000300.SH",  # 沪深300
    "000905.SH",  # 中证500
    "399001.SZ",  # 深证成指
    "399005.SZ",  # 中小板指
    "399006.SZ",  # 创业板指
}

# ── helpers ──────────────────────────────────────────────────────────────


def _norm_symbol(sym: str) -> str:
    if "." in sym:
        code, suffix = sym.split(".", 1)
        return f"{code}.{suffix.upper()}"
    return sym.upper()


# ── Tushare 直接估值 ─────────────────────────────────────────────────────


def fetch_tushare_valuation(
    indices: list[str],
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """从 Tushare index_dailybasic 获取指数直接估值。

    Returns: DataFrame with columns [index_code, date, pe, pb, dividend_yield]
    """
    ts = TushareDataSource()
    all_dfs: list[pd.DataFrame] = []

    for idx in indices:
        if idx not in TUSHARE_INDICES:
            continue
        try:
            df = ts.get_index_valuation(idx, start_date=start_date, end_date=end_date)
        except Exception as e:
            logger.warning("Tushare %s: %s", idx, e)
            continue
        if df is None or df.empty:
            logger.info("Tushare %s: no data [%s ~ %s]", idx, start_date, end_date)
            continue

        result = pd.DataFrame({
            "index_code": idx,
            "date": df.index if isinstance(df.index, pd.DatetimeIndex) else pd.to_datetime(df["date"]),
            "pe": df.get("pe", np.nan).astype(float),
            "pb": df.get("pb", np.nan).astype(float),
            # Tushare index_dailybasic 只返回 pe/pe_ttm/pb/市值/换手率等，不含股息率
            # （dv_ratio/dv_ttm 仅在个股 daily_basic 中）。此处保留列以对齐下游 schema，
            # 值置 NaN；需要指数股息率时应走成分股聚合，而非本直连路径。
            "dividend_yield": np.nan,
        })
        result = result.dropna(subset=["pe", "pb"], how="all").reset_index(drop=True)
        if not result.empty:
            all_dfs.append(result)
            logger.info("Tushare %s: %d rows [%s ~ %s]", idx, len(result), start_date, end_date)

    if not all_dfs:
        return pd.DataFrame()

    combined = pd.concat(all_dfs, ignore_index=True)
    combined["date"] = pd.to_datetime(combined["date"])
    return combined


# ── 聚合计算（成分股估值 → 指数估值） ──────────────────────────────────


def compute_aggregation(
    indices: list[str],
    start_date: str,
    end_date: str,
    manager: StoreManager,
) -> pd.DataFrame:
    """从 stock_valuation + index_components 聚合指数 PE/PB。

    逻辑:
      1. 使用最新的成分股列表（index_components 最新快照）
      2. 读取 stock_valuation 全量数据
      3. 对每个指数 × 交易日，计算市值加权 PE/PB

    Returns: DataFrame with columns [index_code, date, pe, pb, dividend_yield]
    """
    ic = manager.read("index_components")
    if ic is None or ic.empty:
        logger.warning("No index_components data available for aggregation")
        return pd.DataFrame()

    ic["symbol"] = ic["symbol"].apply(_norm_symbol)
    # 取每个指数的最新成分股快照
    latest_components = {}
    for idx in indices:
        sub = ic[ic["index_code"] == idx]
        if sub.empty:
            continue
        latest_date = sub["date"].max()
        comps = sub[sub["date"] == latest_date]["symbol"].unique().tolist()
        latest_components[idx] = comps

    if not latest_components:
        return pd.DataFrame()

    # 2. 读取个股估值（按日期分块读取避免 OOM）
    sv = manager.read("stock_valuation")
    if sv is None or sv.empty:
        logger.warning("No stock_valuation data available for aggregation")
        return pd.DataFrame()

    sv["symbol"] = sv["symbol"].apply(_norm_symbol)
    sv["date"] = pd.to_datetime(sv["date"])
    sv = sv[(sv["date"] >= pd.Timestamp(start_date)) & (sv["date"] <= pd.Timestamp(end_date))]
    if sv.empty:
        return pd.DataFrame()

    pe_col = "pe_ratio"
    pb_col = "pb_ratio"

    all_dfs: list[pd.DataFrame] = []

    for idx in indices:
        comps = latest_components.get(idx)
        if not comps:
            logger.info("Agg %s: no components, skip", idx)
            continue

        idx_val = sv[sv["symbol"].isin(comps)].copy()
        if idx_val.empty:
            logger.info("Agg %s: no valuation data for components", idx)
            continue

        # Use market_cap as weight (index official uses total mcap);
        # fall back to circulating_market_cap if market_cap missing
        w_col = "market_cap" if "market_cap" in idx_val.columns else "circulating_market_cap"

        results = []
        for day, grp in idx_val.groupby(idx_val["date"].dt.date):
            day_val = grp.dropna(subset=[pe_col, pb_col])
            if day_val.empty:
                continue

            # PE: harmonic mean (Total MCap / Total Earnings), exclude negative PE + P1~P99 trim
            pos = day_val[day_val[pe_col] > 0].copy()
            if not pos.empty and w_col in pos.columns:
                lo, hi = pos[pe_col].quantile(0.01), pos[pe_col].quantile(0.99)
                pos = pos[(pos[pe_col] >= lo) & (pos[pe_col] <= hi)]
            if not pos.empty and w_col in pos.columns and pos[w_col].notna().any():
                w = pos[w_col].clip(lower=0)
                w_sum = w.sum()
                if w_sum > 0 and (w / pos[pe_col]).sum() > 0:
                    pe = w_sum / (w / pos[pe_col]).sum()
                else:
                    pe = pos[pe_col].median()
            elif not pos.empty:
                pe = pos[pe_col].median()
            else:
                pe = None

            # PB: harmonic mean (Total MCap / Total Book Value), same formula as PE
            if w_col in day_val.columns and day_val[w_col].notna().any():
                w = day_val[w_col].clip(lower=0)
                w_sum = w.sum()
                if w_sum > 0 and (w / day_val[pb_col]).sum() > 0:
                    pb = w_sum / (w / day_val[pb_col]).sum()
                else:
                    pb = day_val[pb_col].median()
            else:
                pb = day_val[pb_col].median()

            if pe is None and pb is None:
                continue
            results.append({
                "index_code": idx,
                "date": pd.Timestamp(day),
                "pe": pe,
                "pb": pb,
                "dividend_yield": np.nan,
            })

        if not results:
            logger.info("Agg %s: no results [%s ~ %s]", idx, start_date, end_date)
            continue

        df_idx = pd.DataFrame(results)
        all_dfs.append(df_idx)
        n_stocks = len(comps)
        n_covered = idx_val["symbol"].nunique()
        logger.info(
            "Agg %s: %d rows, %d/%d components [%s ~ %s]",
            idx, len(df_idx), n_covered, n_stocks, start_date, end_date,
        )

    if not all_dfs:
        return pd.DataFrame()

    combined = pd.concat(all_dfs, ignore_index=True)
    combined["date"] = pd.to_datetime(combined["date"])
    return combined


# ── validate ─────────────────────────────────────────────────────────────


def validate(
    ds: AutoDataSource | None = None, manager: StoreManager | None = None
) -> dict:
    """验证计算结果 vs AKShare 直接 PE/PB（仅 000300.SH, 000016.SH, 000905.SH）。"""
    ds = ds or AutoDataSource()
    manager = manager or StoreManager(str(MARKET_DATA_DIR), table_registry=TABLES)

    computed = manager.read("index_valuation")
    if computed is None or computed.empty:
        return {"error": "No computed data in index_valuation"}

    # 重新从数据源拉取 AKShare 参考值
    refs = []
    for idx in ["000300.SH", "000016.SH", "000905.SH"]:
        try:
            ref = ds.get_index_valuation(idx, start_date="2020-01-01", end_date="2026-05-25")
            if ref is not None and not ref.empty:
                ref["index_code"] = idx
                refs.append(ref)
        except Exception as e:
            logger.debug("AKShare index_valuation ref failed for %s: %s", idx, e)

    if not refs:
        return {"error": "No AKShare reference data"}

    ref_df = pd.concat(refs, ignore_index=True)
    ref_df["date"] = pd.to_datetime(ref_df["date"])

    comp = computed[["index_code", "date", "pe", "pb"]].copy()
    comp["date"] = pd.to_datetime(comp["date"])
    ref = ref_df[["index_code", "date", "pe", "pb"]].copy()

    merged = comp.merge(ref, on=["index_code", "date"], suffixes=("_comp", "_ref"))
    if merged.empty:
        return {"error": "No overlapping data for validation"}

    merged = merged.dropna(subset=["pe_comp", "pe_ref", "pb_comp", "pb_ref"])
    merged = merged[(merged["pe_ref"] > 0) & (merged["pe_comp"] > 0)]

    if merged.empty:
        return {"error": "No valid comparison points"}

    pe_diff = (merged["pe_comp"] - merged["pe_ref"]).abs()
    pb_diff = (merged["pb_comp"] - merged["pb_ref"]).abs()

    result = {
        "points": len(merged),
        "mae_pe": round(pe_diff.mean(), 4),
        "mape_pe": round((pe_diff / merged["pe_ref"] * 100).mean(), 2),
        "mae_pb": round(pb_diff.mean(), 4),
        "mape_pb": round((pb_diff / merged["pb_ref"].replace(0, np.nan) * 100).mean(), 2),
        "details": [],
    }

    for _, row in merged.head(10).iterrows():
        result["details"].append({
            "index": row["index_code"],
            "date": str(row["date"].date()),
            "pe_comp": round(row["pe_comp"], 2),
            "pe_ref": round(row["pe_ref"], 2),
            "pb_comp": round(row["pb_comp"], 2),
            "pb_ref": round(row["pb_ref"], 2),
        })

    return result


# ── CLI ──────────────────────────────────────────────────────────────────


def main():
    parser = argparse.ArgumentParser(description="指数 PE/PB 聚合计算")
    parser.add_argument("--start", default="2018-01-01", help="起始日期")
    parser.add_argument("--end", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"), help="截止日期")
    parser.add_argument("--date", help="单日模式（覆盖 --start/--end）")
    parser.add_argument("--validate", action="store_true", help="验证 vs AKShare")
    parser.add_argument("--indices", nargs="*", default=None, help="指定指数代码")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    if args.validate:
        logger.info("=== Validation ===")
        result = validate()
        if "error" in result:
            logger.error("Validation failed: %s", result["error"])
            return 1
        logger.info("Comparison points: %d", result["points"])
        logger.info("PE  MAE=%.4f  MAPE=%.2f%%", result["mae_pe"], result["mape_pe"])
        logger.info("PB  MAE=%.4f  MAPE=%.2f%%", result["mae_pb"], result["mape_pb"])
        logger.info("Sample:")
        for d in result["details"]:
            logger.info(
                "  %s %s  PE(calc=%.2f ref=%.2f)  PB(calc=%.2f ref=%.2f)",
                d["index"], d["date"],
                d["pe_comp"], d["pe_ref"], d["pb_comp"], d["pb_ref"],
            )
        return 0

    return _run(start=args.date or args.start, end=args.date or args.end, indices=args.indices)


def run(start: str | None = None, end: str | None = None) -> int:
    """Programmatic entry point: compute index valuation for a date range.

    Args:
        start: Start date YYYY-MM-DD (defaults to today)
        end: End date YYYY-MM-DD (defaults to today)

    Returns: 0 on success, 1 on failure
    """
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    start = start or today
    end = end or today
    return _run(start=start, end=end, indices=None)


def _run(start: str, end: str, indices: list[str] | None) -> int:
    """Compute and write index valuation, no argparse involved."""
    indices = indices or INDEX_VALUATION_CODES
    manager = StoreManager(str(MARKET_DATA_DIR), table_registry=TABLES)

    combined: list[pd.DataFrame] = []
    tushare_indices = [i for i in indices if i in TUSHARE_INDICES]
    if tushare_indices:
        tushare_df = fetch_tushare_valuation(tushare_indices, start, end)
        if not tushare_df.empty:
            combined.append(tushare_df)
            logger.info("Tushare: %d rows", len(tushare_df))

    agg_indices = [i for i in indices if i not in TUSHARE_INDICES]
    if agg_indices:
        agg_df = compute_aggregation(agg_indices, start, end, manager)
        if not agg_df.empty:
            combined.append(agg_df)
            logger.info("Aggregation: %d rows", len(agg_df))

    if not combined:
        logger.warning("No results from any phase")
        return 1

    all_data = pd.concat(combined, ignore_index=True)
    all_data["date"] = pd.to_datetime(all_data["date"])

    for day, group in all_data.groupby(all_data["date"].dt.date):
        part_str = str(day)
        manager.upsert_write("index_valuation", group, partition_value=part_str)

    logger.info("Total written: %d rows across %d dates", len(all_data), all_data["date"].nunique())
    return 0


if __name__ == "__main__":
    sys.exit(main())
