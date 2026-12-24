"""DuckDB 批量计算衍生列（post-sync hook）

同步完 `daily` plan 后调用，一次性计算：
1. stock_valuation.ps_ratio ← daily_basic.ps_ttm
2. stock_valuation.pcf_ratio ← daily_basic.pcf_ttm → financial_cashflow.operating_cf TTM
3. stock_valuation.peg_ratio ← financial_income LAG(4) 算 yoy → PEG
4. stock_daily.turnover_rate ← daily_basic.turnover_rate_f 补充
5. stock_valuation.turnover_ratio ← daily_basic.turnover_rate
6. stock_valuation.dv_ratio / dv_ttm ← meta/dividend 自算回填 (Bug 23)

Bug 23 修复：tushare daily_basic 在新股、亏损股、未股息股票上 dv_ratio / dv_ttm 大量返回 NaN
（实测最新日期 32% / 34% NaN）。从 meta/dividend 表按 ex_date 滚动 365d 求和 cash_dividend，
配合 stock_valuation.market_cap / total_shares 自算股息率回填：
  dv_per_share_1y = SUM(cash_dividend) OVER past 365 days by ex_date
  dv_ratio = dv_per_share_1y × total_shares / market_cap × 100  (单位%)
  dv_ttm ≈ dv_ratio（tushare 的 dv_ttm 同样基于过去 4 季度滚动 ≈ 365d）

用法（CLI 独立跑）:
  uv run python -m qdata.data_download.compute_derived_columns

用法（管道内）:
  from qdata.data_download.compute_derived_columns import run
"""

from __future__ import annotations

import logging
import shutil
import time
from pathlib import Path

import duckdb

from qdata.core.config import MARKET_DATA_DIR, TEMP_STAGING_DIR
from qdata.core.store.duckdb import build_parquet_from_clause
from qdata.core.store.parquet import PartitionManager, is_valid_parquet_file

logger = logging.getLogger(__name__)

MARKET = str(MARKET_DATA_DIR / "daily")
TMP = str(TEMP_STAGING_DIR / "derived_columns")


def _elapsed(t0: float) -> str:
    return f"{time.time() - t0:.1f}s"


def _table_from_clause(table: str, layer: str, fallback_rel: str) -> str:
    """Build a dual-layout-safe DuckDB FROM clause for *table* in *layer*."""
    _resolved_layer, loc, is_flat = PartitionManager(MARKET_DATA_DIR).resolve_table_location(
        table, layer
    )
    if loc is not None:
        if is_flat and is_valid_parquet_file(loc):
            files = [loc]
        elif loc.is_dir():
            files = sorted(p for p in loc.rglob("*.parquet") if is_valid_parquet_file(p))
        else:
            files = []
        if files:
            return build_parquet_from_clause(files, hive_partitioning=True, union_by_name=True)
    return f"read_parquet('{fallback_rel}', hive_partitioning=true, union_by_name=true)"


def _staging(name: str, tmp: str) -> str:
    p = Path(tmp) / name
    if p.exists():
        shutil.rmtree(p)
    p.mkdir(parents=True)
    return str(p)


def run() -> bool:
    t0 = time.time()
    Path(TMP).mkdir(parents=True, exist_ok=True)

    old_search = f"SET file_search_path = '{MARKET}'"
    con = duckdb.connect()
    con.execute(old_search)

    # Stage 1: stock_valuation
    staging_v = _staging("stock_valuation", TMP)
    staging_v_data = f"{staging_v}/data"

    logger.info("Computing stock_valuation derived columns (ps/pcf/peg)...")
    path = f"'{staging_v_data}'"
    div_rel = (
        "../event/dividend/**/*.parquet"
        if (MARKET_DATA_DIR / "event" / "dividend").exists()
        else "../meta/dividend/**/*.parquet"
    )
    sv_from = _table_from_clause("stock_valuation", "daily", "stock_valuation/**/*.parquet")
    fi_from = _table_from_clause("financial_income", "quarterly", "../quarterly/financial_income/**/*.parquet")
    db_from = _table_from_clause("daily_basic", "daily", "daily_basic/**/*.parquet")
    cf_from = _table_from_clause("financial_cashflow", "quarterly", "../quarterly/financial_cashflow/**/*.parquet")
    dv_from = _table_from_clause("dividend", "event", div_rel)
    sd_from = _table_from_clause("stock_daily", "daily", "stock_daily/**/*.parquet")
    con.execute(f"""
        COPY (
            WITH val AS (
                SELECT symbol, date::DATE date, pub_date,
                       pe_ratio, pe_ttm, pb_ratio, ps_ratio, pcf_ratio, peg_ratio,
                       market_cap, circulating_market_cap,
                       total_shares, circulating_shares,
                       dv_ratio, dv_ttm, turnover_ratio, _source
                FROM {sv_from}
            ),
            fi AS (
                SELECT symbol, report_date::DATE report_date,
                       (net_profit_parent - LAG(net_profit_parent, 4)
                            OVER (PARTITION BY symbol ORDER BY report_date))
                       / NULLIF(ABS(LAG(net_profit_parent, 4)
                            OVER (PARTITION BY symbol ORDER BY report_date)), 0) * 100
                       AS net_profit_yoy
                FROM {fi_from}
                WHERE report_type = 'quarterly'
            ),
            fi_noy AS (
                SELECT symbol, report_date, net_profit_yoy
                FROM fi WHERE net_profit_yoy IS NOT NULL
            ),
            fi_ranges AS (
                SELECT symbol, report_date, net_profit_yoy,
                       COALESCE(LEAD(report_date) OVER (PARTITION BY symbol ORDER BY report_date),
                                '9999-12-31'::DATE) AS next_report_date
                FROM fi_noy
            ),
            db AS (
                SELECT symbol, date::DATE AS date,
                       ps_ttm,
                       TRY_CAST(NULL AS DOUBLE) AS pcf_ttm,
                       turnover_rate
                FROM {db_from}
            ),
            -- PCF 三级回退: 从 operating_cf TTM 计算 (tushare pcf_ttm 自 2020 起全为 null)
            --
            -- operating_cf 是财报累计值（YTD：Q1/H1/9M/FY 各自是从年初累计到
            -- 当期），不是单季度发生额。原实现 SUM(...) ROWS BETWEEN 3
            -- PRECEDING 把最近 4 期累计值直接相加，等于 4×Q1+3×Q2+2×Q3+Q4，
            -- 系统性高估约 2.5 倍真实年度现金流，pcf_ratio 对应低估约 2.5 倍。
            -- 改用标准 TTM 累计值还原公式：
            --   TTM(当期) = YTD(当期) + FY(上一年年报) − YTD(上一年同期)
            -- FY 报告（12 月）本身已是全年累计，直接作为 TTM，不需要调整。
            -- 上一年同期或年报缺失时返回 NULL（不用当期 YTD 冒充 TTM，
            -- 那仍然是低估的，宁可让 pcf_ratio 保持缺失）。
            cf_raw AS (
                SELECT symbol,
                       report_date::DATE AS report_date,
                       operating_cf
                FROM {cf_from}
                WHERE report_type = 'quarterly' AND operating_cf IS NOT NULL
            ),
            cf_fy_prev AS (
                SELECT symbol, YEAR(report_date) AS fy_year,
                       operating_cf AS fy_operating_cf
                FROM cf_raw
                WHERE MONTH(report_date) = 12
            ),
            cf_ytd_prev AS (
                SELECT symbol, YEAR(report_date) AS py_year,
                       MONTH(report_date) AS py_month,
                       operating_cf AS py_operating_cf
                FROM cf_raw
            ),
            cf AS (
                SELECT
                    r.symbol, r.report_date, r.operating_cf,
                    CASE
                        WHEN MONTH(r.report_date) = 12 THEN r.operating_cf
                        WHEN fy.fy_operating_cf IS NOT NULL
                             AND py.py_operating_cf IS NOT NULL
                             THEN r.operating_cf + fy.fy_operating_cf - py.py_operating_cf
                    END AS cf_ttm
                FROM cf_raw r
                LEFT JOIN cf_fy_prev fy
                    ON r.symbol = fy.symbol AND fy.fy_year = YEAR(r.report_date) - 1
                LEFT JOIN cf_ytd_prev py
                    ON r.symbol = py.symbol
                    AND py.py_year = YEAR(r.report_date) - 1
                    AND py.py_month = MONTH(r.report_date)
                    AND MONTH(r.report_date) != 12
            ),
            cf_ranges AS (
                SELECT symbol, report_date, cf_ttm,
                       COALESCE(LEAD(report_date) OVER (PARTITION BY symbol ORDER BY report_date),
                                '9999-12-31'::DATE) AS next_report_date
                FROM cf
            ),
            -- Bug 23 修复：dv_ratio / dv_ttm 自算回填
            -- 从 meta/dividend 按每条记录的 ex_date 聚合：对每个 (symbol, date)，
            -- 求过去 365 天内（ex_date ∈ [date-365, date]）的 cash_dividend 滚动求和。
            -- 注意：cash_dividend 是每股派息（元），dv_ratio/dv_ttm 单位是百分数
            dv AS (
                SELECT
                    d.symbol AS symbol,
                    d.ex_date::DATE AS ex_date,
                    d.cash_dividend AS cash_dividend
                FROM {dv_from} d
                WHERE d.cash_dividend IS NOT NULL AND d.cash_dividend > 0
            ),
            -- 对每个 (symbol, date)，找过去 365d 落入的分红总额
            dv_1y AS (
                SELECT
                    v.symbol, v.date,
                    SUM(d.cash_dividend) AS dv_per_share_1y
                FROM val v
                LEFT JOIN dv d
                    ON LOWER(v.symbol) = LOWER(d.symbol)
                    AND d.ex_date <= v.date
                    AND d.ex_date >= v.date - 365
                GROUP BY v.symbol, v.date
            )
            SELECT
                v.pe_ratio, v.pe_ttm, v.pb_ratio,
                COALESCE(v.ps_ratio, db.ps_ttm) AS ps_ratio,
                COALESCE(v.pcf_ratio, db.pcf_ttm,
                    CASE WHEN cfr.cf_ttm IS NOT NULL AND cfr.cf_ttm != 0
                              AND v.market_cap > 0
                         THEN ROUND(v.market_cap / cfr.cf_ttm, 4)
                    END
                ) AS pcf_ratio,
                COALESCE(v.peg_ratio,
                    CASE WHEN v.pe_ratio > 0 AND fr.net_profit_yoy IS NOT NULL AND ABS(fr.net_profit_yoy) > 0
                         THEN ROUND(v.pe_ratio / ABS(fr.net_profit_yoy), 4)
                    END
                ) AS peg_ratio,
                v.symbol, v.date, v.pub_date,
                v.market_cap, v.circulating_market_cap,
                v.total_shares, v.circulating_shares,
                COALESCE(
                    v.dv_ratio,
                    CASE WHEN d1y.dv_per_share_1y IS NOT NULL
                              AND d1y.dv_per_share_1y > 0
                              AND v.market_cap > 0 AND v.total_shares > 0
                         THEN ROUND(d1y.dv_per_share_1y * v.total_shares / v.market_cap * 100, 4)
                    END
                ) AS dv_ratio,
                COALESCE(
                    v.dv_ttm,
                    CASE WHEN d1y.dv_per_share_1y IS NOT NULL
                              AND d1y.dv_per_share_1y > 0
                              AND v.market_cap > 0 AND v.total_shares > 0
                         THEN ROUND(d1y.dv_per_share_1y * v.total_shares / v.market_cap * 100, 4)
                    END
                ) AS dv_ttm,
                COALESCE(v.turnover_ratio, db.turnover_rate) AS turnover_ratio,
                v._source
            FROM val v
            LEFT JOIN db ON LOWER(v.symbol) = LOWER(db.symbol) AND v.date = db.date
            LEFT JOIN fi_ranges fr ON v.symbol = fr.symbol
                AND v.date >= fr.report_date
                AND v.date < fr.next_report_date
            LEFT JOIN cf_ranges cfr ON v.symbol = cfr.symbol
                AND v.date >= cfr.report_date
                AND v.date < cfr.next_report_date
            LEFT JOIN dv_1y d1y ON LOWER(v.symbol) = LOWER(d1y.symbol) AND v.date = d1y.date
        ) TO {path} (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (date), OVERWRITE_OR_IGNORE);
    """)
    logger.info("  stock_valuation done (%s)", _elapsed(t0))

    vpath = staging_v_data
    n_v, ps_n, pcf_n, peg_n, dv_n, dvttm_n, tr_n = con.execute(f"""
        SELECT count(*),
               count(CASE WHEN ps_ratio   IS NULL THEN 1 END),
               count(CASE WHEN pcf_ratio  IS NULL THEN 1 END),
               count(CASE WHEN peg_ratio  IS NULL THEN 1 END),
               count(CASE WHEN dv_ratio   IS NULL THEN 1 END),
               count(CASE WHEN dv_ttm     IS NULL THEN 1 END),
               count(CASE WHEN turnover_ratio IS NULL THEN 1 END)
        FROM read_parquet('{vpath}/**/*.parquet', hive_partitioning=true)
    """).fetchone()
    logger.info("  sv: %s rows, ps=%s pcf=%s peg=%s dv_ratio=%s dv_ttm=%s tr=%s nulls",
                f"{n_v:,}", f"{ps_n:,}", f"{pcf_n:,}", f"{peg_n:,}",
                f"{dv_n:,}", f"{dvttm_n:,}", f"{tr_n:,}")

    # Stage 2: stock_daily.turnover_rate ← daily_basic.turnover_rate_f
    staging_d = _staging("stock_daily", TMP)
    staging_d_data = f"{staging_d}/data"
    dpath = f"'{staging_d_data}'"

    logger.info("Computing stock_daily.turnover_rate...")
    con.execute(f"""
        COPY (
            SELECT
                cl.symbol, cl.date::DATE date,
                cl.open, cl.high, cl.low, cl.close, cl.pre_close,
                cl."change", cl.change_pct,
                CASE WHEN cl.amplitude IS NULL AND cl.pre_close IS NOT NULL AND cl.pre_close != 0
                     THEN ROUND((cl.high - cl.low) / cl.pre_close * 100, 2)
                     ELSE cl.amplitude
                END AS amplitude,
                cl.volume, cl.amount,
                COALESCE(cl.turnover_rate, db.turnover_rate_f) AS turnover_rate,
                cl.adjust, cl._source
            FROM {sd_from} cl
            LEFT JOIN {db_from} db
                ON LOWER(cl.symbol) = LOWER(db.symbol) AND cl.date = db.date
        ) TO {dpath} (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (date), OVERWRITE_OR_IGNORE);
    """)
    logger.info("  stock_daily done (%s)", _elapsed(t0))

    dp = staging_d_data
    n_d, tr_n = con.execute(f"""
        SELECT count(*), count(CASE WHEN turnover_rate IS NULL THEN 1 END)
        FROM read_parquet('{dp}/**/*.parquet', hive_partitioning=true)
    """).fetchone()
    logger.info("  sd: %s rows, turnover_rate=%s nulls", f"{n_d:,}", f"{tr_n:,}")

    # ── Post-processing: Rename DuckDB-generated data_0.parquet → data.parquet ──
    # DuckDB's COPY TO with PARTITION_BY auto-generates "data_0.parquet" etc.
    # Rename them to "data.parquet" for cross-pipeline filename consistency.
    for _staging_dir, _label in [(staging_v_data, "stock_valuation"),
                                 (staging_d_data, "stock_daily")]:
        for _part_dir in Path(_staging_dir).glob("date=*"):
            for _p in _part_dir.glob("data_*.parquet"):
                _target = _part_dir / "data.parquet"
                if _p.name == "data.parquet":
                    continue
                if _target.exists():
                    _p.unlink()
                    continue
                _p.rename(_target)
        logger.info("  %s: normalized parquet filenames → data.parquet", _label)


    # Stage 3: Swap
    logger.info("Swapping staging to production...")
    _swap_in([
        (staging_v_data, f"{MARKET}/stock_valuation"),
        (staging_d_data, f"{MARKET}/stock_daily"),
    ])

    logger.info("Swap done (%s)", _elapsed(t0))
    return True


def _swap_in(pairs: list[tuple[str, str]]) -> None:
    """把 staging 目录换到正式目录，失败时把已换掉的表全部回滚。

    原实现在 rename 之间崩溃会留下"正式目录不存在"的状态，且备份紧接着
    被 rmtree，无从恢复。这里保留备份直到全部 rename 成功。
    """
    backups: list[tuple[Path, Path]] = []  # (live, backup)
    try:
        for staging, live_str in pairs:
            live = Path(live_str)
            backup = live.with_name(live.name + "_bak2")
            if backup.exists():
                shutil.rmtree(backup)
            if live.exists():
                live.rename(backup)
                backups.append((live, backup))
            Path(staging).rename(live)
    except Exception:
        for live, backup in reversed(backups):
            if live.exists():
                shutil.rmtree(live)
            backup.rename(live)
        logger.exception("Swap failed, rolled back to previous data")
        raise

    for _, backup in backups:
        shutil.rmtree(backup)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    run()
