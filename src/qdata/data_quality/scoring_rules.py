from __future__ import annotations

import os
import time
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from qdata.core.config import PROJECT_ROOT as _QDATA_PROJECT_ROOT, TEMP_VALIDATION_DIR as _QDATA_TEMP_VALIDATION_DIR
PROJECT_ROOT = str(_QDATA_PROJECT_ROOT)
DEFAULT_OUTPUT_DIR = str(_QDATA_TEMP_VALIDATION_DIR)


from .comparator import ALL_CONFIGS, compare_sources
from .scoring_utils import _KNOWN_STALE, _get_field_categories
from .source_registry import registry
from .sources import fetch_from_sources
from .symbols import get_random_symbols

# ---------------------------------------------------------------------------
# Dimension scorers
# ---------------------------------------------------------------------------


def score_completeness() -> dict[str, Any]:
    """Score 1: 完整性 — 检查本地 Parquet 存储的覆盖率.

    数据来源: 读取本地缓存文件 (data_cache/market_data/)
    """
    from qdata.core.config import MARKET_DATA_DIR

    base = Path(MARKET_DATA_DIR)

    results: dict[str, Any] = {}

    # Collect tables and their stats
    table_stats: dict[str, dict] = {}

    # Table primary keys mapping - 尽量覆盖所有表
    _PRIMARY_KEYS = {
        # 日线表
        "stock_daily": "symbol, date",
        "stock_valuation": "symbol, date",
        "index_daily": "index_code, date",
        "index_valuation": "index_code, date",
        "index_weekly": "index_code, date",
        "index_monthly": "index_code, date",
        "industry_daily": "industry_code, date",
        "stock_minute": "symbol, date, time",
        "stock_weekly": "symbol, date",
        "stock_monthly": "symbol, date",
        # 每日基础
        "adj_factor": "symbol, date",
        "money_flow": "symbol, date",
        "margin_trading": "symbol, date",
        # 龙虎榜
        "dragon_tiger": "symbol, date",
        "dragon_tiger_detail": "symbol, date",
        # 北向资金
        "north_holdings": "symbol, date",
        "north_money": "date",
        # 宏观
        "bond_yield": "bond_code, date",
        "crude_oil": "date",
        "gold_price": "date",
        "shibor_rate": "date",
        "cpi_data": "date",
        "ppi_data": "date",
        "gdp_data": "date",
        "m2_supply": "date",
        "social_financing": "date",
        "foreign_trade": "date",
        "macro_indicator": "date, indicator",
        "currency_exchange_rate": "date",
        "ah_premium": "symbol, date",
        # 封板数据
        "limit_data": "symbol, date",
        "limit_up_pool": "symbol, date",
        "limit_down_pool": "symbol, date",
        "limit_stats": "date",
        "block_trade": "date",
        # 实时行情
        "market_spot": "symbol, date",
        # Meta 表
        "stock_info": "symbol",
        "trading_calendar": "calendar_date",
        "industry": "symbol",
        "concept_list": "concept_code",
        "etf_list": "etf_code",
        "lof_list": "lof_code",
        "convert_bond_list": "bond_code",
        "name_history": "symbol, effective_date",
        "st_history": "symbol, date",
        "dividend": "symbol, ex_date",
        # 季度表
        "analyst_forecast": "symbol, report_date",
        "finance_indicators": "symbol, report_date",
        "financial_income": "symbol, report_date",
        "financial_balance": "symbol, report_date",
        "financial_cashflow": "symbol, report_date",
        "goodwill": "symbol, report_date",
        "institution_holdings": "symbol, report_date, institution_code",
        "shareholder": "symbol, report_date",
        "top_shareholders": "symbol, report_date",
        "top10_float_shareholders": "symbol, report_date",
    }

    # 补充命令映射 - 根据表名和数据来源映射到正确的命令
    # phase1/phase2 的 --end 默认是今天，不需要写死日期
    _FILL_CMD_MAP = {
        # Phase 1 (Tushare) - 指数月线、ETF历史等
        "stock_monthly": "uv run analysis-v2 data phase1 --batch 1",
        "index_weekly": "uv run analysis-v2 data phase1 --batch 0",
        "index_monthly": "uv run analysis-v2 data phase1 --batch 0",
        "block_trade": "uv run analysis-v2 data phase1 --batch 0",
        # Phase 2 (Lixinger) - 宏观数据、股东数据等
        "gold_price": "uv run analysis-v2 data phase2 --batch 1",
        "crude_oil": "uv run analysis-v2 data phase2 --batch 1",
        "cpi_data": "uv run analysis-v2 data phase2 --batch 1",
        "ppi_data": "uv run analysis-v2 data phase2 --batch 1",
        "gdp_data": "uv run analysis-v2 data phase2 --batch 1",
        "m2_supply": "uv run analysis-v2 data phase2 --batch 1",
        "social_financing": "uv run analysis-v2 data phase2 --batch 1",
        "foreign_trade": "uv run analysis-v2 data phase2 --batch 1",
        "currency_exchange_rate": "uv run analysis-v2 data phase2 --batch 1",
        "macro_indicator": "uv run analysis-v2 data phase2 --batch 1",
        "top10_float_shareholders": "uv run analysis-v2 data phase2 --batch 2",
        # Staged (东方财富等) - 日线、资金流、封板、Meta表等
        "stock_daily": "uv run analysis-v2 data staged",
        "stock_valuation": "uv run analysis-v2 data staged",
        "stock_weekly": "uv run analysis-v2 data staged",
        "stock_minute": "uv run analysis-v2 data staged",
        "adj_factor": "uv run analysis-v2 data staged",
        "index_daily": "uv run analysis-v2 data staged",
        "index_valuation": "uv run analysis-v2 data staged",
        "industry_daily": "uv run analysis-v2 data staged",
        "money_flow": "uv run analysis-v2 data staged",
        "margin_trading": "uv run analysis-v2 data staged",
        "north_holdings": "uv run analysis-v2 data staged",
        "north_money": "uv run analysis-v2 data staged",
        "dragon_tiger": "uv run analysis-v2 data staged",
        "dragon_tiger_detail": "uv run analysis-v2 data staged",
        "bond_yield": "uv run analysis-v2 data staged",
        "shibor_rate": "uv run analysis-v2 data staged",
        "limit_data": "uv run analysis-v2 data staged",
        "limit_up_pool": "uv run analysis-v2 data staged",
        "limit_down_pool": "uv run analysis-v2 data staged",
        "limit_stats": "uv run analysis-v2 data staged",
        "ah_premium": "uv run analysis-v2 data staged",
        "market_spot": "uv run analysis-v2 data staged",
        # Meta 表
        "stock_info": "uv run analysis-v2 data staged",
        "trading_calendar": "uv run analysis-v2 data staged",
        "industry": "uv run analysis-v2 data staged",
        "concept_list": "uv run analysis-v2 data staged",
        "etf_list": "uv run analysis-v2 data staged",
        "lof_list": "uv run analysis-v2 data staged",
        "convert_bond_list": "uv run analysis-v2 data staged",
        "name_history": "uv run analysis-v2 data staged",
        "st_history": "uv run analysis-v2 data staged",
        "dividend": "uv run analysis-v2 data staged",
        # 财务数据 (staged 中通过 fetch_staged 批量下载)
        "analyst_forecast": "uv run analysis-v2 data staged",
        "finance_indicators": "uv run analysis-v2 data staged",
        "financial_income": "uv run analysis-v2 data staged",
        "financial_balance": "uv run analysis-v2 data staged",
        "financial_cashflow": "uv run analysis-v2 data staged",
        "goodwill": "uv run analysis-v2 data staged",
        "institution_holdings": "uv run analysis-v2 data staged",
        "shareholder": "uv run analysis-v2 data staged",
        "top_shareholders": "uv run analysis-v2 data staged",
    }

    # 数据源参数 - 从 registry 获取 token 配置
    def _check_token(env_var: str) -> bool:
        return bool(os.environ.get(env_var))

    _SOURCE_PARAMS = {
        "tushare": (registry.get_token_env("tushare") or "", "环境变量"),
        "eastmoney": (None, "无需 Token，公开 API"),
        "lixinger": (registry.get_token_env("lixinger") or "", "环境变量"),
        "akshare": (None, "无需 Token，公开 API"),
        "baostock": (None, "无需 Token，公开 API"),
        "NBS": (None, "国家统计局，公开数据"),
    }

    # 检测 token 是否配置
    source_available = {}
    for src, (env_var, desc) in _SOURCE_PARAMS.items():
        if env_var:
            source_available[src] = _check_token(env_var)
        else:
            source_available[src] = True  # 不需要 token 的默认可用

    # Daily partitioned tables
    daily_dir = base / "daily"
    if daily_dir.exists():
        for table_dir in sorted(daily_dir.iterdir()):
            if not table_dir.is_dir():
                continue
            table_name = table_dir.name
            from qdata.core.store.parquet import is_valid_parquet_file

            date_dirs = sorted(table_dir.glob("date=*"))
            coarse_files = sorted(
                p for p in table_dir.glob("*.parquet") if is_valid_parquet_file(p)
            )
            total_dates = len(date_dirs)
            total_symbols = set()
            total_rows = 0
            min_date = None
            max_date = None
            all_columns: list[str] = []
            null_rates: dict[str, float] = {}

            # Sample dates for speed: read first 5 + last 5 (plus coarse parquet files)
            sample_dates = (
                date_dirs[:5] + date_dirs[-5:] if len(date_dirs) > 10 else date_dirs
            )
            candidate_files = []
            for dd in sample_dates:
                parts = [p for p in dd.glob("*.parquet") if is_valid_parquet_file(p)]
                if parts:
                    candidate_files.append(parts[0])
            if coarse_files:
                sample_coarse = (
                    coarse_files[:3] + coarse_files[-3:]
                    if len(coarse_files) > 6
                    else coarse_files
                )
                candidate_files.extend(sample_coarse)
                if total_dates == 0:
                    seen_dates = set()
                    for cf in coarse_files:
                        try:
                            dcol = pd.read_parquet(cf, columns=["date"])["date"]
                            seen_dates.update(dcol.dropna().astype(str).str[:10].unique())
                        except Exception:
                            pass
                    total_dates = len(seen_dates)
            sample_files = []
            for p in candidate_files:
                try:
                    sample_files.append(p)
                    # Read full file first, then check column existence
                    # to handle schema drift (old partitions missing 'date' column)
                    df = pd.read_parquet(p)
                    total_rows += len(df)
                    if "symbol" in df.columns:
                        total_symbols.update(df["symbol"].dropna().unique())
                    if "date" in df.columns:
                        dates = pd.to_datetime(df["date"], errors="coerce").dropna()
                        if len(dates):
                            d_min = dates.min()
                            d_max = dates.max()
                            if min_date is None or d_min < min_date:
                                min_date = d_min
                            if max_date is None or d_max > max_date:
                                max_date = d_max
                except Exception:
                    pass

            # Calculate null rates and collect all columns from sample files
            if sample_files:
                try:
                    for pf in sample_files[:3]:  # Sample up to 3 files for null rates
                        sample_df = pd.read_parquet(pf)
                        if not all_columns:
                            all_columns = list(sample_df.columns)

                        # Determine field categories based on schema
                        required_fields, optional_fields, missing_fields = (
                            _get_field_categories(table_name, list(sample_df.columns))
                        )

                        for col in sample_df.columns:
                            null_count = sample_df[col].isna().sum()
                            rate = round(null_count / len(sample_df) * 100, 2)
                            is_optional = col in optional_fields
                            # Aggregate null rates across files (keep the higher rate for consistency)
                            if col in null_rates:
                                existing = null_rates[col]["rate"]
                                null_rates[col] = {
                                    "rate": max(existing, rate),
                                    "optional": is_optional,
                                }
                            else:
                                null_rates[col] = {
                                    "rate": rate,
                                    "optional": is_optional,
                                }
                except Exception:
                    pass

            table_stats[table_name] = {
                "type": "daily",
                "dates": total_dates,
                "symbols": len(total_symbols),
                "rows": total_rows,
                "min_date": str(min_date.date()) if min_date else None,
                "max_date": str(max_date.date()) if max_date else None,
                "primary_key": _PRIMARY_KEYS.get(table_name, "-"),
                "null_rates": null_rates,
                "columns": all_columns,
                "fill_cmd": _FILL_CMD_MAP.get(
                    table_name, "uv run analysis-v2 data staged"
                ),
                "cache_path": str(table_dir.relative_to(base)),
            }

    # Meta tables (supports both flat files and partitioned directories)
    meta_dir = base / "meta"
    if meta_dir.exists():
        for f in sorted(meta_dir.glob("*.parquet")):
            table_name = f.stem
            try:
                df = pd.read_parquet(f)
                null_rates = {}
                required_fields, optional_fields, missing_fields = (
                    _get_field_categories(table_name, list(df.columns))
                )
                for col in df.columns:
                    null_count = df[col].isna().sum()
                    rate = round(null_count / len(df) * 100, 2)
                    is_optional = col in optional_fields
                    null_rates[col] = {"rate": rate, "optional": is_optional}
                table_stats[table_name] = {
                    "type": "meta",
                    "rows": len(df),
                    "cols": len(df.columns),
                    "null_rates": null_rates,
                    "columns": list(df.columns),
                    "primary_key": _PRIMARY_KEYS.get(table_name, "-"),
                    "min_date": None,
                    "max_date": None,
                    "fill_cmd": _FILL_CMD_MAP.get(
                        table_name, "uv run analysis-v2 data staged"
                    ),
                    "cache_path": str(f.relative_to(base)),
                }
            except Exception:
                pass
        for table_dir in sorted(meta_dir.iterdir()):
            if not table_dir.is_dir():
                continue
            table_name = table_dir.name
            if table_name in table_stats:
                continue
            partition_dirs = sorted(table_dir.glob("*=*"))
            total_rows = 0
            null_rates = {}
            all_columns = []
            for d in partition_dirs[:3]:
                try:
                    parts = list(d.glob("*.parquet"))
                    if parts:
                        df = pd.read_parquet(parts[0])
                        total_rows += len(df)
                        if not all_columns:
                            all_columns = list(df.columns)
                        if not null_rates:
                            required_fields, optional_fields, missing_fields = (
                                _get_field_categories(table_name, list(df.columns))
                            )
                            for col in df.columns:
                                null_count = df[col].isna().sum()
                                rate = round(null_count / len(df) * 100, 2)
                                is_optional = col in optional_fields
                                null_rates[col] = {
                                    "rate": rate,
                                    "optional": is_optional,
                                }
                except Exception:
                    pass
            table_stats[table_name] = {
                "type": "meta",
                "rows": total_rows,
                "partitions": len(partition_dirs),
                "null_rates": null_rates,
                "columns": all_columns,
                "primary_key": _PRIMARY_KEYS.get(table_name, "-"),
                "min_date": None,
                "max_date": None,
                "fill_cmd": _FILL_CMD_MAP.get(
                    table_name, "uv run analysis-v2 data staged"
                ),
                "cache_path": str(table_dir.relative_to(base)),
            }

    # Quarterly tables (partitioned: quarterly/{table}/report_date=YYYY-MM-DD/data.parquet)
    q_dir = base / "quarterly"
    if q_dir.exists():
        for table_dir in sorted(q_dir.iterdir()):
            if not table_dir.is_dir():
                continue
            table_name = table_dir.name
            from qdata.core.store.parquet import is_valid_parquet_file

            date_dirs = sorted(table_dir.glob("report_date=*"))
            coarse_files = sorted(
                p for p in table_dir.glob("*.parquet") if is_valid_parquet_file(p)
            )
            total_dates = len(date_dirs)
            total_symbols = set()
            total_rows = 0
            min_date = None
            max_date = None
            null_rates: dict[str, float] = {}
            all_columns: list[str] = []

            sample_dates = (
                date_dirs[:5] + date_dirs[-5:] if len(date_dirs) > 10 else date_dirs
            )
            candidate_files = []
            for dd in sample_dates:
                parts = [p for p in dd.glob("*.parquet") if is_valid_parquet_file(p)]
                if parts:
                    candidate_files.append(parts[0])
            if coarse_files:
                sample_coarse = (
                    coarse_files[:3] + coarse_files[-3:]
                    if len(coarse_files) > 6
                    else coarse_files
                )
                candidate_files.extend(sample_coarse)
                if total_dates == 0:
                    seen_rdates = set()
                    for cf in coarse_files:
                        try:
                            rcol = pd.read_parquet(cf, columns=["report_date"])["report_date"]
                            seen_rdates.update(rcol.dropna().astype(str).str[:10].unique())
                        except Exception:
                            pass
                    total_dates = len(seen_rdates)
            for p in candidate_files:
                try:
                    df = pd.read_parquet(p)
                    total_rows += len(df)
                    if "symbol" in df.columns:
                        total_symbols.update(df["symbol"].dropna().unique())
                    if "report_date" in df.columns:
                        dates = pd.to_datetime(
                            df["report_date"], errors="coerce"
                        ).dropna()
                        if len(dates):
                            d_min = dates.min()
                            d_max = dates.max()
                            if min_date is None or d_min < min_date:
                                min_date = d_min
                            if max_date is None or d_max > max_date:
                                max_date = d_max
                    if not all_columns:
                        all_columns = list(df.columns)
                    if not null_rates:
                        required_fields, optional_fields, missing_fields = (
                            _get_field_categories(table_name, list(df.columns))
                        )
                        for col in df.columns:
                            null_count = df[col].isna().sum()
                            rate = round(null_count / len(df) * 100, 2)
                            is_optional = col in optional_fields
                            null_rates[col] = {"rate": rate, "optional": is_optional}
                except Exception:
                    pass
            table_stats[table_name] = {
                "type": "quarterly",
                "dates": total_dates,
                "symbols": len(total_symbols),
                "rows": total_rows,
                "min_date": str(min_date.date()) if min_date else None,
                "max_date": str(max_date.date()) if max_date else None,
                "primary_key": _PRIMARY_KEYS.get(table_name, "-"),
                "null_rates": null_rates,
                "columns": all_columns,
                "fill_cmd": _FILL_CMD_MAP.get(
                    table_name, "uv run analysis-v2 data phase2 --batch 2"
                ),
                "cache_path": str(table_dir.relative_to(base)),
            }

    # Store source params and fill cmd map in results
    results["source_params"] = {k: v[1] for k, v in _SOURCE_PARAMS.items()}
    results["source_params_available"] = source_available

    # Score calculation
    # Completeness = how many tables have data
    expected_tables = {
        "stock_daily",
        "stock_valuation",
        "index_daily",
        "stock_info",
        "trading_calendar",
        "finance_indicators",
        "financial_income",
        "financial_balance",
        "financial_cashflow",
        "analyst_forecast",
        "north_holdings",
        "money_flow",
        "margin_trading",
        "dragon_tiger",
        "bond_yield",
        "industry_daily",
        "index_valuation",
        "north_money",
    }
    found_tables = set(table_stats.keys())
    coverage = len(found_tables & expected_tables) / len(expected_tables)

    # Daily data freshness: how many dates have stock_daily
    stock_daily_dates = table_stats.get("stock_daily", {}).get("dates", 0)
    date_score = min(stock_daily_dates / 252, 1.0)  # 252 trading days = full score

    score = 0.6 * coverage + 0.4 * date_score

    return {
        "score": round(score, 4),
        "weight": 0.25,
        "coverage": coverage,
        "date_score": date_score,
        "tables": table_stats,
        "source_params": results.get("source_params", {}),
        "source_params_available": results.get("source_params_available", {}),
    }


def score_accuracy(
    n_samples: int = 10,
) -> dict[str, Any]:
    """Score 2: 准确性 — 多源交叉比对.

    数据来源: 实时请求 API (akshare, eastmoney, tushare 等)
    原理: 同一只股票同一时期从多个数据源获取数据，验证字段值是否一致
    """
    sources = registry.get_qa_sources("stock_daily")
    if len(sources) < 2:
        return {"score": 0.5, "weight": 0.35, "error": "数据源不足，无法交叉比对"}

    symbols = get_random_symbols(n_samples, seed=42)
    if not symbols:
        return {"score": 0.0, "weight": 0.35, "error": "无法获取股票列表"}

    total_checks = 0
    total_passed = 0
    all_discrepancies: list[dict] = []
    config = ALL_CONFIGS["stock_daily"]()

    for sym in symbols[:n_samples]:
        results = fetch_from_sources(
            sources,
            config.method,
            sym,
            end_date=datetime.now().strftime("%Y-%m-%d"),
            count=5,
            per_source_timeout=20,
        )
        summary = compare_sources(results, config, symbol=sym)
        total_checks += summary.total_checks - summary.missing_data_count
        total_passed += summary.passed_checks
        # Collect field-level discrepancies
        for d in summary.discrepancies:
            if not d.within_tolerance:  # Only collect actual failures
                all_discrepancies.append(
                    {
                        "symbol": d.symbol,
                        "date": d.date,
                        "field": d.field,
                        "field_label": d.field_label,
                        "source_a": d.source_a,
                        "source_b": d.source_b,
                        "value_a": d.value_a,
                        "value_b": d.value_b,
                        "abs_diff": d.abs_diff,
                        "rel_diff": d.rel_diff,
                    }
                )

    score = total_passed / total_checks if total_checks else 0.0
    return {
        "score": round(score, 4),
        "weight": 0.35,
        "total_checks": total_checks,
        "total_passed": total_passed,
        "samples": len(symbols),
        "sources_used": sources,
        "discrepancies": all_discrepancies,
        "note": "无可用数据源对(需要至少2个源同时返回有效数据)"
        if total_checks == 0
        else "",
    }


def score_freshness() -> dict[str, Any]:
    """Score 3: 时效性 — 最新数据日期.

    数据来源: 读取本地缓存文件的分区目录名 (date=YYYY-MM-DD, report_date=YYYY-MM-DD)
    """
    from qdata.core.config import MARKET_DATA_DIR

    base = Path(MARKET_DATA_DIR)
    daily_dir = base / "daily"

    today = datetime.now().date()
    latest_dates: dict[str, date] = {}

    from qdata.core.store.parquet import is_valid_parquet_file

    if daily_dir.exists():
        for table_dir in sorted(daily_dir.iterdir()):
            if not table_dir.is_dir():
                continue
            date_dirs = table_dir.glob("date=*")
            dates = []
            for dd in date_dirs:
                try:
                    d_str = dd.name.replace("date=", "")
                    dates.append(datetime.strptime(d_str, "%Y-%m-%d").date())
                except ValueError:
                    pass
            coarse_files = sorted(
                p for p in table_dir.glob("*.parquet") if is_valid_parquet_file(p)
            )
            if coarse_files:
                try:
                    d_series = pd.to_datetime(
                        pd.read_parquet(coarse_files[-1], columns=["date"])["date"],
                        errors="coerce",
                    ).dropna()
                    if len(d_series):
                        dates.append(d_series.max().date())
                except Exception:
                    pass
            if dates:
                latest_dates[table_dir.name] = max(dates)

    # Quarterly tables (partitioned by report_date=YYYY-MM-DD or coarse *.parquet)
    q_dir = base / "quarterly"
    if q_dir.exists():
        for table_dir in sorted(q_dir.iterdir()):
            if not table_dir.is_dir():
                continue
            table_name = table_dir.name
            dates = []
            for dd in table_dir.glob("report_date=*"):
                try:
                    d_str = dd.name.replace("report_date=", "")
                    dates.append(datetime.strptime(d_str, "%Y-%m-%d").date())
                except ValueError:
                    pass
            coarse_files = sorted(
                p for p in table_dir.glob("*.parquet") if is_valid_parquet_file(p)
            )
            if coarse_files:
                try:
                    r_series = pd.to_datetime(
                        pd.read_parquet(coarse_files[-1], columns=["report_date"])["report_date"],
                        errors="coerce",
                    ).dropna()
                    if len(r_series):
                        dates.append(r_series.max().date())
                except Exception:
                    pass
            if dates:
                latest_dates[table_name] = max(dates)

    if not latest_dates:
        return {"score": 0.0, "weight": 0.20, "error": "无日期数据"}

    # Score based on days since latest date
    scores = {}
    for table, ld in latest_dates.items():
        days_ago = (today - ld).days
        if table in _KNOWN_STALE:
            # Known data source limitation: don't penalize, mark as neutral
            scores[table] = 0.5
        elif days_ago <= 2:
            scores[table] = 1.0
        elif days_ago <= 7:
            scores[table] = 0.8
        elif days_ago <= 30:
            scores[table] = 0.5
        elif days_ago <= 90:
            scores[table] = 0.2
        else:
            scores[table] = 0.0

    # Weight stock_daily more heavily
    weights = defaultdict(lambda: 0.1)
    weights["stock_daily"] = 0.3
    weights["stock_valuation"] = 0.2
    weights["index_daily"] = 0.15

    weighted_score = sum(
        scores.get(t, 0) * weights.get(t, 0.1)
        for t in set(list(scores.keys()) + list(weights.keys()))
    ) / sum(
        weights.get(t, 0.1) for t in set(list(scores.keys()) + list(weights.keys()))
    )

    return {
        "score": round(weighted_score, 4),
        "weight": 0.20,
        "latest_dates": {k: str(v) for k, v in latest_dates.items()},
        "days_ago": {k: (today - v).days for k, v in latest_dates.items()},
    }


def score_consistency(n_symbols: int = 30) -> dict[str, Any]:
    """Score 4: 一致性 — 检查连续交易日是否有异常跳变.

    数据来源: 本地缓存 (通过 DataSourceContext.get_data_source().get_stock_daily())
    原理: 读取本地日线数据，检查相邻交易日涨跌幅是否超过 20%（异常跳变）
    """
    from qdata.data import DataSourceContext

    symbols = get_random_symbols(n_symbols, seed=47)
    if not symbols:
        return {"score": 0.0, "weight": 0.10, "error": "无法获取股票"}

    total_checks = 0
    abnormal_count = 0
    no_data_count = 0
    checked_symbols = 0

    try:
        ds = DataSourceContext.get_data_source()
        end_date = datetime.now().strftime("%Y-%m-%d")
        for sym in symbols:
            df = ds.get_stock_daily(str(sym), end_date=end_date, count=30)
            if df is None or df.empty or len(df) < 2:
                no_data_count += 1
                continue
            checked_symbols += 1
            closes = df["close"].values
            for i in range(1, len(closes)):
                total_checks += 1
                prev, curr = closes[i - 1], closes[i]
                if prev > 0 and curr > 0:
                    pct_change = abs(curr - prev) / prev
                    if pct_change > 0.2:  # > 20% is abnormal
                        abnormal_count += 1
    except Exception:
        pass

    score = 1.0 - (abnormal_count / total_checks) if total_checks else 0.5
    return {
        "score": round(max(score, 0.0), 4),
        "weight": 0.10,
        "total_checks": total_checks,
        "abnormal_jumps": abnormal_count,
        "checked_symbols": checked_symbols,
        "no_data_symbols": no_data_count,
    }


def score_availability() -> dict[str, Any]:
    """Score 5: 可用性 — 测试各数据源 API 响应成功率.

    数据来源: 实时请求 API (所有可用数据源)
    原理: 对每个数据源发送请求，成功响应计 1 分
    """

    # 用 registry 获取所有可用源（排除 hanging，但不排除缺 token 的——记录它们的失败）
    sources = registry.get_all_sources(
        available_only=True, exclude_hanging=True, exclude_missing_token=False
    )
    if not sources:
        return {"score": 0.0, "weight": 0.10, "error": "无可用数据源"}

    success = 0
    timing = []
    config = ALL_CONFIGS["stock_daily"]()
    test_symbol = "000001.SZ"
    end = datetime.now().strftime("%Y-%m-%d")

    from concurrent.futures import ThreadPoolExecutor, TimeoutError, as_completed

    def _test(src_name: str) -> tuple:
        t0 = time.monotonic()
        try:
            results = fetch_from_sources(
                [src_name], config.method, test_symbol, end_date=end, count=1
            )
            elapsed = time.monotonic() - t0
            fr = results.get(src_name)
            if fr and fr.data is not None and not fr.data.empty:
                return src_name, elapsed, True
            return src_name, elapsed, False
        except Exception:
            elapsed = time.monotonic() - t0
            return src_name, elapsed, False

    with ThreadPoolExecutor(max_workers=len(sources)) as pool:
        fut_map = {pool.submit(_test, s): s for s in sources}
        try:
            for fut in as_completed(fut_map, timeout=25):
                src_name, elapsed, ok = fut.result()
                timing.append((src_name, elapsed if ok else None))
                if ok:
                    success += 1
        except TimeoutError:
            # Mark remaining as timeout
            for s in sources:
                if not any(t[0] == s for t in timing):
                    timing.append((s, None))

    total = len(sources)
    score = success / total if total else 0.0
    avg_time = (
        np.mean([t for _, t in timing if t is not None])
        if any(t for _, t in timing if t is not None)
        else 0
    )

    return {
        "score": round(score, 4),
        "weight": 0.10,
        "success": success,
        "total": total,
        "avg_response_time": round(avg_time, 3),
        "source_timing": timing,
    }


