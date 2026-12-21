from __future__ import annotations

import os
import time
from collections import defaultdict
from datetime import date, datetime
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


def _resolve_pk(table_name: str, fallback: dict[str, str]) -> str:
    try:
        from qdata.schemas import get_table_schema

        schema = get_table_schema(table_name)
        if schema is not None and schema.primary_key:
            return ", ".join(schema.primary_key)
    except Exception:
        pass
    return fallback.get(table_name, "-")


from qdata.core.market_rules import board_limit_threshold as _board_limit_threshold


def score_completeness() -> dict[str, Any]:
    """Score 1: 完整性 — 检查本地 Parquet 存储的覆盖率.

    数据来源: 读取本地缓存文件 (data_cache/market_data/)
    """
    from qdata.data_quality._layout import get_market_data_dir

    base = get_market_data_dir()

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
    for src, (env_var, _desc) in _SOURCE_PARAMS.items():
        if env_var:
            source_available[src] = _check_token(env_var)
        else:
            source_available[src] = True  # 不需要 token 的默认可用

    # Scan all 5 data lake layers via unified _layout SSoT (daily/quarterly/event/macro/meta)
    from qdata.data_quality._layout import (
        DEFAULT_DATE_COLS,
        discover_lake_tables,
        list_table_parquet_files,
    )

    for layer, table_name, tpath in discover_lake_tables(base):
        files = list_table_parquet_files(tpath)
        total_symbols: set[str] = set()
        total_rows = 0
        min_date = None
        max_date = None
        all_columns: list[str] = []
        null_rates: dict[str, dict[str, Any]] = {}
        seen_dates: set[str] = set()
        corrupt_files: list[str] = []

        sample_files = files[:3] + files[-3:] if len(files) > 6 else files
        pkey = "report_date" if layer == "quarterly" else "date"
        date_candidates = (pkey,) + tuple(c for c in DEFAULT_DATE_COLS if c != pkey)

        for p in sample_files:
            try:
                df = pd.read_parquet(p)
                total_rows += len(df)
                if not all_columns:
                    all_columns = list(df.columns)
                for id_col in ("symbol", "etf_code", "index_code", "industry_code", "concept_code", "bond_code", "fund_code"):
                    if id_col in df.columns:
                        total_symbols.update(df[id_col].dropna().astype(str).unique())
                        break
                for dcol in date_candidates:
                    if dcol in df.columns:
                        dates = pd.to_datetime(df[dcol], errors="coerce").dropna()
                        if len(dates):
                            d_min = dates.min()
                            d_max = dates.max()
                            if min_date is None or d_min < min_date:
                                min_date = d_min
                            if max_date is None or d_max > max_date:
                                max_date = d_max
                            seen_dates.update(dates.dt.strftime("%Y-%m-%d").unique())
                        break
                if len(df) > 0:
                    _, optional_fields, _ = _get_field_categories(
                        table_name, list(df.columns)
                    )
                    for col in df.columns:
                        null_count = int(df[col].isna().sum())
                        rate = round(null_count / len(df) * 100, 2)
                        is_optional = col in optional_fields
                        if col in null_rates:
                            null_rates[col] = {
                                "rate": max(null_rates[col]["rate"], rate),
                                "optional": is_optional,
                            }
                        else:
                            null_rates[col] = {
                                "rate": rate,
                                "optional": is_optional,
                            }
            except Exception as exc:
                corrupt_files.append(f"{p.name}: {exc}")

        total_dates = len(seen_dates)
        if layer in ("daily", "quarterly", "event") and len(files) > len(sample_files):
            for cf in files:
                try:
                    pf_cols = [pkey] if pkey in all_columns else []
                    if not pf_cols:
                        continue
                    dseries = pd.read_parquet(cf, columns=pf_cols)[pkey]
                    seen_dates.update(dseries.dropna().astype(str).str[:10].unique())
                except Exception:
                    pass
            total_dates = len(seen_dates)

        table_stats[table_name] = {
            "type": layer,
            "dates": total_dates,
            "symbols": len(total_symbols),
            "rows": total_rows,
            "min_date": str(min_date.date()) if min_date is not None else None,
            "max_date": str(max_date.date()) if max_date is not None else None,
            "primary_key": _resolve_pk(table_name, _PRIMARY_KEYS),
            "null_rates": null_rates,
            "columns": all_columns,
            "corrupt_files": corrupt_files,
            "fill_cmd": _FILL_CMD_MAP.get(
                table_name,
                "uv run analysis-v2 data phase2 --batch 2"
                if layer == "quarterly"
                else "uv run analysis-v2 data staged",
            ),
            "cache_path": str(tpath.relative_to(base)),
        }

    # Store source params and fill cmd map in results
    results["source_params"] = {k: v[1] for k, v in _SOURCE_PARAMS.items()}
    results["source_params_available"] = source_available

    # Score calculation (canonical lake names with legacy aliases)
    expected_tables = {
        "stock_daily",
        "stock_valuation",
        "index_daily",
        "stock_info",
        "trading_calendar",
        "fina_indicator",
        "financial_income",
        "financial_balance",
        "financial_cashflow",
        "adj_factor",
        "north_holdings",
        "money_flow",
        "margin_trading",
        "dragon_tiger",
        "bond_yield",
        "industry_daily",
        "index_valuation",
        "north_money",
    }
    legacy_alias_map = {
        "stock_basic": "stock_info",
        "trade_calendar": "trading_calendar",
        "finance_indicators": "fina_indicator",
        "macro_bond_yield": "bond_yield",
    }
    found_tables = {
        legacy_alias_map.get(name, name)
        for name, st in table_stats.items()
        if st.get("rows", 0) > 0
    }
    coverage = len(found_tables & expected_tables) / len(expected_tables)

    # Daily data freshness: how many dates have stock_daily
    stock_daily_dates = table_stats.get("stock_daily", {}).get("dates", 0)
    date_score = min(stock_daily_dates / 252, 1.0)  # 252 trading days = full score

    score = 0.6 * coverage + 0.4 * date_score

    return {
        "score": round(score, 4),
        "weight": 0.25,
        "coverage": coverage,
        "expected_table_count": len(expected_tables),
        "found_expected_count": len(found_tables & expected_tables),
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
    """Score 3: 时效性 — 最新数据日期（全 5 层：daily/quarterly/event/macro/meta）。"""
    from qdata.data_quality._layout import (
        discover_lake_tables,
        extract_latest_date,
        get_market_data_dir,
    )

    base = get_market_data_dir()
    today = datetime.now().date()
    latest_dates: dict[str, date] = {}

    for layer, table_name, tpath in discover_lake_tables(base):
        pkey = "report_date" if layer == "quarterly" else "date"
        ld, _ = extract_latest_date(tpath, partition_key=pkey)
        if ld is not None:
            latest_dates[table_name] = ld

    if not latest_dates:
        return {"score": 0.0, "weight": 0.20, "error": "无日期数据"}

    from qdata.data_quality.freshness import FORWARD_LOOKING_TABLES

    # Score based on days since latest date
    scores = {}
    future_dated: list[str] = []
    for table, ld in latest_dates.items():
        days_ago = (today - ld).days
        if days_ago < -1:
            if table in FORWARD_LOOKING_TABLES:
                scores[table] = 1.0
            else:
                scores[table] = 0.0
                future_dated.append(table)
        elif table in _KNOWN_STALE:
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
        "future_dated_tables": sorted(future_dated),
    }


def _load_local_stock_daily_tail(
    symbols: list[str],
    market_root: Any = None,
    max_days: int = 30,
) -> dict[str, pd.DataFrame]:
    """Load recent stock_daily rows for given symbols purely from local Parquet shards."""
    from qdata.data_quality._layout import get_market_data_dir, list_table_parquet_files

    sd_dir = get_market_data_dir(market_root) / "daily" / "stock_daily"
    if not sd_dir.exists():
        return {}
    files = list_table_parquet_files(sd_dir)
    if not files:
        return {}
    sym_set = set(symbols)
    frames: list[pd.DataFrame] = []
    # Read from newest shards backwards until we have enough rows
    for pf in reversed(files[-max_days:]):
        try:
            df = pd.read_parquet(pf, columns=["symbol", "date", "close"])
        except Exception:
            try:
                df = pd.read_parquet(pf)
            except Exception:
                continue
        if df.empty or "symbol" not in df.columns or "close" not in df.columns:
            continue
        sub = df[df["symbol"].astype(str).isin(sym_set)]
        if not sub.empty:
            frames.append(sub)
    if not frames:
        return {}
    merged = pd.concat(frames, ignore_index=True)
    if "date" in merged.columns:
        merged = merged.sort_values(["symbol", "date"])
    out: dict[str, pd.DataFrame] = {}
    for sym, grp in merged.groupby(merged["symbol"].astype(str)):
        out[str(sym)] = grp.tail(max_days)
    return out


def score_consistency(
    n_symbols: int = 30,
    *,
    offline: bool = False,
    market_root: Any = None,
) -> dict[str, Any]:
    """Score 4: 一致性 — 检查连续交易日是否有异常跳变.

    offline=True 时直接读取本地 stock_daily Parquet 分片，零网络调用。
    """
    from qdata.data import DataSourceContext

    symbols: list[str] = []
    if offline or market_root is not None:
        from qdata.data_quality._layout import get_market_data_dir, list_table_parquet_files

        sd_dir = get_market_data_dir(market_root) / "daily" / "stock_daily"
        sd_files = list_table_parquet_files(sd_dir) if sd_dir.exists() else []
        if sd_files:
            try:
                sample_df = pd.read_parquet(sd_files[-1], columns=["symbol"])
                uniq = sorted(sample_df["symbol"].dropna().astype(str).unique().tolist())
                symbols = uniq[:n_symbols]
            except Exception:
                symbols = []
    if not symbols:
        symbols = get_random_symbols(n_symbols, seed=47)
    if not symbols:
        return {"score": 0.0, "weight": 0.10, "error": "无法获取股票"}

    total_checks = 0
    abnormal_count = 0
    no_data_count = 0
    checked_symbols = 0

    try:
        local_map = _load_local_stock_daily_tail([str(s) for s in symbols], market_root=market_root) if (
            offline or market_root is not None
        ) else {}
        ds = None if (offline or market_root is not None) else DataSourceContext.get_data_source()
        end_date = datetime.now().strftime("%Y-%m-%d")
        for sym in symbols:
            sym_s = str(sym)
            if ds is None:
                df = local_map.get(sym_s)
            else:
                df = ds.get_stock_daily(sym_s, end_date=end_date, count=30)
            if df is None or df.empty or len(df) < 2:
                no_data_count += 1
                continue
            checked_symbols += 1
            closes = df["close"].values
            limit_thr = _board_limit_threshold(sym_s)
            for i in range(1, len(closes)):
                total_checks += 1
                prev, curr = closes[i - 1], closes[i]
                if pd.isna(prev) or pd.isna(curr) or prev <= 0 or curr <= 0:
                    abnormal_count += 1
                else:
                    pct_change = abs(curr - prev) / prev
                    if pct_change > limit_thr:
                        abnormal_count += 1
    except Exception as exc:
        return {
            "score": 0.0,
            "weight": 0.10,
            "total_checks": total_checks,
            "abnormal_jumps": abnormal_count,
            "checked_symbols": checked_symbols,
            "no_data_symbols": no_data_count,
            "error": str(exc),
        }

    score = 1.0 - (abnormal_count / total_checks) if total_checks else 0.0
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


