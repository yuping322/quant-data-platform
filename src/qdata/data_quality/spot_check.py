from __future__ import annotations

import random
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from .comparator import ALL_CONFIGS, ComparisonSummary, compare_sources
from .report import write_spot_check_report
from .source_registry import registry
from .sources import fetch_from_sources
from .symbols import get_all_stock_symbols, get_index_constituents, get_random_symbols

from qdata.core.config import PROJECT_ROOT as _QDATA_PROJECT_ROOT, TEMP_VALIDATION_DIR as _QDATA_TEMP_VALIDATION_DIR
PROJECT_ROOT = str(_QDATA_PROJECT_ROOT)
DEFAULT_OUTPUT_DIR = str(_QDATA_TEMP_VALIDATION_DIR)


def _color(val: str, color: str) -> str:
    codes = {
        "red": "31",
        "green": "32",
        "yellow": "33",
        "blue": "34",
        "cyan": "36",
        "bold": "1",
    }
    c = codes.get(color, "0")
    return f"\033[{c}m{val}\033[m"


def _pick_spot_check_sources() -> list[str]:
    return registry.get_qa_sources("stock_daily")


def _guess_recent_date() -> str:
    """Return a recent trading date (yesterday by default)."""
    d = datetime.now() - timedelta(days=3)
    return d.strftime("%Y-%m-%d")


def spot_check_daily(
    symbols: list[str],
    sources: list[str],
    end_date: str,
    count: int = 5,
) -> dict[str, Any]:
    """Spot check: compare stock daily data across sources."""
    results: list[ComparisonSummary] = []
    anomalies: list[str] = []
    config = ALL_CONFIGS["stock_daily"]()

    for sym in symbols:
        fr = fetch_from_sources(
            sources, config.method, sym, end_date=end_date, count=count
        )
        summary = compare_sources(fr, config, symbol=sym)
        results.append(summary)

        bad = [d for d in summary.discrepancies if not d.within_tolerance]
        if bad:
            anomalies.append(
                f"{sym} 行情数据: {len(bad)} 项差异 (通过率 {summary.pass_rate:.2%})"
            )

    return {
        "title": f"行情抽测 ({count}天, {end_date})",
        "results": results,
        "anomalies": anomalies,
    }


def spot_check_valuation(
    symbols: list[str],
    sources: list[str],
    date: str,
) -> dict[str, Any]:
    """Spot check: compare valuation data across sources.

    Uses a 5-day range to ensure at least one trading day is covered,
    avoiding empty results when the anchor date is a non-trading day.
    """
    results: list[ComparisonSummary] = []
    anomalies: list[str] = []
    config = ALL_CONFIGS["valuation"]()

    date_dt = pd.Timestamp(date)
    start = (date_dt - pd.Timedelta(days=5)).strftime("%Y-%m-%d")
    end = date

    for sym in symbols:
        fr = fetch_from_sources(
            sources, config.method, sym, start_date=start, end_date=end
        )
        summary = compare_sources(fr, config, symbol=sym)
        results.append(summary)

        bad = [d for d in summary.discrepancies if not d.within_tolerance]
        if bad:
            anomalies.append(
                f"{sym} 估值数据: {len(bad)} 项差异 (通过率 {summary.pass_rate:.2%})"
            )

    return {
        "title": f"估值抽测 ({start} ~ {end})",
        "results": results,
        "anomalies": anomalies,
    }


def spot_check_finance(
    symbols: list[str],
    sources: list[str],
) -> dict[str, Any]:
    """Spot check: compare financial indicators across sources."""
    results: list[ComparisonSummary] = []
    anomalies: list[str] = []
    config = ALL_CONFIGS["finance_indicators"]()

    for sym in symbols:
        fr = fetch_from_sources(sources, config.method, sym)
        summary = compare_sources(fr, config, symbol=sym)
        results.append(summary)

        bad = [d for d in summary.discrepancies if not d.within_tolerance]
        if bad:
            anomalies.append(
                f"{sym} 财务指标: {len(bad)} 项差异 (通过率 {summary.pass_rate:.2%})"
            )

    return {"title": "财务指标抽测", "results": results, "anomalies": anomalies}


def spot_check_index_coverage(
    index_symbol: str,
    date: str,
) -> dict[str, Any]:
    """Check that all index constituents have recent daily data."""
    anomalies: list[str] = []
    constituents = get_index_constituents(index_symbol, date)
    if not constituents:
        return {
            "title": f"{index_symbol} 成分股覆盖检查",
            "results": [],
            "anomalies": ["无法获取成分股列表"],
        }

    from qdata.data_quality._layout import (
        get_market_data_dir,
        is_internal_or_backup,
        list_table_parquet_files,
        natural_sort_key,
    )

    daily_dir = get_market_data_dir() / "daily" / "stock_daily"
    stored_symbols = set()
    read_errors: list[str] = []
    if daily_dir.exists():
        hive_dir = daily_dir / f"date={date}"
        if hive_dir.is_dir():
            for p in sorted(
                (x for x in hive_dir.glob("*.parquet") if not is_internal_or_backup(x)),
                key=natural_sort_key,
            ):
                try:
                    df = pd.read_parquet(p, columns=["symbol"])
                    stored_symbols.update(df["symbol"].dropna().astype(str).unique().tolist())
                except Exception as exc:
                    read_errors.append(f"{p.name}: {exc}")
        else:
            for p in list_table_parquet_files(daily_dir):
                if "=" in p.parent.name:
                    continue
                try:
                    df = pd.read_parquet(p, columns=["symbol", "date"])
                    ds = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
                    sub = df.loc[ds == date, "symbol"]
                    stored_symbols.update(sub.dropna().astype(str).unique().tolist())
                except Exception as exc:
                    read_errors.append(f"{p.name}: {exc}")
    if read_errors:
        anomalies.append(f"读取 stock_daily 分片失败 ({len(read_errors)}): {read_errors[:3]}")

    missing = [s for s in constituents if s not in stored_symbols]
    if missing:
        anomalies.append(f"{len(missing)} 只成分股缺少 {date} 数据: {missing[:10]}...")
    else:
        anomalies.append(f"全部 {len(constituents)} 只成分股均有 {date} 数据 ✓")

    return {
        "title": f"{index_symbol} 成分股覆盖检查 ({date})",
        "results": [],
        "anomalies": anomalies,
    }


def spot_check_timeseries_completeness(
    symbols: list[str],
    end_date: str,
    required_days: int = 60,
) -> dict[str, Any]:
    """Check that symbols have continuous data for the last N days."""
    anomalies: list[str] = []
    try:
        from qdata.data import DataSourceContext

        ds = DataSourceContext.get_data_source()

        for sym in symbols:
            df = ds.get_stock_daily(sym, end_date=end_date, count=required_days + 10)
            if df is None or df.empty:
                anomalies.append(f"{sym}: 无数据")
                continue
            dates = sorted(df.index.unique())
            if len(dates) < required_days:
                pct = len(dates) / required_days * 100
                anomalies.append(
                    f"{sym}: 近 {required_days} 天仅 {len(dates)} 个交易日 ({pct:.0f}%)"
                )
        if not anomalies:
            anomalies.append(f"全部 {len(symbols)} 只股票数据连续 ✓")
    except Exception as e:
        anomalies.append(f"时间序列检查失败: {e}")

    return {
        "title": f"时间序列完整性检查 (近{required_days}天)",
        "results": [],
        "anomalies": anomalies,
    }


def spot_check_extreme_symbols(
    sources: list[str],
    date: str,
) -> dict[str, Any]:
    """Check extreme cases: ST stocks, newly listed, micro-cap."""
    anomalies: list[str] = []
    all_symbols = get_all_stock_symbols()
    if not all_symbols:
        return {
            "title": "极端标的检查",
            "results": [],
            "anomalies": ["无法获取股票列表"],
        }

    try:
        from qdata.data import DataSourceContext

        ds = DataSourceContext.get_data_source()
        st_symbols = []
        try:
            st_list = ds.get_st_stocks()
            if isinstance(st_list, list):
                st_symbols = st_list[:5]
            elif isinstance(st_list, pd.DataFrame) and "symbol" in st_list.columns:
                st_symbols = st_list["symbol"].dropna().unique()[:5].tolist()
        except Exception:
            pass

        test_symbols = st_symbols or random.sample(
            all_symbols, min(5, len(all_symbols))
        )
        config = ALL_CONFIGS["stock_daily"]()
        for sym in test_symbols:
            fr = fetch_from_sources(sources, config.method, sym, end_date=date, count=3)
            summary = compare_sources(fr, config, symbol=sym)
            bad = [d for d in summary.discrepancies if not d.within_tolerance]
            if bad:
                anomalies.append(
                    f"{sym} (极端标的): {len(bad)} 项差异 (通过率 {summary.pass_rate:.2%})"
                )
    except Exception as e:
        anomalies.append(f"极端标的检查失败: {e}")

    return {"title": f"极端标的检查 ({date})", "results": [], "anomalies": anomalies}


def _print_section(sec: dict[str, Any]):
    anomalies = sec.get("anomalies", [])
    for a in anomalies:
        if "✓" in a:
            print(f"  {_color('✓', 'green')} {a}")
        else:
            print(f"  {_color('⚠', 'yellow')} {a}")


def run_spot_check(
    mode: str = "quick",
    date: str | None = None,
    samples: int = 10,
    sources: str | None = None,
    output_dir: str = DEFAULT_OUTPUT_DIR,
) -> str:
    """随机数据抽查，返回 Markdown 报告"""
    date = date or _guess_recent_date()
    source_list = (
        [s.strip() for s in sources.split(",") if s.strip()]
        if sources
        else _pick_spot_check_sources()
    )
    n = samples

    print("=" * 60)
    print("  数据随机抽测")
    print(f"  模式: {mode}")
    print(f"  日期: {date}")
    print(f"  样本数: {n}")
    print(f"  数据源: {source_list}")
    print("=" * 60)

    sections: list[dict[str, Any]] = []
    t0 = time.monotonic()

    if mode in ("quick", "comprehensive", "daily"):
        print("\n▸ 行情抽测 ...")
        syms = get_random_symbols(n)
        if syms:
            sec = spot_check_daily(syms, source_list, date, count=5)
            sections.append(sec)
            _print_section(sec)

    if mode in ("quick", "comprehensive", "valuation"):
        print("\n▸ 估值抽测 ...")
        syms = get_random_symbols(n, seed=43)
        if syms:
            val_sources = [
                s for s in source_list if s in registry.get_qa_sources("valuation")
            ]
            if val_sources:
                sec = spot_check_valuation(syms, val_sources, date)
                sections.append(sec)
                _print_section(sec)

    if mode in ("comprehensive", "finance"):
        print("\n▸ 财务抽测 ...")
        syms = get_random_symbols(n, seed=44)
        if syms:
            fin_sources = [s for s in source_list if s in registry.get_qa_sources("finance_indicators")]
            if fin_sources:
                sec = spot_check_finance(syms, fin_sources)
                sections.append(sec)
                _print_section(sec)

    if mode == "comprehensive":
        print("\n▸ 成分股覆盖检查 ...")
        for idx in ["000300.SH", "000905.SH"]:
            sec = spot_check_index_coverage(idx, date)
            sections.append(sec)
            _print_section(sec)

        print("\n▸ 时间序列完整性 ...")
        syms = get_random_symbols(min(n, 20), seed=45)
        if syms:
            sec = spot_check_timeseries_completeness(syms, date, required_days=60)
            sections.append(sec)
            _print_section(sec)

        print("\n▸ 极端标的检查 ...")
        sec = spot_check_extreme_symbols(source_list, date)
        sections.append(sec)
        _print_section(sec)

    if mode == "quick":
        print("\n▸ 成分股覆盖检查 (沪深300) ...")
        sec = spot_check_index_coverage("000300.SH", date)
        sections.append(sec)
        _print_section(sec)

        print("\n▸ 时间序列完整性 (10只) ...")
        syms = get_random_symbols(min(10, n), seed=46)
        if syms:
            sec = spot_check_timeseries_completeness(syms, date, required_days=30)
            sections.append(sec)
            _print_section(sec)

    elapsed = time.monotonic() - t0
    print(f"\n{'=' * 60}")
    print(f"抽测完成，耗时 {elapsed:.1f}s")

    total_anomalies = sum(len(s.get("anomalies", [])) for s in sections)
    if total_anomalies == 0:
        print(f"\n{_color('✓ 所有抽测项目均正常', 'green')}")
    else:
        print(f"\n{_color(f'⚠ 发现 {total_anomalies} 项异常', 'yellow')}")

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = write_spot_check_report(
        sections,
        str(out_dir / f"spot_check_{timestamp}.md"),
    )
    print(f"报告已保存: {report_path}")

    return report_path
