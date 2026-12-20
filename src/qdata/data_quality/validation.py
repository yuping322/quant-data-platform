"""
自动化数据质量验证调度器 — 支持每日快速验证 / 每周全面验证。

用法:
    run_validation(mode="daily")
    run_validation(mode="weekly")
    run_validation(mode="trust-matrix")
"""

from __future__ import annotations

import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from .comparator import ALL_CONFIGS, compare_sources
from .consistency import (
    ANCHOR_DATES,
    check_historical_consistency,
    check_timeseries_correlation,
)
from .report import write_spot_check_report
from .source_registry import registry
from .sources import available_sources, fetch_from_sources
from .symbols import get_random_symbols
from .trust import check_source_warnings, format_trust_matrix, generate_trust_matrix

from qdata.core.config import PROJECT_ROOT as _QDATA_PROJECT_ROOT, TEMP_VALIDATION_DIR as _QDATA_TEMP_VALIDATION_DIR
PROJECT_ROOT = str(_QDATA_PROJECT_ROOT)
DEFAULT_OUTPUT_DIR = str(_QDATA_TEMP_VALIDATION_DIR)


def _guess_recent_date() -> str:
    from datetime import timedelta

    d = datetime.now() - timedelta(days=3)
    return d.strftime("%Y-%m-%d")


def _pick_sources(method: str) -> list[str]:
    return registry.get_qa_sources(method)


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


def _print_section(title: str, lines: list[str], indent: str = "  "):
    print(f"\n{_color('▸', 'cyan')} {title}")
    for l in lines:
        print(f"{indent}{l}")


# ---------------------------------------------------------------------------
# Validation modes
# ---------------------------------------------------------------------------


def run_daily_validation(out_dir: Path) -> int:
    """Daily quick check: 10 stocks × spot check + source availability."""
    print(f"\n{'=' * 60}")
    print(f"  每日数据质量验证 — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'=' * 60}")

    date = _guess_recent_date()
    n_samples = 10
    anomaly_count = 0

    # 1. Source availability check
    sources = available_sources()
    print(f"\n可用数据源: {len(sources)} — {', '.join(sources)}")

    # 2. Spot check: stock_daily
    method = "stock_daily"
    src = _pick_sources(method)
    warnings = check_source_warnings(src, ALL_CONFIGS[method]().method)
    for w in warnings:
        print(f"  {_color('⚠', 'yellow')} {w}")

    syms = get_random_symbols(n_samples)
    sections = []
    if syms:
        config = ALL_CONFIGS[method]()
        results: list[Any] = []
        anomalies = []
        for sym in syms:
            fr = fetch_from_sources(src, config.method, sym, end_date=date, count=5)
            summary = compare_sources(fr, config, symbol=sym)
            results.append(summary)
            bad = [d for d in summary.discrepancies if not d.within_tolerance]
            if bad:
                anomalies.append(
                    f"{sym} 日线行情: {len(bad)} 项差异 "
                    f"(通过率 {summary.pass_rate:.2%})"
                )
                anomaly_count += 1
        sections.append(
            {
                "title": f"日线行情抽测 ({date})",
                "results": results,
                "anomalies": anomalies,
            }
        )

    # 3. Spot check: valuation (if multiple sources available)
    val_src = _pick_sources("valuation")
    if len(val_src) >= 2:
        config = ALL_CONFIGS["valuation"]()
        syms_v = get_random_symbols(min(n_samples, 5), seed=43)
        results_v = []
        anomalies_v = []
        for sym in syms_v:
            fr = fetch_from_sources(
                val_src, config.method, sym, start_date=date, end_date=date
            )
            summary = compare_sources(fr, config, symbol=sym)
            results_v.append(summary)
            bad = [d for d in summary.discrepancies if not d.within_tolerance]
            if bad:
                anomalies_v.append(
                    f"{sym} 估值数据: {len(bad)} 项差异 "
                    f"(通过率 {summary.pass_rate:.2%})"
                )
                anomaly_count += 1
        sections.append(
            {
                "title": f"估值抽测 ({date})",
                "results": results_v,
                "anomalies": anomalies_v,
            }
        )

    # 4. Write report
    report_path = write_spot_check_report(
        sections,
        str(
            out_dir / f"daily_validation_{datetime.now().strftime('%Y%m%d_%H%M%S')}.md"
        ),
    )
    _print_section("报告已保存", [f"{report_path}"])

    # 5. Print summary
    total_checks = sum(
        s.total_checks for sec in sections for s in sec.get("results", [])
    )
    total_passed = sum(
        s.passed_checks for sec in sections for s in sec.get("results", [])
    )
    total_missing = sum(
        s.missing_data_count for sec in sections for s in sec.get("results", [])
    )
    total_val = total_checks - total_missing
    rate = total_passed / total_val if total_val else 1.0
    print(f"\n{'=' * 60}")
    print(
        f"验证完成: {total_checks} 项检查, "
        f"{_color(f'{rate:.2%}', 'green' if rate >= 0.95 else 'yellow')} 通过率"
    )
    print(f"  异常: {anomaly_count} 只股票有问题")
    print(f"  数据缺失: {total_missing}")
    print(f"{'=' * 60}")

    return anomaly_count


def run_weekly_validation(out_dir: Path) -> int:
    """Weekly comprehensive validation."""
    print(f"\n{'=' * 60}")
    print(f"  每周全面数据质量验证 — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'=' * 60}")

    date = _guess_recent_date()
    anomaly_count = run_daily_validation(out_dir)  # includes daily checks

    # Historical anchor checks
    print(f"\n{_color('▸', 'cyan')} 历史锚点一致性检查")
    sources = _pick_sources("stock_daily")
    syms = get_random_symbols(5, seed=42)
    hist_result = check_historical_consistency(
        symbols=syms,
        sources=sources,
        anchor_dates=ANCHOR_DATES,
    )
    for sym, results in hist_result.get("results", {}).items():
        for r in results:
            summary = r["summary"]
            if summary.failed_checks > 0:
                print(
                    f"  {_color('⚠', 'yellow')} {sym} @ {r['anchor_date']}: "
                    f"{summary.failed_checks} 项差异"
                )
                anomaly_count += 1
            elif not r["has_data"]:
                print(f"  {_color('⚠', 'yellow')} {sym} @ {r['anchor_date']}: 无数据")
            else:
                print(f"  {_color('✓', 'green')} {sym} @ {r['anchor_date']}: 通过")

    # Time series correlation
    print(f"\n{_color('▸', 'cyan')} 时序相关性检查")
    for sym in get_random_symbols(3, seed=47):
        corr_result = check_timeseries_correlation(
            symbol=sym,
            sources=sources,
            count=60,
        )
        for pair, info in corr_result.get("correlations", {}).items():
            status = _color("✓", "green") if info.get("pass") else _color("✗", "red")
            print(
                f"  {status} {sym} | {pair}: r={info.get('pearson_r', 0):.6f} "
                f"(n={info.get('n_overlap', 0)})"
            )
            if not info.get("pass"):
                anomaly_count += 1

    # Trust matrix
    print(f"\n{_color('▸', 'cyan')} 生成可信度矩阵")
    matrix = generate_trust_matrix(n_samples=3)
    matrix_md = format_trust_matrix(matrix)
    matrix_path = (
        out_dir / f"trust_matrix_{datetime.now().strftime('%Y%m%d_%H%M%S')}.md"
    )
    matrix_path.write_text(matrix_md, encoding="utf-8")
    print(f"  已保存: {matrix_path}")

    return anomaly_count


def run_trust_matrix(out_dir: Path) -> None:
    """Only generate trust matrix."""
    print(f"\n{'=' * 60}")
    print(f"  可信度矩阵生成 — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'=' * 60}")

    matrix = generate_trust_matrix(n_samples=5)
    matrix_md = format_trust_matrix(matrix)
    path = out_dir / f"trust_matrix_{datetime.now().strftime('%Y%m%d_%H%M%S')}.md"
    path.write_text(matrix_md, encoding="utf-8")
    print(matrix_md)
    print(f"\n已保存: {path}")


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def run_validation(
    mode: str = "daily",
    output_dir: str = DEFAULT_OUTPUT_DIR,
    no_cache: bool = False,
) -> dict:
    """自动化数据质量验证调度器，返回结果摘要"""
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    if no_cache:
        try:
            from qdata.data import DataSourceContext

            ds = DataSourceContext.get_data_source()
            if hasattr(ds, "invalidate_cache"):
                ds.invalidate_cache()
                print("已清除数据源缓存")
        except Exception:
            pass

    t0 = time.monotonic()
    if mode == "daily":
        anomaly_count = run_daily_validation(out_dir)
    elif mode == "weekly":
        anomaly_count = run_weekly_validation(out_dir)
    elif mode == "trust-matrix":
        run_trust_matrix(out_dir)
        anomaly_count = 0
    else:
        raise ValueError(f"未知模式: {mode}")

    elapsed = time.monotonic() - t0
    print(f"\n总耗时: {elapsed:.1f}s")

    summary = {
        "mode": mode,
        "elapsed": elapsed,
        "anomaly_count": anomaly_count,
        "output_dir": str(out_dir),
        "passed": anomaly_count == 0,
    }

    if anomaly_count > 0:
        print(f"\n{_color(f'⚠ 发现 {anomaly_count} 项异常', 'yellow')}")
    else:
        print(f"\n{_color('✓ 验证通过，无异常', 'green')}")

    return summary
