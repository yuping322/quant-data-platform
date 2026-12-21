from __future__ import annotations

import csv
import math
import time
from datetime import datetime
from pathlib import Path

from .comparator import ALL_CONFIGS, ComparisonSummary, compare_sources
from .report import write_report_to_md
from .sources import available_sources, fetch_from_sources

from qdata.core.config import PROJECT_ROOT as _QDATA_PROJECT_ROOT, TEMP_VALIDATION_DIR as _QDATA_TEMP_VALIDATION_DIR
PROJECT_ROOT = str(_QDATA_PROJECT_ROOT)
DEFAULT_OUTPUT_DIR = str(_QDATA_TEMP_VALIDATION_DIR)


from ._format import colorize as _color


def print_summary(summaries: list[ComparisonSummary]):
    for s in summaries:
        label = s.config.label
        symbol = s.symbol
        rate = s.pass_rate
        total = s.total_checks
        passed = s.passed_checks

        color = "yellow" if math.isnan(rate) else ("green" if rate >= 0.99 else ("yellow" if rate >= 0.95 else "red"))
        print(f"\n  {_color('▸', 'cyan')} {label}: {_color(symbol, 'bold')}")
        print(f"    通过率: {_color(f'{rate:.2%}', color)}  ({passed}/{total})")

        for src, res in s.source_results.items():
            status = (
                _color("✓", "green")
                if res.data is not None and not res.data.empty
                else _color("✗", "red")
            )
            elapsed = f"{res.elapsed:.2f}s" if res.elapsed else "-"
            err = f" — {res.error}" if res.error else ""
            print(f"    {status} {src} ({elapsed}){err}")

        bad = [d for d in s.discrepancies if not d.within_tolerance]
        if bad:
            print(f"    {_color(f'差异项: {len(bad)}', 'yellow')}")
            for d in bad[:10]:
                print(
                    f"      {d.date} | {d.field_label}: {d.source_a}={d.value_a:.4f} vs {d.source_b}={d.value_b:.4f} ({d.rel_diff:.2%})"
                )
            if len(bad) > 10:
                print(f"      ... 另有 {len(bad) - 10} 项")
        else:
            print(f"    {_color('全部通过 ✓', 'green')}")


def write_csv(summaries: list[ComparisonSummary], path: str):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "symbol",
                "data_type",
                "source_a",
                "source_b",
                "date",
                "field",
                "value_a",
                "value_b",
                "abs_diff",
                "rel_diff",
                "within_tolerance",
            ]
        )
        for s in summaries:
            for d in s.discrepancies:
                writer.writerow(
                    [
                        d.symbol,
                        s.config.label,
                        d.source_a,
                        d.source_b,
                        d.date,
                        d.field,
                        d.value_a,
                        d.value_b,
                        d.abs_diff,
                        d.rel_diff,
                        d.within_tolerance,
                    ]
                )


def run_compare(
    method: str,
    symbols: list[str],
    sources: list[str],
    start_date: str | None = None,
    end_date: str | None = None,
    count: int | None = None,
    adjust: str = "qfq",
    output_prefix: str = DEFAULT_OUTPUT_DIR + "/compare",
) -> list[ComparisonSummary]:
    """Run cross-source comparison for given symbols."""
    config_ctor = ALL_CONFIGS.get(method)
    if config_ctor is None:
        print(f"Unknown method '{method}'. Available: {list(ALL_CONFIGS.keys())}")
        return []

    config = config_ctor()
    summaries: list[ComparisonSummary] = []

    print(f"\n比对类型: {config.label}")
    print(f"标的数量: {len(symbols)}")
    print(f"数据源: {', '.join(sources)}")
    print(f"时间范围: {start_date or '?'} ~ {end_date or '?'}")

    for i, sym in enumerate(symbols):
        print(f"\n[{i + 1}/{len(symbols)}] 正在比对 {sym} ...", end=" ", flush=True)

        kwargs = {}
        if config.method == "get_stock_daily":
            kwargs = {
                "start_date": start_date,
                "end_date": end_date,
                "count": count,
                "adjust": adjust,
            }
        elif config.method in (
            "get_valuation",
            "get_finance_indicators",
            "get_money_flow",
            "get_index_daily",
        ):
            kwargs = {"start_date": start_date, "end_date": end_date}

        results = fetch_from_sources(sources, config.method, sym, **kwargs)
        summary = compare_sources(results, config, symbol=sym)
        summaries.append(summary)
        rate = summary.pass_rate
        color = "yellow" if math.isnan(rate) else ("green" if rate >= 0.99 else ("yellow" if rate >= 0.95 else "red"))
        print(
            f"通过率: {_color(f'{rate:.2%}', color)} ({summary.passed_checks}/{summary.total_checks})"
        )

    return summaries


def compare_sources_cli(
    method: str = "stock_daily",
    symbol: str = "000001.SZ",
    sources: str = "",
    start_date: str = "",
    end_date: str = "",
    count: int | None = None,
    adjust: str = "qfq",
    output_dir: str = DEFAULT_OUTPUT_DIR,
) -> list:
    """多源数据交叉比对（CLI 入口）"""
    all_sources = available_sources()
    if sources:
        src_list = [s.strip() for s in sources.split(",") if s.strip()]
        unknown = [s for s in src_list if s not in all_sources]
        if unknown:
            print(f"未知数据源: {unknown}. 可用: {all_sources}")
            return []
    else:
        config_ctor = ALL_CONFIGS.get(method)
        if config_ctor is None:
            print(f"Unknown method '{method}'")
            return []
        from .source_registry import registry

        src_list = [
            s for s in registry.get_qa_sources(method) if s in all_sources
        ]
        if not src_list:
            src_list = all_sources[:3]

    symbols = [s.strip() for s in symbol.split(",") if s.strip()]

    start = start_date or None
    end = end_date or None

    print("=" * 60)
    print("  多源交叉比对")
    print(f"  方法: {method}")
    print(f"  标的: {symbols}")
    print(f"  数据源: {src_list}")
    print("=" * 60)

    t0 = time.monotonic()
    summaries = run_compare(
        method=method,
        symbols=symbols,
        sources=src_list,
        start_date=start,
        end_date=end,
        count=count,
        adjust=adjust,
    )
    elapsed = time.monotonic() - t0

    print(f"\n{'=' * 60}")
    print(f"比对完成，耗时 {elapsed:.1f}s")
    print_summary(summaries)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    md_path = write_report_to_md(
        summaries,
        str(out_dir / f"compare_{method}_{timestamp}.md"),
        title=f"多源交叉比对: {method}",
    )
    print(f"\n报告已保存: {md_path}")

    csv_path = out_dir / f"compare_{method}_{timestamp}.csv"
    write_csv(summaries, str(csv_path))
    print(f"明细已保存: {csv_path}")

    total_failed = sum(s.failed_checks for s in summaries)
    total_valid = sum(s.total_checks - s.missing_data_count for s in summaries)
    non_comparable = sum(1 for s in summaries if not s.comparable)
    if total_valid == 0 or non_comparable == len(summaries):
        print(f"\n{_color('⚠ 无有效交叉比对项（可用数据源不足或无重叠日期）', 'yellow')}")
    elif total_failed == 0:
        print(f"\n{_color('✓ 所有数据完全一致', 'green')}")
    else:
        print(f"\n{_color(f'⚠ 发现 {total_failed} 项差异，请检查报告', 'yellow')}")

    return summaries
