"""Report writers for data quality comparisons."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

import math

from .trust import check_source_warnings


def _fmt_num(val: Any, fmt: str = '.4f') -> str:
    try:
        f = float(val)
        if math.isnan(f):
            return 'NaN'
        return format(f, fmt)
    except (TypeError, ValueError):
        return str(val)


def write_report_to_md(
    summaries: list[Any],
    output_path: str,
    title: str = "数据源交叉比对报告",
) -> str:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    lines: list[str] = []
    lines.append(f"# {title}")
    lines.append(f"\n- 生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"- 比对数据种类: {len(summaries)}")

    total_checks = sum(s.total_checks for s in summaries)
    total_passed = sum(s.passed_checks for s in summaries)
    total_failed = sum(s.failed_checks for s in summaries)
    total_missing = sum(s.missing_data_count for s in summaries)
    total_valid = total_checks - total_missing
    overall_rate_str = (
        f"{total_passed / total_valid:.2%}" if total_valid > 0 else "N/A (无可比对项)"
    )

    lines.append(f"- 总检查项: {total_checks}")
    lines.append(f"- 通过: {total_passed}")
    lines.append(f"- 失败: {total_failed}")
    lines.append(f"- 数据缺失: {total_missing}")
    lines.append(f"- 总体通过率: {overall_rate_str}")

    for summary in summaries:
        lines.append("\n---\n")
        lines.append(f"## {summary.config.label}")
        lines.append(f"\n标的: `{summary.symbol}`")
        total_val = summary.total_checks - summary.missing_data_count
        lines.append(
            f"通过率: {summary.pass_rate:.2%} ({summary.passed_checks}/{total_val})"
        )
        if summary.missing_data_count > 0:
            lines.append(
                f"- 数据缺失: {summary.missing_data_count} 项 (一个源有数据，另一个源为NaN)"
            )

        lines.append("\n### 数据源状态")
        for src, res in summary.source_results.items():
            status = "✅" if res.data is not None and not res.data.empty else "❌"
            elapsed = f"{res.elapsed:.2f}s" if res.elapsed else "-"
            err = f" — {res.error}" if res.error else ""
            lines.append(f"- {status} `{src}` ({elapsed}){err}")

        warnings = check_source_warnings(
            list(summary.source_results.keys()),
            summary.config.method,
        )
        if warnings:
            lines.append("\n### ⚠️ 已知数据源警告")
            for w in warnings:
                lines.append(f"- {w}")

        bad = [d for d in summary.discrepancies if not d.within_tolerance]
        if bad:
            lines.append(f"\n### 差异明细 (共 {len(bad)} 项)")
            lines.append(
                "| 来源A | 来源B | 日期 | 字段 | A值 | B值 | 绝对差 | 相对差 |"
            )
            lines.append(
                "|-------|-------|------|------|------|------|--------|--------|"
            )
            for d in bad:
                lines.append(
                    f"| {d.source_a} | {d.source_b} | {d.date} "
                    f"| {d.field_label} | {_fmt_num(d.value_a)} | {_fmt_num(d.value_b)} "
                    f"| {_fmt_num(d.abs_diff)} | {_fmt_num(d.rel_diff, '.2%')} |"
                )
        else:
            lines.append("\n✅ 所有字段均在容差范围内")

    text = "\n".join(lines)
    path.write_text(text, encoding="utf-8")
    return str(path)


def write_spot_check_report(
    sections: list[dict[str, Any]],
    output_path: str,
) -> str:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    lines: list[str] = []
    lines.append("# 数据随机抽测报告")
    lines.append(f"\n- 生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"- 抽测项数: {len(sections)}")

    for sec in sections:
        lines.append("\n---\n")
        lines.append(f"## {sec.get('title', '未命名')}")

        for anomaly in sec.get("anomalies", []):
            lines.append(f"\n⚠️  {anomaly}")

        summaries = sec.get("results", [])
        for s in summaries:
            total_val = s.total_checks - s.missing_data_count
            lines.append(f"\n### {s.config.label}: `{s.symbol}`")
            lines.append(f"通过率: {s.pass_rate:.2%} ({s.passed_checks}/{total_val})")
            if s.missing_data_count > 0:
                lines.append(f"数据缺失: {s.missing_data_count} 项")

            bad = [d for d in s.discrepancies if not d.within_tolerance]
            if bad:
                lines.append("\n| 来源A | 来源B | 日期 | 字段 | A值 | B值 | 差异% |")
                lines.append("|-------|-------|------|------|------|------|-------|")
                for d in bad[:20]:
                    lines.append(
                        f"| {d.source_a} | {d.source_b} | {d.date} "
                        f"| {d.field_label} | {_fmt_num(d.value_a)} | {_fmt_num(d.value_b)} "
                        f"| {_fmt_num(d.rel_diff, '.2%')} |"
                    )
                if len(bad) > 20:
                    lines.append(f"| ... 另有 {len(bad) - 20} 项差异未显示 |")

    text = "\n".join(lines)
    path.write_text(text, encoding="utf-8")
    return str(path)
