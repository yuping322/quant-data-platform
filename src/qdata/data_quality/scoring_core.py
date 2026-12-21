from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

from qdata.core.config import PROJECT_ROOT as _QDATA_PROJECT_ROOT, TEMP_VALIDATION_DIR as _QDATA_TEMP_VALIDATION_DIR
PROJECT_ROOT = str(_QDATA_PROJECT_ROOT)
DEFAULT_OUTPUT_DIR = str(_QDATA_TEMP_VALIDATION_DIR)



from .scoring_rules import (
    score_accuracy,
    score_availability,
    score_completeness,
    score_consistency,
    score_freshness,
)
from .scoring_utils import _KNOWN_STALE, _color, _score_bar

# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def generate_quality_report(
    samples: int = 10,
    output_dir: str = DEFAULT_OUTPUT_DIR,
    no_cache: bool = False,
    offline: bool = False,
) -> str:
    """五维数据质量评分卡，返回 Markdown 格式报告"""
    from qdata.data import DataSourceContext

    if no_cache and not offline:
        ds = DataSourceContext.get_data_source()
        if hasattr(ds, "invalidate_cache"):
            ds.invalidate_cache()
            print("已清除数据源缓存")

    print("=" * 60)
    print("  数据质量评分卡")
    print(f"  样本数: {samples}")
    print("=" * 60)

    if offline:
        scorers = [
            ("completeness", score_completeness),
            ("freshness", score_freshness),
        ]
    else:
        scorers = [
            ("completeness", score_completeness),
            ("accuracy", lambda: score_accuracy(samples)),
            ("freshness", score_freshness),
            ("consistency", lambda: score_consistency(max(samples, 30))),
            ("availability", score_availability),
        ]

    dim_names = {
        "completeness": "完整性",
        "accuracy": "准确性",
        "freshness": "时效性",
        "consistency": "一致性",
        "availability": "可用性",
    }

    dim_weights = (
        {"completeness": 0.25 / 0.45, "freshness": 0.20 / 0.45}
        if offline
        else {
            "completeness": 0.25,
            "accuracy": 0.35,
            "freshness": 0.20,
            "consistency": 0.10,
            "availability": 0.10,
        }
    )

    overall = 0.0
    all_results: dict[str, Any] = {}

    for key, scorer_fn in scorers:
        print(f"\n  ▸ {dim_names[key]}")
        t0 = time.monotonic()
        result = scorer_fn()
        elapsed = time.monotonic() - t0
        score = result.get("score", 0)
        weight = dim_weights[key]
        contribution = score * weight
        overall += contribution

        bar = _score_bar(score)
        pct = _color(
            f"{score:.1%}",
            "green" if score >= 0.9 else ("yellow" if score >= 0.7 else "red"),
        )
        print(
            f"    {bar}  {pct}  (权重 {weight:.0%}, 贡献 {contribution:.1%}, {elapsed:.1f}s)"
        )

        all_results[key] = result

    # Overall score
    print(f"\n{'=' * 60}")
    bar = _score_bar(overall, width=30)
    pct = _color(
        f"{overall:.1%}",
        "green" if overall >= 0.9 else ("yellow" if overall >= 0.7 else "red"),
    )
    print(f"  综合质量评分: {bar}  {pct}")
    print(f"{'=' * 60}")

    # Write report
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / f"data_quality_score_{timestamp}.md"

    lines: list[str] = []
    lines.append("# 数据质量评分卡报告")
    lines.append(f"\n- 生成时间: {timestamp}")
    lines.append(f"- 样本数: {samples}")
    lines.append(f"\n## 综合评分: {overall:.1%}")

    lines.append("\n| 维度 | 权重 | 得分 | 贡献 | 数据来源 |")
    lines.append("|------|------|------|------|----------|")
    _data_source_map = {
        "completeness": "本地缓存 (Parquet)",
        "accuracy": "实时 API 请求",
        "freshness": "本地缓存 (目录名)",
        "consistency": "本地缓存 (Parquet)",
        "availability": "实时 API 请求",
    }
    for key, _ in scorers:
        r = all_results.get(key, {})
        s = r.get("score", 0)
        w = dim_weights[key]
        ds = _data_source_map.get(key, "")
        lines.append(f"| {dim_names[key]} | {w:.0%} | {s:.1%} | {s * w:.1%} | {ds} |")

    # 维度详细说明
    lines.append("\n---\n")
    lines.append("## 评分维度说明")
    lines.append("\n| 维度 | 含义 | 评分逻辑 | 数据来源 |")
    lines.append("|------|------|----------|----------|")
    lines.append(
        "| 完整性 | 本地存储了多少表、数据覆盖多广 | (覆盖表数/预期表数)×60% + (交易日数/252)×40% | 本地缓存 |"
    )
    lines.append("| 准确性 | 多源数据是否一致 | 通过项/总检查项 | 实时请求 |")
    lines.append(
        "| 时效性 | 数据有多新 | ≤2天=100%, 3-7天=80%, 8-30天=50%, 31-90天=20%, >90天=0% | 本地缓存 |"
    )
    lines.append(
        "| 一致性 | 连续交易日涨跌是否异常 | 1 - (异常跳变数/总检查数)，涨跌幅>20%视为异常 | 本地缓存 |"
    )
    lines.append("| 可用性 | 上游API是否可用 | 成功数/总数 | 实时请求 |")

    for key, _ in scorers:
        r = all_results.get(key, {})
        lines.append("\n---\n")
        ds = _data_source_map.get(key, "")
        lines.append(f"## {dim_names[key]} (得分: {r.get('score', 0):.1%})")
        lines.append(f"\n**数据来源**: {ds}")

        if "error" in r:
            lines.append(f"\n⚠️  {r['error']}")
            continue

        if key == "completeness":
            lines.append("\n**评分公式**: 综合评分 = 表覆盖率×60% + 交易日覆盖×40%")
            exp_cnt = r.get("expected_table_count", 18)
            lines.append(f"\n- **表覆盖率**: 发现多少张预期表 / 共{exp_cnt}张预期表")
            lines.append("- **交易日覆盖**: stock_daily 分区数 / 252 (年化交易日)")
            lines.append("\n### 数据源参数")
            lines.append("\n| 数据源 | 参数要求 | 状态 |")
            lines.append("|--------|----------|------|")
            source_params = r.get("source_params", {})
            source_available = r.get("source_params_available", {})
            for src_name, param_desc in source_params.items():
                available = source_available.get(src_name, False)
                status = "✅ 已配置" if available else "⚠️ 未配置"
                lines.append(f"| {src_name} | {param_desc} | {status} |")

            lines.append("\n### 数据表覆盖 (本地缓存)")
            lines.append(
                "\n| 表名 | 类型 | 记录数 | 行数 | 字段列表 | 主键 | 时间范围 | 缓存路径 | 补充命令 |"
            )
            lines.append(
                "|------|------|--------|------|----------|------|----------|----------|----------|"
            )
            for tname, tinfo in r.get("tables", {}).items():
                t = tinfo.get("type", "")
                fill_cmd = tinfo.get("fill_cmd", "data staged")
                pk = tinfo.get("primary_key", "-")
                cols = tinfo.get("columns", [])
                # Show column names as comma-separated
                cols_str = ", ".join(cols) if cols else "-"
                min_d = tinfo.get("min_date", "-")
                max_d = tinfo.get("max_date", "-")
                time_range = f"{min_d} ~ {max_d}" if min_d and max_d else "-"
                # Get cache path
                cache_path = tinfo.get("cache_path", "-")
                rows = tinfo.get("rows", 0)
                record_count = tinfo.get("dates", "-")

                if t == "daily":
                    lines.append(
                        f"| {tname} | {t} | {record_count} | {rows:,} | {cols_str} | {pk} | {time_range} | `{cache_path}` | `{fill_cmd}` |"
                    )
                elif t == "meta":
                    lines.append(
                        f"| {tname} | {t} | - | {rows:,} | {cols_str} | {pk} | - | `{cache_path}` | `{fill_cmd}` |"
                    )
                elif t == "quarterly":
                    lines.append(
                        f"| {tname} | {t} | {record_count} 期 | {rows:,} | {cols_str} | {pk} | {time_range} | `{cache_path}` | `{fill_cmd}` |"
                    )
                else:
                    lines.append(
                        f"| {tname} | {t} | {record_count} | {rows:,} | {cols_str} | {pk} | {time_range} | `{cache_path}` | `{fill_cmd}` |"
                    )

            # Full null rate details - show all columns, but skip tables with 0 rows
            lines.append("\n### 空值率详情 (每个字段)")
            lines.append("\n| 表名 | 字段 | 空值率 |")
            lines.append("|------|------|--------|")
            for tname, tinfo in r.get("tables", {}).items():
                rows = tinfo.get("rows", 0)
                null_rates = tinfo.get("null_rates", {})
                if rows == 0:
                    # Skip tables with no data
                    continue
                if null_rates:
                    # Show all columns sorted by null rate (highest first)
                    # Handle both old format (dict[str, float]) and new format (dict[str, dict])
                    sorted_nulls = []
                    for col, info in null_rates.items():
                        if isinstance(info, dict):
                            sorted_nulls.append(
                                (col, info["rate"], info.get("optional", False))
                            )
                        else:
                            sorted_nulls.append((col, info, False))
                    sorted_nulls.sort(key=lambda x: x[1], reverse=True)

                    for col, rate, is_optional in sorted_nulls:
                        # Highlight high null rates only for required fields
                        if is_optional:
                            marker = "🔵 [可选]"
                        else:
                            marker = "⚠️" if rate > 50 else ""
                        lines.append(f"| {tname} | {col} | {rate}% {marker} |")
                else:
                    lines.append(f"| {tname} | - | - |")

        elif key == "accuracy":
            lines.append("\n**评分公式**: 通过项数 / 总检查项数")
            lines.append("\n**验证方法**:")
            lines.append("1. 随机抽取 N 只股票")
            lines.append("2. 同时从多个数据源获取最近 5 天日线数据")
            lines.append("3. 对比各源的开收盘价、成交量等字段是否一致")
            lines.append(f"\n- 验证样本: {r.get('samples', 0)} 只股票")
            lines.append(f"- 检查项: {r.get('total_checks', 0)}")
            lines.append(f"- 通过: {r.get('total_passed', 0)}")
            lines.append(f"- 数据源: {', '.join(r.get('sources_used', []))}")
            if r.get("note"):
                lines.append(f"\n⚠️  {r['note']}")

            # Show field-level discrepancies
            discrepancies = r.get("discrepancies", [])
            if discrepancies:
                # Group by field to see which fields have most differences
                field_counts: dict[str, int] = defaultdict(int)
                for d in discrepancies:
                    field_counts[d["field"]] += 1

                lines.append("\n### 字段级差异分析")
                lines.append("\n**不同步字段统计** (按差异次数排序):")
                lines.append("\n| 字段 | 中文名 | 差异次数 |")
                lines.append("|------|--------|----------|")
                for field_name, count in sorted(
                    field_counts.items(), key=lambda x: -x[1]
                ):
                    # Try to get field label from discrepancies
                    label = next(
                        (
                            d["field_label"]
                            for d in discrepancies
                            if d["field"] == field_name
                        ),
                        field_name,
                    )
                    lines.append(f"| {field_name} | {label} | {count} |")

                lines.append("\n### 详细差异记录")
                lines.append(
                    "\n| 股票 | 日期 | 字段 | 数据源A | 数据源B | 值A | 值B | 绝对差 | 相对差 |"
                )
                lines.append(
                    "|------|------|------|--------|--------|-----|-----|--------|--------|"
                )
                for d in discrepancies[:50]:  # Limit to 50 rows
                    lines.append(
                        f"| {d['symbol']} | {d['date']} | {d['field']} | "
                        f"{d['source_a']} | {d['source_b']} | "
                        f"{d['value_a']:.4f} | {d['value_b']:.4f} | "
                        f"{d['abs_diff']:.4f} | {d['rel_diff']:.2%} |"
                    )
                if len(discrepancies) > 50:
                    lines.append(f"\n*...还有 {len(discrepancies) - 50} 条差异记录*")
            else:
                lines.append("\n### 字段级差异: 无")
                lines.append("\n所有对比字段在各数据源间一致。")

        elif key == "freshness":
            lines.append("\n**评分公式**: 按时区间的分段函数")
            lines.append("\n| 距今天数 | 得分 |")
            lines.append("|----------|------|")
            lines.append("| ≤2 天 | 100% |")
            lines.append("| 3-7 天 | 80% |")
            lines.append("| 8-30 天 | 50% |")
            lines.append("| 31-90 天 | 20% |")
            lines.append("| >90 天 | 0% |")
            lines.append("\n**时间范围**: 取各表中最新分区的日期")
            lines.append("\n| 表名 | 最新数据日期 | 距今天数 | 得分 | 备注 |")
            lines.append("|------|--------------|----------|------|------|")
            from .freshness import FORWARD_LOOKING_TABLES

            for tname, ld in r.get("latest_dates", {}).items():
                days = r.get("days_ago", {}).get(tname, "?")
                note = _KNOWN_STALE.get(tname, "")
                if isinstance(days, int):
                    if days < 0:
                        if tname in FORWARD_LOOKING_TABLES:
                            score_str = "100%"
                            note = note or "前瞻性表 (含未来计划日期)"
                        else:
                            score_str = "0%"
                            note = note or "⚠️ 未来日期异常"
                    elif days <= 2:
                        score_str = "100%"
                    elif days <= 7:
                        score_str = "80%"
                    elif days <= 30:
                        score_str = "50%"
                    elif days <= 90:
                        score_str = "20%"
                    else:
                        score_str = "0%"
                else:
                    score_str = "?"
                lines.append(f"| {tname} | {ld} | {days} 天 | {score_str} | {note} |")

        elif key == "consistency":
            lines.append("\n**评分公式**: 1 - 异常跳变数 / 总检查数")
            lines.append("\n**检查逻辑**:")
            lines.append("- 读取本地日线数据")
            lines.append("- 对每只股票计算相邻交易日涨跌幅")
            lines.append("- 涨跌幅 > 20% 视为异常跳变（可能数据缺失或错误）")
            lines.append(f"\n- 检查项: {r.get('total_checks', 0)}")
            lines.append(f"- 异常跳变 (>20%): {r.get('abnormal_jumps', 0)}")
            lines.append(
                f"- 有数据股票: {r.get('checked_symbols', 0)}/{r.get('checked_symbols', 0) + r.get('no_data_symbols', 0)} 只"
            )
            if r.get("no_data_symbols", 0) > 0:
                lines.append(
                    f"\n⚠️  {r.get('no_data_symbols', 0)} 只股票无本地日线数据，请检查数据下载覆盖范围"
                )

        elif key == "availability":
            lines.append("\n**评分公式**: 成功响应数 / 总数据源数")
            lines.append(
                "\n**测试方法**: 对每个数据源发送 `get_stock_daily` 请求，20秒超时"
            )
            lines.append(f"\n- 数据源: {r.get('success', 0)}/{r.get('total', 0)} 可用")
            lines.append(f"- 平均响应时间: {r.get('avg_response_time', 0):.3f}s")
            lines.append("\n| 数据源 | 状态 | 响应时间 |")
            lines.append("|--------|------|----------|")
            for src_name, elapsed in r.get("source_timing", []):
                status = "✅ 正常" if elapsed is not None else "❌ 失败"
                t = f"{elapsed:.3f}s" if elapsed else "超时/错误"
                lines.append(f"| {src_name} | {status} | {t} |")

    path = Path(str(report_path))
    path.write_text("\n".join(lines), encoding="utf-8")
    print(f"\n报告已保存: {path}")

    return str(path)
