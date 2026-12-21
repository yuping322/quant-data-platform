"""Source reliability info and trust matrix generation."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from .comparator import ALL_CONFIGS, compare_sources
from .source_registry import registry
from .sources import available_sources, fetch_from_sources

TRUST_DATA_TYPES = [
    "stock_daily",
    "valuation",
    "finance_indicators",
    "money_flow",
    "index_daily",
    "north_money",
    "margin_trading",
    "industry_daily",
    "dragon_tiger",
    "fund_nav",
]

TRUST_GRADE_MAP = {
    "A+": 0.95,
    "A": 0.90,
    "A-": 0.85,
    "B+": 0.80,
    "B": 0.70,
    "B-": 0.60,
    "C": 0.40,
    "D": 0.10,
    "N/A": 0.0,
}

_SOURCE_RELIABILITY: dict[str, dict[str, dict]] = {
    "akshare": {
        "get_stock_daily": {
            "status": "reliable",
            "reason": "Tencent API 'amount' col remapped to volume(lots); amount = volume × 100 × close",
        },
        "get_valuation": {
            "status": "unreliable",
            "reason": "PB differs by ~16% from eastmoney/tushare; returns NaN on certain dates",
        },
    },
    "lixinger": {
        "get_valuation": {
            "status": "unreliable",
            "reason": "PB differs by ~16% from eastmoney; returns NaN on non-trading days",
            "affected_fields": ["pb_ratio", "pe_ratio", "ps_ratio", "pcf_ratio"],
        },
        "get_stock_daily": {
            "status": "unreliable",
            "reason": "API quota exceeded: 'Exceed maximum access time, please purchase Open API'",
        },
    },
    "baostock": {
        "get_stock_daily": {
            "status": "hanging",
            "reason": "baostock login() call hangs in headless environment",
        },
    },
    "eastmoney": {
        "get_north_money_holdings": {
            "status": "unreliable",
            "reason": "East Money free API stopped updating individual stock north-bound holdings after 2024-08-16. Use tushare.hk_hold as fallback.",
            "affected_fields": ["hold_shares", "hold_amount", "hold_ratio"],
        },
    },
}


def get_source_reliability(source: str, method: str) -> dict | None:
    return _SOURCE_RELIABILITY.get(source, {}).get(method)


def check_source_warnings(sources: list[str], method: str) -> list[str]:
    # 先查客观元数据问题（hanging / missing token）
    warnings = registry.check_warnings(sources)
    # 再叠加主观可靠性评分
    for s in sources:
        info = get_source_reliability(s, method)
        if info:
            status = info.get("status", "unknown")
            reason = info.get("reason", "")
            warnings.append(f"{s} [{status}]: {reason}")
    return warnings


def grade_from_score(score: float) -> str:
    if score >= 0.95:
        return "A+"
    if score >= 0.90:
        return "A"
    if score >= 0.85:
        return "A-"
    if score >= 0.80:
        return "B+"
    if score >= 0.70:
        return "B"
    if score >= 0.60:
        return "B-"
    if score >= 0.40:
        return "C"
    if score >= 0.01:
        return "D"
    return "N/A"


def generate_trust_matrix(
    test_symbols: dict[str, list[str]] | None = None,
    n_samples: int = 5,
) -> dict[str, dict]:
    sources = available_sources()
    default_symbols = {
        "stock_daily": ["000001.SZ", "600519.SH", "000002.SZ"],
        "valuation": ["600519.SH", "000001.SZ", "000002.SZ"],
        "finance_indicators": ["000001.SZ", "000002.SZ", "600519.SH"],
        "money_flow": ["000001.SZ", "000002.SZ"],
        "index_daily": ["000300.SH", "000905.SH", "000688.SH"],
        "north_money": ["000300.SH"],
        "margin_trading": ["000001.SZ"],
        "industry_daily": ["000300.SH"],
        "dragon_tiger": ["000001.SZ", "000002.SZ"],
        "fund_nav": ["000001.OF", "110011.OF"],
    }
    test_symbols = test_symbols or default_symbols

    matrix: dict[str, dict[str, Any]] = {}

    for dt_name, config_ctor in ALL_CONFIGS.items():
        if dt_name not in TRUST_DATA_TYPES:
            continue
        config = config_ctor()
        syms = test_symbols.get(dt_name, ["000001.SZ"])

        source_scores: dict[str, dict] = {}
        elapsed_samples: dict[str, list[float]] = {s: [] for s in sources}
        for src_name in sources:
            source_scores[src_name] = {
                "total_checks": 0,
                "passed_checks": 0,
                "missing_data": 0,
                "failed": 0,
                "avg_response_ms": 0.0,
            }

        for sym in syms:
            fr = fetch_from_sources(
                sources,
                config.method,
                sym,
                end_date=datetime.now().strftime("%Y-%m-%d"),
                count=n_samples,
            )
            summary = compare_sources(fr, config, symbol=sym)

            for src, res in summary.source_results.items():
                if src not in source_scores:
                    continue
                if res.elapsed:
                    elapsed_samples[src].append(float(res.elapsed) * 1000.0)
                ss = source_scores[src]
                src_discs = [
                    d for d in summary.discrepancies if d.source_a == src or d.source_b == src
                ]
                if src_discs:
                    for d in src_discs:
                        ss["total_checks"] += 1
                        is_miss = (d.value_a != d.value_a) != (d.value_b != d.value_b)
                        if is_miss:
                            ss["missing_data"] += 1
                        elif d.within_tolerance:
                            ss["passed_checks"] += 1
                        else:
                            ss["failed"] += 1
                elif res.data is None or res.data.empty:
                    ss["total_checks"] += max(summary.total_checks, 1)
                    ss["failed"] += max(summary.total_checks, 1)

        for src_name, times in elapsed_samples.items():
            if times:
                source_scores[src_name]["avg_response_ms"] = round(sum(times) / len(times), 2)

        for src_name, ss in source_scores.items():
            total = ss["passed_checks"] + ss["failed"]
            if total == 0:
                ss["grade"] = "N/A"
                ss["score"] = 0.0
                continue

            rel_info = get_source_reliability(src_name, config.method)
            penalty = 0.0
            if rel_info:
                status = rel_info.get("status", "")
                if status == "unreliable":
                    penalty = 0.3
                elif status == "hanging":
                    penalty = 0.5

            raw_score = ss["passed_checks"] / total if total else 0.0
            adjusted = max(raw_score - penalty, 0.0)
            ss["score"] = round(adjusted, 4)
            ss["grade"] = grade_from_score(adjusted)

        grade_view = {}
        for src_name, ss in source_scores.items():
            if ss.get("score", 0) > 0 or ss.get("grade", "N/A") != "N/A":
                grade_view[src_name] = ss["grade"]

        matrix[dt_name] = {
            "scores": source_scores,
            "grades": grade_view,
        }

    return matrix


def format_trust_matrix(matrix: dict[str, dict]) -> str:
    sources = sorted({s for dt in matrix.values() for s in dt.get("grades", {})})
    lines = [
        "# 数据源可信度矩阵\n",
        f"生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n",
    ]

    header = f"| 数据类型 | {' | '.join(sources)} |"
    sep = f"|----------|{'|'.join('--------' for _ in sources)}|"
    lines.append(header)
    lines.append(sep)

    for dt_name in TRUST_DATA_TYPES:
        info = matrix.get(dt_name, {})
        grades = info.get("grades", {})
        row = f"| {dt_name} "
        for s in sources:
            g = grades.get(s, "-")
            row += f"| {g:>6s} "
        row += "|"
        lines.append(row)

    lines.append("\n## 等级说明")
    lines.append("| 等级 | 含义 |")
    lines.append("|------|------|")
    lines.append("| A+ | 高度可信，多次验证一致性 > 95% |")
    lines.append("| A  | 可信，一致性 > 90% |")
    lines.append("| A- | 较可信，一致性 > 85% |")
    lines.append("| B+ | 基本可信，一致性 > 80% |")
    lines.append("| B  | 部分可信，存在已知差异 |")
    lines.append("| B- | 可用但有较多差异 |")
    lines.append("| C  | 数据质量存疑，需谨慎使用 |")
    lines.append("| D  | 不可靠，不建议使用 |")
    lines.append("| N/A | 该数据源不支持此类数据 |\n")

    lines.append("## 已知问题")
    lines.append("| 数据源 | 数据类型 | 问题 |")
    lines.append("|--------|----------|------|")
    for src_name, methods in _SOURCE_RELIABILITY.items():
        for method, info in methods.items():
            lines.append(f"| {src_name} | {method} | {info.get('reason', '')} |")

    return "\n".join(lines)
