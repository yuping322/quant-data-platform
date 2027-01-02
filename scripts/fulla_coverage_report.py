"""Render an offline review of a physical FullA baseline without exporting market records."""

from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

from scripts.fulla_baseline import inventory

LABELS = {
    "review_panel_history": "证券日差异",
    "review_disclosure_dates": "披露日期异常",
    "review_field_evidence": "字段证据不足",
    "review_option_sessions": "期权交易日异常",
    "absent": "缺列",
    "all_null": "整列为空",
    "undated_rows": "部分缺日期",
    "conflict": "既有键冲突",
    "unverified": "未核实",
    "missing_reason": "停牌原因缺失",
    "missing_resume_date": "复牌日期缺失",
    "not_published": "未发布",
}


def row(*cells: object) -> str:
    return "| " + " | ".join(str(c).replace("|", r"\|").replace("\n", " ") for c in cells) + " |"


def issues(use: dict) -> str:
    fields: dict[str, list[str]] = defaultdict(list)
    result = []
    for item in use["issues"]:
        key, sep, kind = item.partition(":")
        if sep and "." in key:
            year, name = key.split(".", 1)
            fields[f"{name} {LABELS.get(kind, kind)}"].append(year)
        elif key in {"missing_years", "missing_sessions"}:
            result.append(f"{key} {len(use[key])}")
        else:
            result.append(LABELS.get(item, item))
    result.extend(f"{label} {'/'.join(years)}" for label, years in fields.items())
    return "、".join(result)


def render(report: dict, run: int) -> str:
    expected = inventory()
    if report["mode"] != "physical" or report["field_evidence"] != "parquet":
        raise ValueError("Use a physical FullA baseline")
    tables, projects = report["tables"], report["projects"]
    if tables.keys() != expected["tables"].keys() or projects.keys() != expected["projects"].keys():
        raise ValueError("Use the matching baseline inventory")
    counts = Counter(t["state"] for t in tables.values())
    states = "、".join(f"{state} {count}" for state, count in sorted(counts.items()))
    total = sum(t["rows"] for t in tables.values())
    lines = [
        "# 全库数据覆盖与项目复核",
        "",
        f"[核验记录](https://github.com/yuping322/quant-data-platform/actions/runs/{run})"
        f" 核验快照 `{report['snapshot']}`。行情截止 {report['through']}。",
        "",
        f"快照文件 SHA-256 为 `{report['snapshot_sha256']}`。",
        "",
        f"{len(tables)} 张表共 {total:,} 行。例行回执记录了 {states}。"
        "历史补数可能沿用上次例行状态。各表行数包含不同投影。请勿相加推算独立事件数。",
        "",
        "## 消费项目",
        "",
        f"{len(projects)} 个项目中有 {sum(bool(p['review']['required']) for p in projects.values())} 个"
        "需要复核必需表。表内检查与其他需求分列。空白项以横线表示。未触发复核不保证下游策略可用。",
        "",
        "| 项目 | 历史要求 | 必需表需复核 | 可选表需复核 | 其他需求或限制 |",
        "|---|---|---|---|---|",
    ]
    for name, project in projects.items():
        if project["uses"].keys() != expected["projects"][name]["uses"].keys():
            raise ValueError(f"Incomplete review for {name}")
        review = project["review"]
        for kind in ("required", "optional"):
            flagged = sorted(n for n, u in project["uses"].items() if u["kind"] == kind and u["issues"])
            if flagged != sorted(review[kind]):
                raise ValueError(f"Inconsistent review for {name}")
        lines.append(
            row(
                name,
                project["history"],
                "、".join(review["required"]) or "—",
                "、".join(review["optional"]) or "—",
                "、".join(project["gaps"]) or "—",
            )
        )

    lines.extend(
        [
            "",
            "## 逐表复核原因",
            "",
            "字段后的数字为发生异常的分区名。缺列、全空和缺少部分日期分别记录。"
            "证券日差异按全表统计。实际使用前还需按项目时间范围、交易所和标的筛选。",
            "",
            "| 项目 | 用途 | 表 | 原因与分区 |",
            "|---|---|---|---|",
        ]
    )
    for name, project in projects.items():
        for kind, label in [("required", "必需"), ("optional", "可选")]:
            for table in project["review"][kind]:
                lines.append(row(name, label, table, issues(project["uses"][table])))

    lines.extend(
        [
            "",
            "## 证券日对账",
            "",
            "以 stock_daily 为基准。多出记录可能来自停牌。重复可能来自修订。差异数不代表应直接补写的数量。",
            "",
            "| 表 | 缺少 | 多出 | 重复 | 有差异的日期数 |",
            "|---|---:|---:|---:|---:|",
        ]
    )
    for name, table in sorted(tables.items()):
        if panel := table.get("panel"):
            lines.append(
                row(
                    name,
                    *(f"{panel[k]:,}" for k in ("missing", "extra", "repeated")),
                    len(panel["exceptions"]),
                )
            )
    lines.extend(
        [
            "",
            "## 披露日期与字段证据",
            "",
            "仅列出发现问题的检查。报告日期或披露日期缺失和无法解析均计无效。",
            "",
            "| 表 | 无效报告日 | 无效披露日 | 披露早于报告日 | 其他异常 |",
            "|---|---:|---:|---:|---|",
        ]
    )
    for name, table in sorted(tables.items()):
        disclosure = table.get("disclosure", {})
        flags = [i for key in ("evidence", "option_days") for i in table.get(key, {}).get("issues", [])]
        if disclosure.get("missing_columns"):
            flags.append("缺日期列")
        if flags or any(disclosure.values()):
            lines.append(
                row(
                    name,
                    *(disclosure.get(k, "—") for k in ("invalid_report", "invalid_publication", "reversed")),
                    "、".join(LABELS.get(flag, flag) for flag in flags) or "—",
                )
            )

    lines.extend(
        [
            "",
            "## 全部登记表",
            "",
            "实读区间只列核验过的日期。未做日期扫描的表显示横线。目标频率来自维护计划。"
            "例行回执状态不能证明所有字段、上市区间和历史版本均已核实。",
            "",
            "| 表 | 优先级 / 批次 | 目标频率 | 行数 | 实读区间 | 回执 | 必需项目 | 可选项目 |",
            "|---|---|---|---:|---|---|---|---|",
        ]
    )
    for name, table in sorted(tables.items(), key=lambda item: (item[1]["batch"], item[0])):
        if sum(p["rows"] for p in table.get("partitions", {}).values()) != table["rows"]:
            raise ValueError(f"Physical row count mismatch for {name}")
        dates = f"{table['first']} 至 {table['last']}" if table.get("first") else "—"
        lines.append(
            row(
                f"`{name}`",
                f"{table['priority']} / {table['batch']}",
                table["target_cadence"],
                f"{table['rows']:,}",
                dates,
                table["state"],
                "、".join(table["required"]) or "—",
                "、".join(table["optional"]) or "—",
            )
        )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("coverage", type=Path)
    parser.add_argument("--run", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    body = render(json.loads(args.coverage.read_bytes()), args.run)
    args.output.write_text(body, encoding="utf-8")


if __name__ == "__main__":
    main()
