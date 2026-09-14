"""Adapter 方法实现质量审计 — 静态分析，零网络、零导入，可重复跑。

回答三个问题（`list-providers` 只回答"声明了哪些方法"，本模块回答"是否真实实现"）：
1. 每个 adapter 的每个 get_* 方法：真实实现 / raise NotImplementedError / 静默空壳（return 空 DF/None）
2. 哪些方法只有单一数据源真实实现（该源一挂，此功能就断）
3. adapter 代码 与 对应 `*-field-mapping.md` 契约文档 是否漂移（互相有我没你）

用法:
    python -m qdata.data_quality.adapter_audit
    python -m qdata.data_quality.adapter_audit --sources tushare,akshare,eastmoney
    python -m qdata.data_quality.adapter_audit --sources tushare,akshare,eastmoney --json
"""

from __future__ import annotations

import argparse
import ast
import json
import re
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parents[1] / "data"

Kind = str  # "real" | "notimpl" | "empty"

_EMPTY_RETURN_NODE_LIMIT = 25


def _is_notimpl_raise(node: ast.AST) -> bool:
    return isinstance(node, ast.Raise) and "NotImplementedError" in ast.dump(node)


def _is_empty_return_value(value: ast.expr | None) -> bool:
    if value is None:
        return True
    if isinstance(value, ast.Constant) and value.value is None:
        return True
    if (
        isinstance(value, ast.Call)
        and isinstance(value.func, ast.Attribute)
        and value.func.attr == "DataFrame"
        and not value.args
        and not value.keywords
    ):
        return True
    return False


def classify_method(fn: ast.FunctionDef) -> Kind:
    """对单个 get_* 方法体做启发式分类。"""
    if any(_is_notimpl_raise(n) for n in ast.walk(fn)):
        return "notimpl"

    returns = [n for n in ast.walk(fn) if isinstance(n, ast.Return)]
    body_size = len(list(ast.walk(fn)))
    only_empty_returns = bool(returns) and all(
        _is_empty_return_value(r.value) for r in returns
    )
    if only_empty_returns and body_size < _EMPTY_RETURN_NODE_LIMIT:
        return "empty"
    return "real"


def classify_adapter(source: str) -> dict[str, Kind]:
    """扫描 {source}_adapter.py，返回 {method_name: kind}。找不到文件返回空 dict。"""
    path = DATA_DIR / f"{source}_adapter.py"
    if not path.exists():
        path = DATA_DIR / f"{source}_data_adapter.py"
    if not path.exists():
        return {}
    tree = ast.parse(path.read_text(encoding="utf-8"))
    result: dict[str, Kind] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name.startswith("get_"):
            result[node.name] = classify_method(node)
    return result


_MD_METHOD_RE = re.compile(r"\*\*对应方法\*\*[：:]\s*`(get_[a-zA-Z0-9_]+)`")


def documented_methods(source: str) -> set[str]:
    """从 {source}-field-mapping.md 提取 `**对应方法**：`get_xxx`` 声明的方法名。"""
    path = DATA_DIR / f"{source}-field-mapping.md"
    if not path.exists():
        return set()
    return set(_MD_METHOD_RE.findall(path.read_text(encoding="utf-8")))


def build_matrix(sources: list[str]) -> dict[str, dict[str, Kind]]:
    return {s: classify_adapter(s) for s in sources}


def single_source_methods(
    matrix: dict[str, dict[str, Kind]],
) -> dict[str, list[str]]:
    """返回 {source: [只有该源真实实现的方法, ...]}。"""
    all_methods = sorted(set().union(*[set(m) for m in matrix.values()])) if matrix else []
    out: dict[str, list[str]] = {s: [] for s in matrix}
    for method in all_methods:
        real_sources = [s for s, m in matrix.items() if m.get(method) == "real"]
        if len(real_sources) == 1:
            out[real_sources[0]].append(method)
    return {s: v for s, v in out.items() if v}


def md_drift(source: str, methods: dict[str, Kind]) -> dict[str, list[str]]:
    """契约漂移: 代码里真实实现但 md 没记录 / md 记录了但代码没有(或未真实实现)。"""
    real_methods = {m for m, k in methods.items() if k == "real"}
    documented = documented_methods(source)
    return {
        "undocumented": sorted(real_methods - documented),
        "doc_but_not_real": sorted(documented - real_methods),
    }


def _format_drift_section(sources: list[str], matrix: dict[str, dict[str, Kind]]) -> list[str]:
    lines: list[str] = ["\n契约漂移（代码 vs *-field-mapping.md）："]
    any_drift = False
    for s in sources:
        drift = md_drift(s, matrix.get(s, {}))
        if not (drift["undocumented"] or drift["doc_but_not_real"]):
            continue
        any_drift = True
        lines.append(f"\n  {s}:")
        if drift["undocumented"]:
            shown = ", ".join(drift["undocumented"][:10])
            more = " ..." if len(drift["undocumented"]) > 10 else ""
            lines.append(f"    代码有实现但 md 未记录 ({len(drift['undocumented'])}): {shown}{more}")
        if drift["doc_but_not_real"]:
            shown = ", ".join(drift["doc_but_not_real"][:10])
            more = " ..." if len(drift["doc_but_not_real"]) > 10 else ""
            lines.append(f"    md 记录了但代码未真实实现 ({len(drift['doc_but_not_real'])}): {shown}{more}")
    if not any_drift:
        lines.append("  (无漂移)")
    return lines


def _format_single_source_section(sources: list[str], single: dict[str, list[str]]) -> list[str]:
    lines: list[str] = ["单源支撑方法（该源一挂，此功能立即断）："]
    if not single:
        lines.append("  (无 — 所有方法至少两源覆盖)")
    for s in sources:
        methods = single.get(s, [])
        if not methods:
            continue
        lines.append(f"\n  仅 {s} ({len(methods)}):")
        lines.extend(f"    - {method}" for method in methods)
    return lines


def to_table(sources: list[str]) -> str:
    matrix = build_matrix(sources)
    lines: list[str] = ["Adapter 方法实现质量审计", ""]
    lines.append(f"{'Source':<14} {'real':>6} {'notimpl':>9} {'empty':>7}")
    lines.append(f"{'------':<14} {'----':>6} {'-------':>9} {'-----':>7}")
    for s in sources:
        m = matrix.get(s, {})
        counts = {"real": 0, "notimpl": 0, "empty": 0}
        for k in m.values():
            counts[k] += 1
        lines.append(f"{s:<14} {counts['real']:>6} {counts['notimpl']:>9} {counts['empty']:>7}")
    lines.append("")

    lines.extend(_format_single_source_section(sources, single_source_methods(matrix)))
    lines.extend(_format_drift_section(sources, matrix))

    return "\n".join(lines)


def to_json_result(sources: list[str]) -> dict:
    matrix = build_matrix(sources)
    return {
        "matrix": matrix,
        "single_source_methods": single_source_methods(matrix),
        "md_drift": {s: md_drift(s, matrix.get(s, {})) for s in sources},
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Adapter 方法实现质量审计")
    parser.add_argument(
        "--sources",
        type=str,
        default=None,
        help="逗号分隔的源名（默认扫描 data/ 下所有 *_adapter.py）",
    )
    parser.add_argument("--json", action="store_true", help="输出 JSON 格式")
    args = parser.parse_args()

    if args.sources:
        sources = [s.strip() for s in args.sources.split(",") if s.strip()]
    else:
        sources = sorted(
            p.stem.removesuffix("_adapter")
            for p in DATA_DIR.glob("*_adapter.py")
        )

    if args.json:
        print(json.dumps(to_json_result(sources), indent=2, ensure_ascii=False))
    else:
        print(to_table(sources))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
