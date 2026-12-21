"""写入时数据质量门 — 结构化质量校验、审计与可选严格拦截。

所有经 StoreManager 的写入（upsert_write / upsert_write_meta / write）在落盘前
都会通过本模块校验一次新数据，产出结构化的 QualityReport：

- 默认（宽松）模式：仅记录一条汇总 WARNING 日志 + 追加 JSONL 审计记录，不阻断写入
- 严格模式（环境变量 ``ANALYSIS_DATA_QUALITY_STRICT=1``）：存在 CRITICAL 问题时
  抛出 DataQualityError，拒绝写入

核心数据帧规则（PK / OHLCV / +/-inf / 负量 / 单位量级 / 日期越界）全部委托给
Layer 1 唯一规则内核 ``qdata.quality.rules``，本模块仅保留写时特有的行数护栏、
严格模式阻断与审计日志逻辑。
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from qdata.quality.rules import (
    ValueRuleIssue,
    check_date_bounds,
    check_frame_value_sanity,
    check_primary_key_integrity,
    check_unit_ratios,
)

logger = logging.getLogger(__name__)

_STRICT_ENV = "ANALYSIS_DATA_QUALITY_STRICT"

# 空值率检查覆盖的关键列
_CRITICAL_COLS = (
    "close",
    "volume",
    "amount",
    "pe_ratio",
    "pe_ttm",
    "pb_ratio",
    "turnover_rate",
    "market_cap",
)

_NULL_RATIO_THRESHOLD = 0.8

# ── 行数护栏（跨表通用） ────────────────────────────────────────────
_ROW_COUNT_BASELINE_FILENAME = "row_count_baselines.json"
_ROW_COUNT_MIN_SAMPLES = 5
_ROW_COUNT_MAX_SAMPLES = 30
_ROW_COUNT_DROP_RATIO = 0.5


class Severity:
    """检查项严重级别（字符串常量，便于 JSON 序列化）。"""

    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


@dataclass
class QualityIssue:
    """单条质量问题。"""

    check: str
    severity: str
    count: int
    detail: str


@dataclass
class QualityReport:
    """一次写入的质量校验结果。"""

    table: str
    rows: int
    partition: str | None = None
    issues: list[QualityIssue] = field(default_factory=list)
    checked_at: str = field(
        default_factory=lambda: pd.Timestamp.now().isoformat(timespec="seconds")
    )

    @property
    def passed(self) -> bool:
        return not self.issues

    @property
    def has_critical(self) -> bool:
        return any(i.severity == Severity.CRITICAL for i in self.issues)

    @property
    def has_actionable(self) -> bool:
        """是否存在 WARNING 及以上的问题（INFO 级不算，避免审计噪音）。"""
        return any(i.severity != Severity.INFO for i in self.issues)

    def to_dict(self) -> dict[str, Any]:
        return {
            "table": self.table,
            "rows": self.rows,
            "partition": self.partition,
            "checked_at": self.checked_at,
            "issues": [asdict(i) for i in self.issues],
        }

    def summary(self) -> str:
        parts = [f"{i.check}={i.count}" for i in self.issues]
        return (
            f"table={self.table} partition={self.partition} rows={self.rows}: "
            + ", ".join(parts)
        )


class DataQualityError(Exception):
    """严格模式下，数据存在 CRITICAL 质量问题时抛出。"""

    def __init__(self, report: QualityReport):
        self.report = report
        critical = [i for i in report.issues if i.severity == Severity.CRITICAL]
        super().__init__(
            f"Data quality gate rejected write to '{report.table}': "
            + "; ".join(f"{i.check} ({i.count} rows): {i.detail}" for i in critical)
        )


def is_strict_mode() -> bool:
    """是否启用严格模式（CRITICAL 问题拒绝写入）。"""
    return os.getenv(_STRICT_ENV, "").strip().lower() in ("1", "true", "yes", "on")


# ── 统一规则内核映射 ────────────────────────────────────────────────


def _map_rule_issue(vi: ValueRuleIssue) -> QualityIssue | None:
    """Map a Layer 1 ValueRuleIssue to write-time QualityIssue semantics."""
    code = vi.code
    if code == "pk_missing_column":
        return QualityIssue("pk_missing_column", Severity.CRITICAL, vi.affected_rows, vi.detail)
    if code == "pk_null":
        return QualityIssue("pk_null", Severity.CRITICAL, vi.affected_rows, vi.detail)
    if code == "duplicate_primary_key":
        # 写入层会 keep=last 去重，写时记 WARNING（读侧审计仍为 CRITICAL）
        return QualityIssue("pk_duplicate", Severity.WARNING, vi.affected_rows, vi.detail)
    if code == "ohlcv_high_lt_low":
        return QualityIssue("ohlc_inconsistent", Severity.CRITICAL, vi.affected_rows, vi.detail)
    if code in ("ohlcv_open_outside_range", "ohlcv_close_outside_range"):
        return QualityIssue("ohlc_inconsistent", Severity.WARNING, vi.affected_rows, vi.detail)
    if code.startswith("ohlcv_non_positive_") or code == "non_positive_market_cap":
        return QualityIssue("nonpositive_price", Severity.WARNING, vi.affected_rows, vi.detail)
    if code.startswith("infinite_"):
        return QualityIssue("infinite_price", Severity.CRITICAL, vi.affected_rows, vi.detail)
    if code in ("negative_volume", "negative_amount"):
        return QualityIssue("negative_value", Severity.CRITICAL, vi.affected_rows, vi.detail)
    if code == "date_out_of_range":
        return QualityIssue("date_out_of_range", Severity.WARNING, vi.affected_rows, vi.detail)
    if code in ("unit_suspect", "market_cap_unit_mismatch", "ohlcv_unit_mismatch"):
        return QualityIssue("unit_suspect", Severity.WARNING, vi.affected_rows, vi.detail)
    if code == "all_null_metric":
        return QualityIssue("all_null_metric", Severity.CRITICAL, vi.affected_rows, vi.detail)
    return None


def _check_null_ratio(
    df: pd.DataFrame, schema: dict[str, str] | None, issues: list[QualityIssue]
) -> None:
    n = len(df)
    for col in _CRITICAL_COLS:
        if col not in df.columns:
            continue
        null_ratio = df[col].isna().sum() / n
        if null_ratio > _NULL_RATIO_THRESHOLD:
            issues.append(
                QualityIssue(
                    check="high_null_ratio",
                    severity=Severity.WARNING,
                    count=int(df[col].isna().sum()),
                    detail=f"关键列 {col} 空值率 {null_ratio:.0%}",
                )
            )
    if schema:
        all_null = [c for c in schema if c in df.columns and df[c].isna().all()]
        if all_null:
            issues.append(
                QualityIssue(
                    check="all_null_column",
                    severity=Severity.INFO,
                    count=len(all_null),
                    detail=f"全空列: {all_null[:10]}",
                )
            )


def _check_adapter_output_schema(
    df: pd.DataFrame, schema: dict[str, str] | None, issues: list[QualityIssue]
) -> None:
    """适配器输出与注册 schema 的对齐检查（列契约一致性）。"""
    if not schema:
        return
    df_set = set(df.columns)
    sch_set = set(schema)
    extras = df_set - sch_set
    missing = sch_set - df_set
    if extras:
        issues.append(
            QualityIssue(
                check="adapter_schema_extra",
                severity=Severity.INFO,
                count=len(extras),
                detail=f"adapter 输出含 schema 外列：{sorted(extras)}（可能需 filter_to_schema）",
            )
        )
    if missing:
        issues.append(
            QualityIssue(
                check="adapter_schema_drop",
                severity=Severity.WARNING,
                count=len(missing),
                detail=f"adapter 输出缺失 schema 列：{sorted(missing)}",
            )
        )
    pk_cols = {"date", "symbol", "ts_code"}
    for col in sch_set:
        if col in df.columns and col not in pk_cols and df[col].isna().all():
            issues.append(
                QualityIssue(
                    check="adapter_all_null_schema_col",
                    severity=Severity.INFO,
                    count=0,
                    detail=f"schema 列 {col} 全部为空（适配器可能未填充）",
                )
            )


# ── 公共 API ────────────────────────────────────────────────────────


def check_quality(
    df: pd.DataFrame,
    table: str,
    schema: dict[str, str] | None = None,
    primary_key: list[str] | str | None = None,
    partition: str | None = None,
) -> QualityReport:
    """对待写入数据做结构化质量校验，返回 QualityReport（不修改数据、不抛异常）。"""
    report = QualityReport(
        table=table, rows=0 if df is None else len(df), partition=partition
    )
    if df is None or df.empty:
        return report

    issues = report.issues
    pk_list = [primary_key] if isinstance(primary_key, str) else list(primary_key or [])

    rule_issues: list[ValueRuleIssue] = []
    if pk_list:
        rule_issues.extend(check_primary_key_integrity(table, df, pk_list))
    rule_issues.extend(check_frame_value_sanity(table, df, allow_empty=True))
    rule_issues.extend(check_date_bounds(df))
    rule_issues.extend(check_unit_ratios(df))

    seen_unit_cols: set[str | None] = set()
    for vi in rule_issues:
        # 避免 stock_valuation.market_cap 在 value_sanity 和 unit_ratios 中重复报两次 unit_suspect
        if vi.code in ("unit_suspect", "market_cap_unit_mismatch", "ohlcv_unit_mismatch"):
            if vi.column in seen_unit_cols:
                continue
            seen_unit_cols.add(vi.column)
        mapped = _map_rule_issue(vi)
        if mapped is not None:
            issues.append(mapped)

    _check_null_ratio(df, schema, issues)
    _check_adapter_output_schema(df, schema, issues)
    return report


def audit_report(
    report: QualityReport, audit_dir: os.PathLike | str | None = None
) -> None:
    """将有问题的报告追加到审计 JSONL（按天分文件）。失败不抛异常。"""
    if report.passed:
        return
    try:
        if audit_dir is None:
            from qdata.core.config import TEMP_AUDIT_DIR  # noqa: PLC0415

            audit_dir = TEMP_AUDIT_DIR / "quality_gate"
        path = Path(audit_dir)
        path.mkdir(parents=True, exist_ok=True)
        fname = path / f"{pd.Timestamp.now().strftime('%Y-%m-%d')}.jsonl"
        with fname.open("a", encoding="utf-8") as f:
            f.write(json.dumps(report.to_dict(), ensure_ascii=False) + "\n")
    except Exception as e:
        logger.debug("quality_gate audit write failed: %s", e)


def enforce_quality_gate(
    df: pd.DataFrame,
    table: str,
    schema: dict[str, str] | None = None,
    primary_key: list[str] | str | None = None,
    partition: str | None = None,
) -> QualityReport:
    """写入路径的质量门：校验 → 汇总日志 → 审计 → 严格模式拦截。"""
    report = check_quality(
        df, table, schema=schema, primary_key=primary_key, partition=partition
    )
    if report.passed:
        return report

    if report.has_critical:
        level = logging.WARNING
    elif report.has_actionable:
        level = logging.INFO
    else:
        level = logging.DEBUG
    logger.log(level, "Quality gate: %s", report.summary())
    if report.has_actionable:
        audit_report(report)

    if report.has_critical and is_strict_mode():
        raise DataQualityError(report)
    return report


# ── 行数护栏 ────────────────────────────────────────────────────────


def _default_row_count_baseline_path() -> Path:
    from qdata.core.config import TEMP_AUDIT_DIR  # noqa: PLC0415

    return TEMP_AUDIT_DIR / _ROW_COUNT_BASELINE_FILENAME


def _load_row_count_baselines(path: Path) -> dict[str, list[int]]:
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def _save_row_count_baselines(path: Path, data: dict[str, list[int]]) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f"{path.suffix}.{os.getpid()}.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)
    except Exception as e:
        logger.debug("row count baseline write failed: %s", e)


def check_row_count_guard(
    rows: int,
    table: str,
    partition: str | None = None,
    *,
    baseline_path: os.PathLike | str | None = None,
    update: bool = True,
) -> QualityIssue | None:
    """写入后行数护栏：本次写入的最终行数远低于该表历史中位数时告警。"""
    path = Path(baseline_path) if baseline_path is not None else _default_row_count_baseline_path()
    baselines = _load_row_count_baselines(path)
    history = baselines.get(table, [])

    issue: QualityIssue | None = None
    if len(history) >= _ROW_COUNT_MIN_SAMPLES:
        sorted_hist = sorted(history)
        median = sorted_hist[len(sorted_hist) // 2]
        if median > 0 and rows < median * _ROW_COUNT_DROP_RATIO:
            issue = QualityIssue(
                check="row_count_drop",
                severity=Severity.WARNING,
                count=rows,
                detail=(
                    f"分区 {partition or '(meta)'} 写入后行数 {rows} 远低于历史中位数 "
                    f"{median}（阈值 {_ROW_COUNT_DROP_RATIO:.0%}），疑似部分响应/截断写入"
                ),
            )

    if update and issue is None:
        history = [*history, rows][-_ROW_COUNT_MAX_SAMPLES:]
        baselines[table] = history
        _save_row_count_baselines(path, baselines)

    return issue


def enforce_row_count_guard(
    rows: int,
    table: str,
    partition: str | None = None,
    *,
    baseline_path: os.PathLike | str | None = None,
    update: bool = True,
) -> QualityReport:
    """行数护栏的 enforce 版本：校验 → 汇总日志 → 审计 → 严格模式拦截。"""
    report = QualityReport(table=table, rows=rows, partition=partition)
    issue = check_row_count_guard(
        rows, table, partition=partition, baseline_path=baseline_path, update=update
    )
    if issue is None:
        return report

    issue.severity = Severity.CRITICAL
    report.issues.append(issue)
    logger.warning("Row count guard: %s", report.summary())
    audit_report(report)
    if is_strict_mode():
        raise DataQualityError(report)
    return report


__all__ = [
    "DataQualityError",
    "QualityIssue",
    "QualityReport",
    "Severity",
    "audit_report",
    "check_quality",
    "check_row_count_guard",
    "enforce_quality_gate",
    "enforce_row_count_guard",
    "is_strict_mode",
]
