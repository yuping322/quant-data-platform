"""写入时数据质量门 — 结构化质量校验、审计与可选严格拦截。

所有经 StoreManager 的写入（upsert_write / upsert_write_meta / write）在落盘前
都会通过本模块校验一次新数据，产出结构化的 QualityReport：

- 默认（宽松）模式：仅记录一条汇总 WARNING 日志 + 追加 JSONL 审计记录，不阻断写入
- 严格模式（环境变量 ``ANALYSIS_DATA_QUALITY_STRICT=1``）：存在 CRITICAL 问题时
  抛出 DataQualityError，拒绝写入

检查项:
    pk_null            主键列空值（这些行会被写入层丢弃）          CRITICAL
    pk_duplicate       主键重复（写入层 keep=last 去重）           WARNING
    ohlc_inconsistent  high < low / high < close / close < low     WARNING
    nonpositive_price  close <= 0 或 open <= 0                     WARNING
    negative_value     volume / amount 为负                        CRITICAL
    high_null_ratio    关键列空值率 > 80%                           WARNING
    all_null_column    schema 列全为空                              INFO
    date_out_of_range  日期在未来（>明天）或过于久远（<1990）        WARNING
    unit_suspect       amount/volume/market_cap 量级疑似单位错误     WARNING
    adapter_schema_extra  adapter 输出含 schema 外列               INFO
    adapter_schema_drop   adapter 输出缺失 schema 列               WARNING
    adapter_all_null_schema_col schema 列在输出中全空              INFO

用法:
    from qdata.core.store.quality_gate import check_quality

    report = check_quality(df, "stock_daily", schema=..., primary_key=["symbol", "date"])
    if report.has_critical:
        ...
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

_STRICT_ENV = "ANALYSIS_DATA_QUALITY_STRICT"

# 空值率检查覆盖的关键列
_CRITICAL_COLS = (
    "close",
    "volume",
    "amount",
    "pe_ratio",
    "pb_ratio",
    "turnover_rate",
    "market_cap",
)

_NULL_RATIO_THRESHOLD = 0.8
_MIN_DATE = pd.Timestamp("1990-01-01")

# ── 行数护栏（跨表通用） ────────────────────────────────────────────
#
# 2026-07-25 事故（见 docs/design/data_bulk_corruption_postmortem_20260725.md）：
# Tushare 部分响应（本该 ~5500 行的表只返回 14 行）被当成正常数据写入，
# 该分区数据灾难性丢失。事后只在 fetcher.py 的一个函数里加了 70% 阈值，
# 全库其余写入点（59 处 upsert_write 调用）仍然裸奔。这里把护栏下沉到
# 写入层，一次覆盖所有调用点。
_ROW_COUNT_BASELINE_FILENAME = "row_count_baselines.json"
_ROW_COUNT_MIN_SAMPLES = 5  # 样本数低于此值时不检查（冷启动/新表/测试环境不误报）
_ROW_COUNT_MAX_SAMPLES = 30  # 每张表滚动保留的历史样本数上限
_ROW_COUNT_DROP_RATIO = 0.5  # 写入后行数 < 历史中位数 * 此比例 → 判定异常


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


# ── 检查实现 ─────────────────────────────────────────────────────────


def _to_float(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def _check_pk(
    df: pd.DataFrame, primary_key: list[str], issues: list[QualityIssue]
) -> None:
    pk_present = [c for c in primary_key if c in df.columns]
    if not pk_present:
        return
    null_mask = df[pk_present].isna().any(axis=1)
    n_null = int(null_mask.sum())
    if n_null:
        issues.append(
            QualityIssue(
                check="pk_null",
                severity=Severity.CRITICAL,
                count=n_null,
                detail=f"主键列 {pk_present} 存在空值，这些行会被丢弃",
            )
        )
    valid = df.loc[~null_mask, pk_present]
    n_dup = int(valid.duplicated().sum())
    if n_dup:
        issues.append(
            QualityIssue(
                check="pk_duplicate",
                severity=Severity.WARNING,
                count=n_dup,
                detail=f"主键 {pk_present} 重复，写入时保留最后一条",
            )
        )


def _check_ohlc(df: pd.DataFrame, issues: list[QualityIssue]) -> None:
    if not all(c in df.columns for c in ("open", "high", "low", "close")):
        return
    h = _to_float(df["high"])
    lo = _to_float(df["low"])
    c = _to_float(df["close"])
    o = _to_float(df["open"])
    bad = int(((h < lo) | (h < c) | (h < o) | (c < lo) | (o < lo)).sum())
    if bad:
        issues.append(
            QualityIssue(
                check="ohlc_inconsistent",
                severity=Severity.WARNING,
                count=bad,
                detail="OHLC 不满足 high >= open/close >= low",
            )
        )
    nonpos = int(((c <= 0) | (o <= 0)).sum())
    if nonpos:
        issues.append(
            QualityIssue(
                check="nonpositive_price",
                severity=Severity.WARNING,
                count=nonpos,
                detail="open/close 存在 <= 0 的价格",
            )
        )


def _check_negative_values(df: pd.DataFrame, issues: list[QualityIssue]) -> None:
    for col in ("volume", "amount"):
        if col not in df.columns:
            continue
        n_neg = int((_to_float(df[col]) < 0).sum())
        if n_neg:
            issues.append(
                QualityIssue(
                    check="negative_value",
                    severity=Severity.CRITICAL,
                    count=n_neg,
                    detail=f"{col} 存在负值",
                )
            )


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


def _check_date_range(df: pd.DataFrame, issues: list[QualityIssue]) -> None:
    if "date" not in df.columns:
        return
    dates = pd.to_datetime(df["date"], errors="coerce")
    if dates.isna().all():
        return
    tomorrow = pd.Timestamp.now().normalize() + pd.Timedelta(days=1)
    n_future = int((dates > tomorrow).sum())
    n_ancient = int((dates < _MIN_DATE).sum())
    if n_future:
        issues.append(
            QualityIssue(
                check="date_out_of_range",
                severity=Severity.WARNING,
                count=n_future,
                detail=f"date 晚于 {tomorrow.date()}（未来日期）",
            )
        )
    if n_ancient:
        issues.append(
            QualityIssue(
                check="date_out_of_range",
                severity=Severity.WARNING,
                count=n_ancient,
                detail=f"date 早于 {_MIN_DATE.date()}",
            )
        )


def _check_unit_sanity(df: pd.DataFrame, issues: list[QualityIssue]) -> None:
    heuristics = (
        ("amount", 1.0, "amount < 1 元，疑似单位错误（分/厘）"),
        ("volume", 100.0, "volume < 100 股，疑似手→股未换算"),
        ("market_cap", 1e4, "market_cap < 1e4 元，疑似万元→元未换算"),
    )
    n = len(df)
    for col, floor, msg in heuristics:
        if col not in df.columns:
            continue
        vals = _to_float(df[col])
        n_bad = int(((vals > 0) & (vals < floor)).sum())
        # 少量小值可能是正常数据（如停牌股 volume 很小），超过 5% 才报
        if n_bad and n_bad > n * 0.05:
                issues.append(
                    QualityIssue(
                        check="unit_suspect",
                        severity=Severity.WARNING,
                        count=n_bad,
                        detail=msg,
                    )
                )


def _check_adapter_output_schema(
    df: pd.DataFrame, schema: dict[str, str] | None, issues: list[QualityIssue]
) -> None:
    """适配器输出与注册 schema 的对齐检查（列契约一致性）。

    - df 有但 schema 无的列：adapter_schema_extra（INFO，静默丢列的早期预警）
    - schema 有但 df 无的列：adapter_schema_drop（WARNING，列缺失）
    - schema 有且 df 有但全空的列：adapter_all_null_schema_col（INFO）
    """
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
    pk_cols = {"date", "ts_code"}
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
    if pk_list:
        _check_pk(df, pk_list, issues)
    _check_ohlc(df, issues)
    _check_negative_values(df, issues)
    _check_null_ratio(df, schema, issues)
    _check_date_range(df, issues)
    _check_unit_sanity(df, issues)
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
            # 懒加载避免 core.store ↔ core.config 的导入时序问题
            from qdata.core.config import TEMP_AUDIT_DIR  # noqa: PLC0415

            audit_dir = TEMP_AUDIT_DIR / "quality_gate"
        path = Path(audit_dir)
        path.mkdir(parents=True, exist_ok=True)
        fname = path / f"{pd.Timestamp.now().strftime('%Y-%m-%d')}.jsonl"
        with fname.open("a", encoding="utf-8") as f:
            f.write(json.dumps(report.to_dict(), ensure_ascii=False) + "\n")
    except Exception as e:  # 审计不可阻断写入
        logger.debug("quality_gate audit write failed: %s", e)


def enforce_quality_gate(
    df: pd.DataFrame,
    table: str,
    schema: dict[str, str] | None = None,
    primary_key: list[str] | str | None = None,
    partition: str | None = None,
) -> QualityReport:
    """写入路径的质量门：校验 → 汇总日志 → 审计 → 严格模式拦截。

    Raises:
        DataQualityError: 严格模式下存在 CRITICAL 问题时。
    """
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
    # 仅 WARNING 及以上写审计；INFO 级（如可选列全空）属正常情况，避免审计洪水
    if report.has_actionable:
        audit_report(report)

    if report.has_critical and is_strict_mode():
        raise DataQualityError(report)
    return report


# ── 行数护栏 ────────────────────────────────────────────────────────


def _default_row_count_baseline_path() -> Path:
    # 懒加载避免 core.store ↔ core.config 的导入时序问题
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
    except Exception as e:  # 基线维护不可阻断写入
        logger.debug("row count baseline write failed: %s", e)


def check_row_count_guard(
    rows: int,
    table: str,
    partition: str | None = None,
    *,
    baseline_path: os.PathLike | str | None = None,
    update: bool = True,
) -> QualityIssue | None:
    """写入后行数护栏：本次写入的最终行数远低于该表历史中位数时告警。

    调用方应传入 **合并完成后** 的最终行数（如 upsert 的 merged 行数），
    而不是本次新到的增量行数——这样单 symbol / 小范围的合法增量更新
    （merge 后该分区仍是全量）不会被误伤，只有"这个分区本该有整片数据、
    却只拿到一小部分"的场景才会命中（2026-07-25 事故的模式：bulk 拉取
    被限流截断，覆盖了当天本该是全市场的分区）。

    冷启动（该表历史样本数 < ``_ROW_COUNT_MIN_SAMPLES``）时不检查，只记录
    样本，避免新表/测试环境因为样本太少而误报。

    Args:
        baseline_path: 基线文件路径，默认 ``data_cache/temp/audit/`` 下。
            测试/一次性校验请显式传入临时路径，避免污染真实基线。
        update: 是否把本次行数计入基线滚动窗口。默认 True（生产写入路径
            应该更新基线）；只读校验/审计脚本可传 False。

    Returns:
        命中护栏时返回 QualityIssue（WARNING 级别，由调用方决定是否升级
        为 CRITICAL 并走 strict-mode 拦截），否则 None。
    """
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

    if update:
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
    """行数护栏的 enforce 版本：校验 → 汇总日志 → 审计 → 严格模式拦截。

    与 :func:`enforce_quality_gate` 共用同一个 ``ANALYSIS_DATA_QUALITY_STRICT``
    开关——行数骤降本质上就是一种数据质量问题，复用同一套宽松/严格语义，
    不新开一个环境变量。

    Raises:
        DataQualityError: 严格模式下命中护栏时。
    """
    report = QualityReport(table=table, rows=rows, partition=partition)
    issue = check_row_count_guard(
        rows, table, partition=partition, baseline_path=baseline_path, update=update
    )
    if issue is None:
        return report

    # 复用 enforce_quality_gate 的严重级别：护栏存在的意义就是防止不可逆的
    # 数据丢失，因此按 CRITICAL 处理（是否真正拦截写入仍取决于 strict mode）。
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
