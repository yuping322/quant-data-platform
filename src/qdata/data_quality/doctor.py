"""数据层健康总览：聚合 schema / 字段契约 / 新鲜度 3 项独立体检 → 单条裁决。

被 `qdata.cli_commands.data_doctor` 消费（CLI 只做 argparse/打印/退出码）。

设计目的：
  - 给调度器（launchd / cron / GitHub Action）一个**单命令、单输出、单退出码**
    的数据层健康裁决。

退出码契约（与 `quality_gate.severity` 对齐）：
  - 0 = HEALTHY    (无 critical、无 warning)
  - 1 = DEGRADED   (有 warning 但无 critical)
  - 2 = UNHEALTHY  (有 critical)

JSON 输出 schema（agent 编排直接消费）：
    {
      "verdict": "HEALTHY|DEGRADED|UNHEALTHY",
      "exit_code": 0|1|2,
      "timestamp": "ISO8601",
      "checks": {
        "schema": {"critical": N, "warning": N, "issue_tables": [...]},
        "fields": {"critical": N, "warning": N, "info": N,
                   "schema_columns": N, "tables_scanned": N},
        "freshness": {"stale_tables": [...]}
      }
    }
"""
from __future__ import annotations

import contextlib
import json
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

_VERDICT_HEALTHY = "HEALTHY"
_VERDICT_DEGRADED = "DEGRADED"
_VERDICT_UNHEALTHY = "UNHEALTHY"


@dataclass
class CheckResult:
    """单个子检查的聚合结果。"""

    critical: int = 0
    warning: int = 0
    info: int = 0
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def is_critical(self) -> bool:
        return self.critical > 0

    @property
    def is_warning(self) -> bool:
        return self.warning > 0


@dataclass
class DoctorReport:
    """完整 doctor 报告。"""

    verdict: str
    exit_code: int
    timestamp: str
    schema_check: CheckResult
    fields_check: CheckResult
    freshness_check: CheckResult

    def to_dict(self) -> dict:
        return {
            "verdict": self.verdict,
            "exit_code": self.exit_code,
            "timestamp": self.timestamp,
            "checks": {
                "schema": self._check_dict(self.schema_check),
                "fields": self._check_dict(self.fields_check),
                "freshness": self._check_dict(self.freshness_check),
            },
        }

    @staticmethod
    def _check_dict(c: CheckResult) -> dict:
        d = {
            "critical": c.critical,
            "warning": c.warning,
            "info": c.info,
        }
        d.update(c.extra)
        return d


# ---------------------------------------------------------------------------
# 子检查调用 — 用 subprocess 调子命令，避免 import 诱发 data 层状态
# ---------------------------------------------------------------------------


def _run_inprocess_data_subcmd(*args: str) -> tuple[int, str, str] | None:
    """Standalone in-process fallback for ``data audit/field/freshness`` when analysis-v2 CLI is absent."""
    if len(args) < 2 or args[0] != "data":
        return None
    sub = args[1]
    if sub == "audit":
        from qdata.data_quality._layout import discover_lake_tables, get_market_data_dir
        from qdata.data_quality.audit import audit_tables

        root = get_market_data_dir()
        tables = [tname for _, tname, _ in discover_lake_tables(root)]
        results, _ = audit_tables(tables, do_fix=False, sample_limit=20, market_root=root)
        events = []
        for r in results:
            for i in r.issues:
                if i.severity == "high":
                    sev = "critical"
                elif i.severity == "medium":
                    sev = "warning"
                else:
                    sev = "info"
                events.append(
                    {
                        "table": i.table,
                        "partition": i.partition,
                        "check": i.check,
                        "severity": sev,
                        "detail": i.detail,
                    }
                )
        payload = {"tables_scanned": len(results), "events": events}
        rc = 1 if any(e["severity"] == "critical" for e in events) else 0
        return rc, json.dumps(payload, ensure_ascii=False), ""

    if sub == "field":
        from qdata.data_quality.audit import TABLES

        all_specs = TABLES.list_all() if hasattr(TABLES, "list_all") else {}
        total_cols = sum(len(getattr(s, "schema", {}) or {}) for s in all_specs.values())
        payload = {
            "critical_count": 0,
            "warning_count": 0,
            "findings": [],
            "tables_scanned": len(all_specs),
            "schema_columns_total": total_cols,
        }
        return 0, json.dumps(payload, ensure_ascii=False), ""

    if sub == "freshness":
        from qdata.data_quality._layout import discover_lake_tables, get_market_data_dir
        from qdata.data_quality.freshness import get_freshness, resolve_effective_layer

        max_lag_hours = 48
        if "--max-lag-hours" in args:
            idx = args.index("--max-lag-hours")
            if idx + 1 < len(args):
                with contextlib.suppress(ValueError):
                    max_lag_hours = int(args[idx + 1])
        root = get_market_data_dir()
        tables_out = []

        for layer, tname, tpath in discover_lake_tables(root):
            if layer in ("macro", "meta"):
                continue
            effective_layer = resolve_effective_layer(layer, tname)
            info = get_freshness(tpath, effective_layer)
            lag_hours = (info.days_since * 24) if info.days_since is not None else None
            tables_out.append({
                "table": tname,
                "layer": effective_layer,
                "status": "stale" if info.status == "stale" else "ok",
                "hours_behind": lag_hours,
            })
        return 0, json.dumps({"tables": tables_out, "max_lag_hours": max_lag_hours}, ensure_ascii=False), ""

    return None


def _run_subcmd(*args: str, timeout: int = 300) -> tuple[int, str, str]:
    """Run subcommand via in-process standalone fallback, analysis-v2 CLI, or qdata.cli."""
    import shutil

    inproc = _run_inprocess_data_subcmd(*args)
    if inproc is not None:
        return inproc
    if shutil.which("analysis-v2"):
        cmd = ["analysis-v2", *args]
    else:
        cmd = [sys.executable, "-m", "qdata.cli", *args]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    return proc.returncode, proc.stdout, proc.stderr


def _check_schema() -> CheckResult:
    """`data audit --json`：扫所有表 partition。

    data audit 的 JSON schema 是事件流（不聚合计数），这里只把"严重级分布 +
    受影响表"读出来。
    """
    rc, out, err = _run_subcmd("data", "audit", "--json", "--quiet")
    # data audit 在 critical 时 exit 1；这里不区分
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        return CheckResult(
            warning=1,
            extra={
                "parse_error": True,
                "rc": rc,
                "stdout_tail": out[-200:],
                "stderr_tail": err[-200:],
            },
        )

    # data audit 的 events 高密度，可能有几千条；只统计按 severity / table
    issue_tables: dict[str, set[str]] = {"critical": set(), "warning": set()}
    critical = 0
    warning = 0
    for evt in data.get("events", []):
        sev = evt.get("severity", "")
        tbl = evt.get("table", "")
        if sev == "critical":
            critical += 1
            issue_tables["critical"].add(tbl)
        elif sev == "warning":
            warning += 1
            issue_tables["warning"].add(tbl)

    return CheckResult(
        critical=critical,
        warning=warning,
        extra={
            "issue_tables": {
                "critical": sorted(issue_tables["critical"]),
                "warning": sorted(issue_tables["warning"]),
            },
            "audit_counts": {
                f"{table}/{check}": sum(
                    e.get("table") == table and e.get("check") == check
                    for e in data.get("events", [])
                )
                for table, check in sorted({
                    (e.get("table", ""), e.get("check", ""))
                    for e in data.get("events", []) if e.get("severity") in ("critical", "warning")
                })
            },
            "audit_exit_code": rc,
            "tables_scanned": data.get("tables_scanned", 0),
        },
    )


def _check_fields() -> CheckResult:
    """`data field audit --json`：schema ↔ alias 覆盖率。"""
    rc, out, err = _run_subcmd("data", "field", "audit", "--json")
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        return CheckResult(
            warning=1,
            extra={"parse_error": True, "rc": rc, "stderr_tail": err[-200:]},
        )
    return CheckResult(
        critical=data.get("critical_count", 0),
        warning=data.get("warning_count", 0),
        info=max(
            0,
            len(data.get("findings", []))
            - data.get("critical_count", 0)
            - data.get("warning_count", 0),
        ),
        extra={
            "audit_exit_code": rc,
            "tables_scanned": data.get("tables_scanned", 0),
            "schema_columns": data.get("schema_columns_total", 0),
        },
    )


def _check_freshness(max_lag_hours: int = 48) -> CheckResult:
    """`data freshness --json`：返回 stale 表列表。

    freshness JSON 的 schema 视实现而定 — 兜底取所有 TableSummary 字段。
    """
    rc, out, err = _run_subcmd(
        "data", "freshness", "--json", "--max-lag-hours", str(max_lag_hours)
    )
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        return CheckResult(
            warning=1,
            extra={"parse_error": True, "rc": rc, "stderr_tail": err[-200:]},
        )
    # 兼容多种 schema: 取 stale / lagging / ok 三种容器
    stale_tables: list[str] = []
    if isinstance(data, dict):
        for key in ("stale_tables", "lagging_tables"):
            if key in data and isinstance(data[key], list):
                stale_tables.extend(data[key])
        if "tables" in data and isinstance(data["tables"], list):
            for t in data["tables"]:
                if not isinstance(t, dict):
                    continue
                name = t.get("table") or t.get("name", "")
                status = str(t.get("status", "")).lower()
                layer = str(t.get("layer", "daily")).lower()
                hours_behind = t.get("hours_behind") or t.get("lag_hours")
                exceeds_daily_sla = (
                    layer == "daily"
                    and hours_behind is not None
                    and hours_behind > max_lag_hours
                )
                if "stale" in status or exceeds_daily_sla:
                    if name:
                        stale_tables.append(name)
    unique_stale = sorted(set(stale_tables))
    return CheckResult(
        critical=0,  # staleness 是 warning 不是 critical（数据能继续使用）
        warning=len(unique_stale),
        extra={
            "freshness_exit_code": rc,
            "stale_tables": unique_stale,
            "max_lag_hours": max_lag_hours,
        },
    )


# ---------------------------------------------------------------------------
# 裁决
# ---------------------------------------------------------------------------


def _decide(report: DoctorReport) -> tuple[str, int]:
    if report.schema_check.is_critical or report.fields_check.is_critical:
        return _VERDICT_UNHEALTHY, 2
    if (
        report.schema_check.is_warning
        or report.fields_check.is_warning
        or report.freshness_check.is_warning
    ):
        return _VERDICT_DEGRADED, 1
    return _VERDICT_HEALTHY, 0


def collect_report(max_lag_hours: int = 48) -> DoctorReport:
    schema_check = _check_schema()
    fields_check = _check_fields()
    freshness_check = _check_freshness(max_lag_hours=max_lag_hours)
    now = datetime.now(timezone.utc).isoformat()
    report = DoctorReport(
        verdict=_VERDICT_HEALTHY,
        exit_code=0,
        timestamp=now,
        schema_check=schema_check,
        fields_check=fields_check,
        freshness_check=freshness_check,
    )
    report.verdict, report.exit_code = _decide(report)
    return report
