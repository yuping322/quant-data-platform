"""数据审计 + 自愈：schema/完整性/新鲜度检查与自动修复。

被 `qdata.cli_commands.data_audit` 消费（CLI 只做 argparse/打印/退出码，
所有检查/修复/报告生成逻辑都在这里）。

Checks:
  - schema mismatch (expected cols vs actual cols via ParquetFile)
  - missing schema columns
  - column rename needed (pe -> pe_ratio)
  - symbol format (000001.SZ vs 000001.sz vs SZ000001)
  - date column type (must be date32, not timestamp)
  - _source column pollution
  - empty partitions
  - stale data (>30d daily, >90d monthly)
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.core.field_mapping import normalize_symbol as _norm_symbol
from qdata.schemas import TABLES
from qdata.core.config import TEMP_AUDIT_DIR

_RENAME_HINTS: dict[str, str] = {
    "pe": "pe_ratio", "pe_ttm": "pe_ratio", "pb": "pb_ratio",
    "ps": "ps_ratio", "pcf": "pcf_ratio", "peg": "peg_ratio",
    "turnover": "turnover_rate", "turnover_ratio_f": "turnover_ratio",
    "total_share": "total_shares", "float_share": "circulating_shares",
    "circ_mv": "circulating_market_cap", "total_mv": "market_cap",
    "ts_code": "symbol", "trade_date": "date", "vol": "volume",
    "pct_chg": "change_pct", "prev_close": "pre_close",
}


@dataclass
class Issue:
    table: str; partition: str; check: str; severity: str; detail: str
    fixable: bool = False; fix_applied: bool = False; before: Any = None; after: Any = None


@dataclass
class TableAudit:
    table: str; issues: list[Issue] = field(default_factory=list)
    partitions_scanned: int = 0; skipped: bool = False; skip_reason: str = ""

    @property
    def status(self) -> str:
        if self.skipped: return "SKIP"
        if not self.issues: return "OK"
        if all(i.fix_applied for i in self.issues): return "FIXED"
        return "ISSUES"


# ======================================================================
# Checks
# ======================================================================

def _check_schema(issues: list[Issue], table: str, partition: str,
                  cols: set[str], schema_def: dict[str, str]) -> None:
    expected = set(schema_def)
    missing = sorted(expected - cols)
    # The existing FullA quarterly archive predates the additive fields introduced
    # after v1.0.1. Surface only these absences as coverage warnings in the daily
    # append job. Never write placeholders or excuse missing required columns.
    if os.environ.get("QDATA_FULLA_SESSIONS") == "1":
        additive = {
            "financial_balance": {"noncurrent_liab_1y", "other_receivables", "notes_payable"},
            "financial_cashflow": {"cash_dividend_paid", "cash_and_equivalents_end"},
        }.get(table, set())
        absent = sorted(additive.intersection(missing))
        if absent:
            issues.append(Issue(table, partition, "legacy_quarterly_coverage", "medium",
                                f"Unavailable historical fields: {absent}", fixable=False))
            missing = sorted(set(missing) - additive)
    if missing:
        issues.append(Issue(table, partition, "missing_columns", "high",
                            f"missing {len(missing)} schema cols: {missing[:5]}",
                            fixable=True, before=missing))
    extra = sorted(cols - expected)
    bad = [c for c in extra if c.endswith(("_new", "_x", "_y"))]
    if bad:
        issues.append(Issue(table, partition, "extra_columns", "medium",
                            f"pollution: {bad[:5]}", fixable=True, before=bad))


def _check_renames(issues: list[Issue], table: str, partition: str,
                   cols: set[str], schema_def: dict[str, str]) -> dict[str, str]:
    renames: dict[str, str] = {}
    for col in cols:
        t = _RENAME_HINTS.get(col)
        if t and t in schema_def and t not in cols and col not in schema_def:
            renames[col] = t
    if renames:
        issues.append(Issue(table, partition, "column_rename", "high",
                            f"rename {len(renames)}: {dict(list(renames.items())[:3])}",
                            fixable=True, before=renames))
    return renames


def _check_date_type(issues: list[Issue], table: str, partition: str,
                     pf: pq.ParquetFile, schema_def: dict[str, str]) -> None:
    drift: list[tuple[str, str]] = []
    for col in schema_def:
        if schema_def[col] != "date" or col not in pf.schema_arrow.names:
            continue
        idx = pf.schema_arrow.get_field_index(col)
        t = str(pf.schema_arrow.field(idx).type) if idx >= 0 else ""
        if not t.startswith("date32"):
            drift.append((col, t))
    if drift:
        issues.append(Issue(table, partition, "date_type", "medium",
                            f"{len(drift)} cols non-date32→date32: {drift[:2]}",
                            fixable=True, before=drift))


def _check_source(cols: set[str], schema_def: dict[str, str],
                  issues: list[Issue], table: str, partition: str) -> None:
    if "_source" in cols and "_source" not in schema_def:
        issues.append(Issue(table, partition, "_source_pollution", "low",
                            "pollution column", fixable=True, before=["_source"]))


import re as _re

def _arrow_type_for_col(col: str, schema_def: dict[str, str]) -> pa.DataType:
    """Resolve concrete Arrow DataType for a missing or Arrow-null column."""
    kind = str(schema_def.get(col, "")).lower()
    if kind == "date" or (not kind and col.endswith("_date")):
        return pa.date32()
    if kind in ("float", "float64", "double", "number"):
        return pa.float64()
    if kind in ("int", "int64", "integer"):
        return pa.int64()
    if kind in ("bool", "boolean"):
        return pa.bool_()
    return pa.string()


_SSE_PRIVATE_CB_RE = _re.compile(r"^99[A-Z0-9]{4}\.SH$")


def _check_symbol(issues: list[Issue], table: str, partition: str, df: pd.DataFrame) -> None:
    if "symbol" not in df.columns: return
    bad: list[str] = []
    for s in df["symbol"].dropna().astype(str).unique():
        if table == "convert_bond_list" and _SSE_PRIVATE_CB_RE.match(s):
            continue
        try:
            n = _norm_symbol(s)
            if n != s and len(bad) < 5: bad.append(s)
        except (ValueError, TypeError):
            if len(bad) < 5: bad.append(s)
    if bad:
        issues.append(Issue(table, partition, "symbol_format", "high",
                            f"{len(bad)} unnormalised: {bad}",
                            fixable=True, before=bad))


def _check_stale(issues: list[Issue], table: str, partition: str,
                 freq: str, today: datetime, ppath: Path | None = None,
                 storage_layer: str = "daily") -> None:
    if storage_layer in ("macro", "meta"):
        return
    if ppath is not None and ppath.parent.name in ("macro", "meta"):
        return
    latest_d = None
    try:
        latest_d = datetime.strptime(partition, "%Y-%m-%d").date()
    except ValueError:
        if ppath is not None:
            from qdata.data_quality._layout import extract_latest_date_from_file
            latest_d = extract_latest_date_from_file(ppath)
    if latest_d is None:
        return
    from qdata.data_quality.freshness import audit_stale_threshold

    lag = (today.date() - latest_d).days
    thresh = audit_stale_threshold(storage_layer=storage_layer, frequency=freq)
    if lag > thresh:
        issues.append(Issue(table, partition, "stale_data", "medium",
                            f"latest date {latest_d} is {lag}d old (> {thresh}d)", fixable=False))


def _check_empty(issues: list[Issue], table: str, partition: str, rows: int) -> None:
    if rows == 0:
        issues.append(Issue(table, partition, "empty_partition", "low",
                            "0 rows", fixable=False))


# ======================================================================
# Partition audit
# ======================================================================

def audit_partition(table: str, meta: Any, partition: str,
                    ppath: Path, today: datetime,
                    is_first: bool, is_latest: bool) -> list[Issue]:
    issues: list[Issue] = []
    if not ppath.exists():
        issues.append(Issue(table, partition, "missing_file", "high", "file not found", fixable=False))
        return issues
    try: pf = pq.ParquetFile(ppath)
    except Exception as exc:
        issues.append(Issue(table, partition, "unreadable", "high", f"cannot read: {exc}", fixable=False))
        return issues

    cols = set(pf.schema_arrow.names)
    rows = pf.metadata.num_rows if pf.metadata else 0
    sd: dict[str, str] = meta.schema

    from qdata.data_quality.value_rules import (
        check_frame_value_sanity,
        check_parquet_physical_health,
        check_primary_key_duplicates,
    )

    _check_empty(issues, table, partition, rows)
    _check_schema(issues, table, partition, cols, sd)
    _check_renames(issues, table, partition, cols, sd)
    _check_date_type(issues, table, partition, pf, sd)
    _check_source(cols, sd, issues, table, partition)
    for ph in check_parquet_physical_health(ppath):
        if ph.code != "unreadable":
            before_val = (
                [f.name for f in pf.schema_arrow if pa.types.is_null(f.type)]
                if ph.code == "arrow_null_type"
                else None
            )
            issues.append(
                Issue(
                    table,
                    partition,
                    ph.code,
                    "high" if ph.severity == "critical" else "medium",
                    ph.detail,
                    fixable=(ph.code in ("non_zstd_compression", "arrow_null_type")),
                    before=before_val,
                )
            )
    if is_latest:
        _check_stale(
            issues,
            table,
            partition,
            meta.frequency,
            today,
            ppath=ppath,
            storage_layer=getattr(meta, "storage_layer", "daily"),
        )
    if (is_first or is_latest) and rows > 0:
        try:
            df = pf.read(columns=None).to_pandas()
            _check_symbol(issues, table, partition, df.head(5000))
            pk_cols = tuple(getattr(meta, "primary_key", ()) or ())
            for dup_issue in check_primary_key_duplicates(table, df, pk_cols):
                issues.append(
                    Issue(table, partition, dup_issue.code, "high", dup_issue.detail, fixable=False)
                )
            for val_issue in check_frame_value_sanity(table, df, allow_empty=True):
                issues.append(
                    Issue(
                        table,
                        partition,
                        val_issue.code,
                        "high" if val_issue.severity == "critical" else "medium",
                        val_issue.detail,
                        fixable=False,
                    )
                )
        except Exception as exc:
            issues.append(
                Issue(table, partition, "read_error", "high", f"failed reading rows: {exc}", fixable=False)
            )
    return issues


# ======================================================================
# Fix partition
# ======================================================================

def fix_partition(issues: list[Issue], table: str, partition: str,
                  ppath: Path, audit_log: list[dict[str, Any]]) -> int:
    if not ppath.exists(): return 0
    try: df = pd.read_parquet(ppath)
    except Exception: return 0
    if df.empty: return 0

    fixes = 0; ts = datetime.now().isoformat()

    # rename
    renames: dict[str, str] = {}
    for i in issues:
        if i.check == "column_rename" and not i.fix_applied and isinstance(i.before, dict):
            renames.update(i.before)
    renames = {k: v for k, v in renames.items() if k in df.columns and v not in df.columns}
    if renames:
        df = df.rename(columns=renames)
        audit_log.append(dict(table=table, partition=partition, fix_type="column_rename",
                              before=list(renames.keys()), after=list(renames.values()),
                              timestamp=ts, path=str(ppath))); fixes += 1

    spec = TABLES.get_or_none(table)
    schema_def = spec.schema if spec is not None else {}

    # symbol (safe on special non-stock codes like 99SAQ2.SH)
    if any(i.check == "symbol_format" and not i.fix_applied for i in issues) and "symbol" in df.columns:
        def _safe_norm(val: Any) -> Any:
            if not isinstance(val, str) or not val.strip():
                return val
            try:
                return _norm_symbol(val)
            except (ValueError, TypeError):
                return val

        df["symbol"] = df["symbol"].map(_safe_norm)
        audit_log.append(dict(table=table, partition=partition, fix_type="symbol_normalize",
                              before="raw", after="normalized", timestamp=ts, path=str(ppath))); fixes += 1

    # date32 (convert ALL schema 'date' columns regardless of timestamp/string/int64)
    if any(i.check == "date_type" and not i.fix_applied for i in issues):
        date_cols = [c for c, t in schema_def.items() if t == "date" and c in df.columns] or [
            c for c in ("date", "trade_date") if c in df.columns
        ]
        date_fixed: list[str] = []
        for c in date_cols:
            parsed = pd.to_datetime(df[c], errors="coerce")
            if parsed.notna().any() or df[c].isna().all():
                df[c] = parsed.dt.date
                date_fixed.append(c)
        if date_fixed:
            fixes += len(date_fixed)
            audit_log.append(dict(table=table, partition=partition, fix_type="date_to_date32",
                                  before=date_fixed, after="date32", timestamp=ts, path=str(ppath)))

    # drop pollution (never drop canonical _source if registered in table schema)
    if any(i.check in ("_source_pollution", "extra_columns") and not i.fix_applied for i in issues):
        drop = [
            c for c in df.columns
            if (c == "_source" and "_source" not in schema_def) or c.endswith(("_new", "_x", "_y"))
        ]
        if drop:
            df = df.drop(columns=drop)
            audit_log.append(dict(table=table, partition=partition, fix_type="drop_pollution",
                                  before=drop, after="[removed]", timestamp=ts, path=str(ppath))); fixes += 1

    # re-compress non-ZSTD shards
    if any(i.check == "non_zstd_compression" and not i.fix_applied for i in issues):
        audit_log.append(dict(table=table, partition=partition, fix_type="recompress_zstd",
                              before="non-zstd", after="zstd", timestamp=ts, path=str(ppath))); fixes += 1

    # add missing cols (typed via schema_def so Parquet never gets Arrow null type)
    sd_fix = spec.schema if spec is not None else {}
    missing = set()
    for i in issues:
        if i.check == "missing_columns" and not i.fix_applied and isinstance(i.before, list):
            missing.update(i.before)
    if missing:
        add = [c for c in sd_fix if c not in df.columns]
        for c in add:
            df[c] = pd.NA
        if add:
            audit_log.append({
                "table": table,
                "partition": partition,
                "fix_type": "add_missing_columns",
                "before": "[missing]",
                "after": add,
                "timestamp": ts,
                "path": str(ppath),
            })
            fixes += 1

    # cast Arrow null-typed columns to concrete schema types
    null_type_cols: list[str] = []
    for i in issues:
        if i.check == "arrow_null_type" and not i.fix_applied and isinstance(i.before, list):
            null_type_cols.extend(c for c in i.before if c in df.columns)
    if null_type_cols:
        audit_log.append({
            "table": table,
            "partition": partition,
            "fix_type": "cast_arrow_null_type",
            "before": sorted(set(null_type_cols)),
            "after": {c: str(_arrow_type_for_col(c, sd_fix)) for c in sorted(set(null_type_cols))},
            "timestamp": ts,
            "path": str(ppath),
        })
        fixes += 1

    if fixes == 0:
        return 0
    tmp = ppath.with_suffix(ppath.suffix + ".tmp." + uuid.uuid4().hex[:8])
    try:
        pa_table = pa.Table.from_pandas(df, preserve_index=False)
        # Ensure zero Arrow null-typed columns survive into Parquet
        if any(pa.types.is_null(f.type) for f in pa_table.schema):
            new_arrays = []
            new_fields = []
            for idx_col, pa_field in enumerate(pa_table.schema):
                if pa.types.is_null(pa_field.type):
                    target_type = _arrow_type_for_col(pa_field.name, sd_fix)
                    new_arrays.append(pa.nulls(pa_table.num_rows, type=target_type))
                    new_fields.append(pa.field(pa_field.name, target_type))
                else:
                    new_arrays.append(pa_table.column(idx_col))
                    new_fields.append(pa_field)
            pa_table = pa.Table.from_arrays(new_arrays, schema=pa.schema(new_fields))
        pq.write_table(pa_table, tmp, compression="zstd")
        os.replace(tmp, ppath)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise

    for i in issues:
        if i.check in (
            "column_rename",
            "symbol_format",
            "_source_pollution",
            "extra_columns",
            "missing_columns",
            "date_type",
            "non_zstd_compression",
            "arrow_null_type",
        ):
            i.fix_applied = True
    return fixes


# ======================================================================
# Top-level
# ======================================================================

DEFAULT_SAMPLE_LIMIT = 50

def _even_sample(total: int, n: int) -> list[int]:
    if n >= total: return list(range(total))
    if n <= 0: return []
    return sorted({round(i * (total - 1) / (n - 1)) for i in range(n)})

def audit_tables(table_names: list[str], *, do_fix: bool = False,
                 sample_limit: int = DEFAULT_SAMPLE_LIMIT,
                 market_root: Path | None = None) -> tuple[list[TableAudit], list[dict[str, Any]]]:
    today = datetime.now(); audit_log: list[dict[str, Any]] = []; audits: list[TableAudit] = []
    store = _get_store(market_root=market_root)
    for tbl in table_names:
        meta = TABLES.get_or_none(tbl)
        if meta is None:
            audits.append(TableAudit(table=tbl, skipped=True, skip_reason="unknown_table")); continue
        audit = TableAudit(table=tbl)
        pv_list = store._partition.list_all_partitions(tbl, meta.storage_layer, meta.partition_by)
        resolved_files: list[tuple[str, Path]] = []
        if pv_list:
            path_to_pvs: dict[Path, list[str]] = {}
            indices = _even_sample(len(pv_list), min(sample_limit, len(pv_list)))
            for pv_idx in indices:
                pv = pv_list[pv_idx]
                files = store._partition.list_partition_files(tbl, meta.storage_layer, meta.partition_by, pv)
                if not files:
                    continue
                pp = Path(files[0])
                path_to_pvs.setdefault(pp, []).append(pv)
            for pp, pvs in path_to_pvs.items():
                # Coarse files hold many dates: use file stem so _check_stale reads actual max date from file.
                label = pp.stem if len(pvs) > 1 else pvs[-1]
                resolved_files.append((label, pp))
        if not resolved_files:
            coarse_files = store._partition.list_coarse_files(tbl, meta.storage_layer)
            if not coarse_files:
                audit.skipped = True; audit.skip_reason = "no_partitions"
                audits.append(audit); continue
            resolved_files = [(pp.stem, pp) for pp in coarse_files]
        audit.partitions_scanned = len(resolved_files)
        latest_idx = len(resolved_files) - 1
        if len(resolved_files) > 1:
            from qdata.data_quality._layout import extract_latest_date_from_file

            best_date = None
            for i_f, (_, pp_f) in enumerate(resolved_files):
                d_f = extract_latest_date_from_file(pp_f)
                if d_f is not None and (best_date is None or d_f >= best_date):
                    best_date = d_f
                    latest_idx = i_f
        for idx, (label, pp) in enumerate(resolved_files):
            is_first = idx == 0; is_latest = idx == latest_idx
            pissues = audit_partition(tbl, meta, label, pp, today, is_first, is_latest)
            audit.issues.extend(pissues)
            if do_fix:
                fixable = [i for i in pissues if i.fixable]
                if fixable:
                    fix_partition(fixable, tbl, label, pp, audit_log)
        audits.append(audit)
    return audits, audit_log

_store: Any = None
_store_dir: Path | None = None
def _get_store(*, market_root: Path | None = None):
    global _store, _store_dir
    import qdata.core.config as qcfg
    if market_root is not None:
        from qdata.core.store.manager import StoreManager
        return StoreManager(Path(market_root), table_registry=TABLES)
    active_dir = Path(qcfg.MARKET_DATA_DIR)
    if _store is not None and _store_dir is None:
        return _store
    if _store is None or _store_dir != active_dir:
        from qdata.core.store.manager import StoreManager
        _store = StoreManager(active_dir, table_registry=TABLES)
        _store_dir = active_dir
    return _store


# ======================================================================
# Reporting
# ======================================================================

def write_report(audits: list[TableAudit], path: Path, *, today_str: str,
                 total_registered: int, did_fix: bool) -> None:
    lines = [
        "# Data Audit Report",
        f"- Date: {today_str}",
        f"- Tables scanned: {len(audits)} / {total_registered}",
        f"- Mode: {'FIX' if did_fix else 'DRY-RUN'}",
        "",
        "## Summary",
        "| Table | Partitions | Issues | Fixed | Status |",
        "|---|---|---|---|---|",
    ]
    for a in audits:
        ni = len(a.issues); nf = sum(1 for i in a.issues if i.fix_applied)
        if a.skipped: lines.append(f"| {a.table} | — | — | — | SKIP ({a.skip_reason}) |")
        else: lines.append(f"| {a.table} | {a.partitions_scanned} | {ni} | {nf} | {a.status} |")
    lines.append(""); lines.append("## Detailed Findings")
    for a in audits:
        if a.skipped or not a.issues: continue
        lines.append(f"### {a.table}")
        lines.append(f"- Partitions scanned: {a.partitions_scanned}")
        by_check: dict[str, list[Issue]] = {}
        for i in a.issues: by_check.setdefault(i.check, []).append(i)
        for ck, ilist in by_check.items():
            s = ilist[0]
            lines.append(f"- **{ck}** ({s.severity}): {len(ilist)} [partition={s.partition}] — {s.detail}")
        lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")


def write_audit_log(audits: list[TableAudit], audit_log: list[dict[str, Any]],
                    log_path: Path, *, dry_run: bool) -> None:
    """把本次 audit 的 issues + fix 记录追加写入 jsonl 日志。"""
    entries: list[dict[str, Any]] = []
    for a in audits:
        for i in a.issues:
            entries.append(dict(table=i.table, partition=i.partition, check=i.check,
                                severity=i.severity, detail=i.detail, fixable=i.fixable,
                                fix_applied=i.fix_applied, dry_run=dry_run,
                                timestamp=datetime.now().isoformat()))
    entries.extend(audit_log)
    with open(log_path, "w", encoding="utf-8") as f:
        for e in entries: f.write(json.dumps(e, ensure_ascii=False, default=str) + "\n")


# ======================================================================
# Weekly gap report
# ======================================================================

def _parse_iso(ts: str) -> "datetime | None":
    """解析 ISO 字符串为 aware datetime；失败或空时返回 None。"""
    if not ts:
        return None
    try:
        d = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d


def _collect_sync_manifests(week_ago: "datetime") -> list[dict[str, Any]]:
    """扫描 TEMP_AUDIT_DIR 下 sync_*.json，返回过去 7 天内的 manifest。"""
    manifests: list[dict[str, Any]] = []
    if not TEMP_AUDIT_DIR.exists():
        return manifests
    if week_ago.tzinfo is None:
        week_ago = week_ago.replace(tzinfo=timezone.utc)
    for p in sorted(TEMP_AUDIT_DIR.glob("sync_*.json")):
        try:
            with open(p, encoding="utf-8") as f:
                data = json.load(f)
            d = _parse_iso(data.get("started_at", ""))
            if d and d >= week_ago:
                manifests.append(data)
        except Exception:
            continue
    return manifests


def _collect_audit_entries(week_ago: "datetime") -> list[dict[str, Any]]:
    """读 audit_log.jsonl，返回过去 7 天内的条目。"""
    entries: list[dict[str, Any]] = []
    log_path = TEMP_AUDIT_DIR / "audit_log.jsonl"
    if not log_path.exists():
        return entries
    if week_ago.tzinfo is None:
        week_ago = week_ago.replace(tzinfo=timezone.utc)
    with open(log_path, encoding="utf-8") as f:
        for line in f:
            try:
                e = json.loads(line)
                d = _parse_iso(e.get("timestamp", ""))
                if d and d >= week_ago:
                    entries.append(e)
            except Exception:
                continue
    return entries


def _compute_missing_sync_dates(
    manifests: list[dict[str, Any]],
    week_ago: "datetime",
    today: "datetime",
) -> tuple[list[str], list[str]]:
    """返回 (missing_daily, missing_event)：最近 7 个 weekday 中应有但缺 manifest 的日期。"""
    expected_plans: dict[str, set[str]] = {"daily": set(), "event": set()}
    for m in manifests:
        plan = m.get("plan")
        started = m.get("started_at", "")[:10]
        if plan in expected_plans and started:
            expected_plans[plan].add(started)
    weekdays_7d: set[str] = set()
    cur = week_ago
    while cur <= today:
        if cur.weekday() < 5:  # Mon-Fri
            weekdays_7d.add(cur.strftime("%Y-%m-%d"))
        cur = cur + timedelta(days=1)
    missing_daily = sorted(weekdays_7d - expected_plans["daily"])
    missing_event = sorted(weekdays_7d - expected_plans["event"])
    return missing_daily, missing_event


def _extract_sample_error(stages: Any) -> str:
    """从 stages 字典中提取第一条 fail 的 sample error。"""
    if not isinstance(stages, dict):
        return ""
    for s in stages.values():
        if not isinstance(s, dict):
            continue
        fails_in_stage = s.get("fail", [])
        if not fails_in_stage:
            continue
        fe = fails_in_stage[0]
        if isinstance(fe, dict):
            return fe.get("error", "")[:80]
        return str(fe)[:80]
    return ""


def _format_weekly_report(
    today_str: str,
    week_ago_str: str,
    manifests: list[dict[str, Any]],
    audit_entries: list[dict[str, Any]],
    by_plan: dict[str, list[dict[str, Any]]],
    by_check: dict[str, list[dict[str, Any]]],
    missing_daily: list[str],
    missing_event: list[str],
) -> list[str]:
    """构造 weekly gap report 的全部行。"""
    lines = [
        "# Weekly Data Gap Report",
        f"- Generated: {today_str}",
        f"- Window: last 7 days (since {week_ago_str})",
        f"- Sync manifests in window: {len(manifests)}",
        f"- Audit entries in window: {len(audit_entries)}",
        "",
        "## Sync Summary by Plan",
        "| Plan | Runs | Fail | Total OK | Total Fail | Avg Duration (s) |",
        "|---|---|---|---|---|---|",
    ]
    for plan, items in sorted(by_plan.items()):
        runs = len(items)
        fails = sum(1 for m in items if m.get("exit_code", 0) != 0)
        ok_sum = sum(m.get("ok", 0) for m in items)
        fail_sum = sum(m.get("fail", 0) for m in items)
        durs = [m.get("duration_sec", 0) for m in items]
        avg_dur = sum(durs) / len(durs) if durs else 0
        lines.append(
            f"| {plan} | {runs} | {fails} | {ok_sum} | {fail_sum} | {avg_dur:.1f} |"
        )
    lines.append("")

    if missing_daily or missing_event:
        lines.append("## Missing Sync Dates (weekdays expected)")
        if missing_daily:
            lines.append(f"- daily: {', '.join(missing_daily) if missing_daily else '—'}")
        if missing_event:
            lines.append(f"- event: {', '.join(missing_event) if missing_event else '—'}")
        lines.append("")

    failed_runs = [m for m in manifests if m.get("exit_code", 0) != 0]
    if failed_runs:
        lines.append("## Failed Sync Runs")
        lines.append("| Run ID | Plan | Started | OK | Fail | Sample Error |")
        lines.append("|---|---|---|---|---|---|")
        for m in failed_runs[:20]:
            sample_err = _extract_sample_error(m.get("stages", {}))
            lines.append(
                f"| {m.get('run_id', '')} | {m.get('plan', '')} | "
                f"{m.get('started_at', '')[:19]} | {m.get('ok', 0)} | "
                f"{m.get('fail', 0)} | {sample_err} |"
            )
        lines.append("")

    if audit_entries:
        lines.append("## Audit Issue Distribution (by check)")
        lines.append("| Check | Severity | Count | Sample Detail |")
        lines.append("|---|---|---|---|")
        for ck, items in sorted(by_check.items()):
            sev = items[0].get("severity", "")
            sample = items[0].get("detail", "")[:60]
            lines.append(f"| {ck} | {sev} | {len(items)} | {sample} |")
        lines.append("")
    return lines


@dataclass
class WeeklyGapReport:
    lines: list[str]
    today_str: str
    monday_str: str
    manifests_count: int
    audit_entries_count: int
    failed_runs: int
    missing_daily: list[str]
    missing_event: list[str]
    has_gap: bool


def build_weekly_gap_report(now: datetime | None = None) -> WeeklyGapReport:
    """聚合最近 7 天 sync manifest + audit_log，生成 weekly gap report。"""
    today = now or datetime.now()
    today_str = today.strftime("%Y-%m-%d")
    week_ago = today - timedelta(days=7)

    manifests = _collect_sync_manifests(week_ago)
    audit_entries = _collect_audit_entries(week_ago)

    by_plan: dict[str, list[dict[str, Any]]] = {}
    for m in manifests:
        by_plan.setdefault(m.get("plan", "unknown"), []).append(m)

    missing_daily, missing_event = _compute_missing_sync_dates(manifests, week_ago, today)

    by_check: dict[str, list[dict[str, Any]]] = {}
    for e in audit_entries:
        by_check.setdefault(e.get("check", "unknown"), []).append(e)

    monday_str = (today - timedelta(days=today.weekday())).strftime("%Y-%m-%d")

    lines = _format_weekly_report(
        today_str=today_str,
        week_ago_str=week_ago.strftime("%Y-%m-%d"),
        manifests=manifests,
        audit_entries=audit_entries,
        by_plan=by_plan,
        by_check=by_check,
        missing_daily=missing_daily,
        missing_event=missing_event,
    )

    failed_runs = sum(1 for m in manifests if m.get("exit_code", 0) != 0)
    has_gap = bool(missing_daily or missing_event or failed_runs)

    return WeeklyGapReport(
        lines=lines,
        today_str=today_str,
        monday_str=monday_str,
        manifests_count=len(manifests),
        audit_entries_count=len(audit_entries),
        failed_runs=failed_runs,
        missing_daily=missing_daily,
        missing_event=missing_event,
        has_gap=has_gap,
    )
