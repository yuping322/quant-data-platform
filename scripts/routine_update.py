#!/usr/bin/env python3
"""Routine scheduled data-lake updater for qdata (Tushare Pro + Doctor Gate + Manifest).

Works identically across:
- GitHub Actions (`.github/workflows/routine-data-update.yml`, hosted or self-hosted)
- Google Colab (`Quant_Runner_Hub.ipynb`)
- Local cron / systemd timer

Typical usage:
    python scripts/routine_update.py --mode daily
    python scripts/routine_update.py --mode weekly --days 5
    python scripts/routine_update.py --mode daily --date 2026-12-22
    python scripts/routine_update.py --skip-fetch  # doctor gate + manifest refresh only
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

logger = logging.getLogger("qdata.routine_update")
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _default_market_data_dir() -> Path:
    env_dir = os.environ.get("QDATA_MARKET_DATA_DIR") or os.environ.get(
        "ANALYSIS_V2_MARKET_DATA_DIR"
    )
    if env_dir:
        return Path(env_dir).expanduser().resolve()
    from qdata.core.config import MARKET_DATA_DIR

    return Path(MARKET_DATA_DIR).expanduser().resolve()


def _configure_env(market_data_dir: Path, source: str) -> None:
    os.environ["QDATA_MARKET_DATA_DIR"] = str(market_data_dir)
    os.environ["ANALYSIS_V2_MARKET_DATA_DIR"] = str(market_data_dir)
    # Bridge bare TUSHARE_TOKEN -> QDATA_TUSHARE_TOKEN & ANALYSIS_TUSHARE_TOKEN
    # because qdata.core.config.get_env() and TushareDataSource read prefixed names.
    bare_token = os.environ.get("TUSHARE_TOKEN", "").strip()
    if bare_token:
        os.environ.setdefault("QDATA_TUSHARE_TOKEN", bare_token)
        os.environ.setdefault("ANALYSIS_TUSHARE_TOKEN", bare_token)
    if source:
        os.environ["QDATA_DEFAULT_DATA_SOURCE"] = source
        # Restrict AutoDataSource to the pinned source so overseas runners never
        # stall on overseas-blocked scrapers (e.g. eastmoney / akshare).
        os.environ.setdefault("QDATA_ALLOWED_SOURCES", source)


def _post_close_shanghai_date(now_utc: datetime | None = None) -> str | None:
    """Return YYYY-MM-DD in Asia/Shanghai if it is a weekday at/after 16:00 CST."""
    now = now_utc or datetime.now(timezone.utc)
    now_sh = now.astimezone(_SHANGHAI_TZ)
    if now_sh.weekday() < 5 and now_sh.hour >= 16:
        return now_sh.strftime("%Y-%m-%d")
    return None


def _table_key_from_path(market_data_dir: Path, parquet_file: Path) -> str:
    rel = parquet_file.relative_to(market_data_dir)
    parts = rel.parts
    if len(parts) >= 3:
        # e.g. daily/stock_daily/2026.parquet -> daily/stock_daily
        return f"{parts[0]}/{parts[1]}"
    if len(parts) == 2:
        # e.g. meta/stock_list.parquet -> meta/stock_list
        return f"{parts[0]}/{parquet_file.stem}"
    return parquet_file.stem


def scan_lake_stats(market_data_dir: Path) -> dict[str, Any]:
    """Metadata-only scan of all Parquet files under market_data_dir."""
    tables: set[str] = set()
    total_files = 0
    total_rows = 0
    max_shard_bytes = 0

    if not market_data_dir.exists():
        return {
            "total_tables": 0,
            "total_files": 0,
            "total_rows": 0,
            "max_shard_mb": 0.0,
        }

    for p in sorted(market_data_dir.rglob("*.parquet")):
        if any(
            part.startswith(".") or part.startswith("_")
            for part in p.relative_to(market_data_dir).parts
        ):
            continue
        total_files += 1
        tables.add(_table_key_from_path(market_data_dir, p))
        size_bytes = p.stat().st_size
        if size_bytes > max_shard_bytes:
            max_shard_bytes = size_bytes
        try:
            meta = pq.read_metadata(p)
            total_rows += int(meta.num_rows)
        except Exception as exc:
            logger.warning("Failed to read parquet metadata for %s: %s", p, exc)

    return {
        "total_tables": len(tables),
        "total_files": total_files,
        "total_rows": total_rows,
        "max_shard_mb": round(max_shard_bytes / (1024 * 1024), 2),
    }


def refresh_manifest(
    market_data_dir: Path,
    manifest_path: Path,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Update manifest.json atomically while preserving existing metadata keys."""
    stats = scan_lake_stats(market_data_dir)
    now_utc = datetime.now(timezone.utc).isoformat()

    existing: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
            if not isinstance(existing, dict):
                existing = {}
        except Exception as exc:
            logger.warning(
                "Existing manifest %s unreadable (%s); recreating", manifest_path, exc
            )

    updated = dict(existing)
    updated.update(stats)
    updated["updated_at_utc"] = now_utc
    if isinstance(updated.get("summary"), dict):
        updated["summary"] = {**updated["summary"], **stats}
    if "generated_at" in updated:
        updated["generated_at"] = now_utc

    if not dry_run:
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(manifest_path.parent),
            prefix=".manifest_",
            suffix=".tmp",
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(updated, fh, ensure_ascii=False, indent=2)
                fh.write("\n")
            os.replace(tmp_name, manifest_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    return {
        "manifest_path": str(manifest_path),
        "dry_run": dry_run,
        **stats,
        "updated_at_utc": now_utc,
    }


def run_fetch(
    *,
    market_data_dir: Path,
    mode: str,
    date: str | None,
    days: int,
    tables: list[str] | None,
    force: bool,
    dry_run: bool,
) -> dict[str, Any]:
    """Execute incremental fetch / gap-fill via qdata DataFetcher."""
    if dry_run:
        return {
            "status": "dry_run",
            "mode": mode,
            "date": date,
            "post_close_today_cst": _post_close_shanghai_date(),
            "days": days,
            "tables": tables,
        }

    if os.environ.get("QDATA_FULLA_SESSIONS") == "1":
        try:
            from fulla_sessions import update
        except ImportError:
            from scripts.fulla_sessions import update

        if tables or force:
            raise ValueError("FullA scheduled runs only append missing sessions")
        try:
            return update(market_data_dir, mode, date, days)
        except Exception as exc:
            logger.exception("FullA batch failed. No publication permitted.")
            return {"mode": mode, "ok": False, "error": str(exc)[:300]}

    from qdata.data.router import AutoDataSource
    from qdata.data_download.fetcher import DataFetcher

    # Explicitly pass base_dir so import-time DEFAULT_BASE_DIR cannot override it.
    fetcher = DataFetcher(base_dir=str(market_data_dir))
    result: dict[str, Any] = {"mode": mode, "ok": True}
    try:
        if date:
            ok = bool(
                fetcher.fetch_daily(date, symbols=None, force=force, tables=tables)
            )
            result["fetch_daily"] = {"date": date, "ok": ok}
            result["ok"] = ok
        elif mode == "daily":
            ok = bool(fetcher.auto_update(symbols=None, force=force, tables=tables))
            result["auto_update"] = {"ok": ok}
            # auto_update() caps at `yesterday`; after 16:00 Asia/Shanghai on a
            # weekday, also fetch today's post-close bar on the same evening.
            today_cst = _post_close_shanghai_date()
            if today_cst:
                ok_today = bool(
                    fetcher.fetch_daily(
                        today_cst, symbols=None, force=force, tables=tables
                    )
                )
                result["fetch_today_post_close"] = {"date": today_cst, "ok": ok_today}
                ok = ok and ok_today
            result["ok"] = ok
        elif mode == "weekly":
            ok = bool(fetcher.auto_update(symbols=None, force=force, tables=tables))
            verify_res = fetcher.verify_completeness(tables=tables, days=days)
            missing_total = sum(
                int(r.get("missing_count", 0)) for r in (verify_res or [])
            )
            fill_report: dict[str, Any] = {}
            if missing_total > 0:
                fill_report = fetcher.fill_gaps(dates=None, tables=tables) or {}
            result["auto_update"] = {"ok": ok}
            result["verify_missing_total"] = missing_total
            result["fill_gaps"] = fill_report
            result["ok"] = ok
        elif mode == "monthly":
            ok = bool(fetcher.auto_update(symbols=None, force=force, tables=tables))
            fetcher.clean(dry_run=False)
            result["auto_update"] = {"ok": ok}
            result["cleaned"] = True
            result["ok"] = ok
        else:
            raise ValueError(f"Unsupported mode: {mode}")
    finally:
        AutoDataSource._shutdown_call_pool()

    return result


def run_doctor_gate(
    market_data_dir: Path,
    *,
    max_lag_hours: int = 48,
    fail_on_warning: bool = False,
) -> dict[str, Any]:
    """Run qdata.data_quality.doctor.collect_report() as a post-update quality gate."""
    os.environ["QDATA_MARKET_DATA_DIR"] = str(market_data_dir)
    os.environ["ANALYSIS_V2_MARKET_DATA_DIR"] = str(market_data_dir)

    from qdata.data_quality.doctor import collect_report

    report = collect_report(max_lag_hours=max_lag_hours)
    data = report.to_dict() if hasattr(report, "to_dict") else dict(report)

    critical = 0
    warning = 0
    parse_errors = 0
    checks = data.get("checks", {})
    if isinstance(checks, dict):
        for check_val in checks.values():
            if isinstance(check_val, dict):
                critical += int(check_val.get("critical", 0) or 0)
                warning += int(check_val.get("warning", 0) or 0)
                if check_val.get("parse_error"):
                    parse_errors += 1

    passed = (critical == 0 and parse_errors == 0) and (
        not fail_on_warning or warning == 0
    )
    return {
        "passed": passed,
        "verdict": data.get("verdict", "unknown"),
        "critical": critical,
        "warning": warning,
        "parse_errors": parse_errors,
        "checks": checks,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Routine scheduled update for qdata market data lake."
    )
    parser.add_argument(
        "--mode",
        choices=("daily", "weekly", "monthly"),
        default="daily",
        help="Update cadence mode (default: daily).",
    )
    parser.add_argument(
        "--market-data-dir",
        type=Path,
        default=None,
        help="Path to market_data directory (default: QDATA_MARKET_DATA_DIR).",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help="Path to manifest.json (default: <market-data-dir>/../manifest.json).",
    )
    parser.add_argument(
        "--source",
        default="tushare",
        help="Default data source to pin (default: tushare).",
    )
    parser.add_argument("--date", default=None, help="Specific date YYYY-MM-DD.")
    parser.add_argument(
        "--days",
        type=int,
        default=5,
        help="Lookback trading days for weekly completeness check (default: 5).",
    )
    parser.add_argument(
        "--table",
        action="append",
        dest="tables",
        default=None,
        help="Restrict to specific table(s); repeatable.",
    )
    parser.add_argument("--force", action="store_true", help="Force refresh.")
    parser.add_argument(
        "--skip-fetch",
        action="store_true",
        help="Skip upstream fetch; run doctor gate and manifest refresh only.",
    )
    parser.add_argument(
        "--skip-doctor",
        action="store_true",
        help="Skip post-update doctor quality gate.",
    )
    parser.add_argument(
        "--max-lag-hours",
        type=int,
        default=48,
        help="Doctor freshness max lag hours (default: 48).",
    )
    parser.add_argument(
        "--fail-on-warning",
        action="store_true",
        help="Fail the gate if doctor reports any warnings.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview without fetching or modifying manifest.json.",
    )
    parser.add_argument(
        "--report-json",
        type=Path,
        default=None,
        help="Optional path to write structured JSON run summary.",
    )
    parser.add_argument("--verbose", action="store_true", help="Verbose logging.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    started = time.time()
    market_data_dir = (
        args.market_data_dir.expanduser().resolve()
        if args.market_data_dir
        else _default_market_data_dir()
    )
    manifest_path = (
        args.manifest.expanduser().resolve()
        if args.manifest
        else market_data_dir.parent / "manifest.json"
    )

    _configure_env(market_data_dir, args.source)

    summary: dict[str, Any] = {
        "mode": args.mode,
        "source": args.source,
        "market_data_dir": str(market_data_dir),
        "manifest_path": str(manifest_path),
        "dry_run": args.dry_run,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    exit_code = 0

    if not args.skip_fetch:
        logger.info(
            "Step 1/3: Fetching upstream data (mode=%s, source=%s)",
            args.mode,
            args.source,
        )
        fetch_res = run_fetch(
            market_data_dir=market_data_dir,
            mode=args.mode,
            date=args.date,
            days=args.days,
            tables=args.tables,
            force=args.force,
            dry_run=args.dry_run,
        )
        summary["fetch"] = fetch_res
        if not args.dry_run and not fetch_res.get("ok", False):
            logger.error("Fetch step reported failure")
            exit_code = 1
    else:
        summary["fetch"] = {"status": "skipped"}

    if not args.skip_doctor:
        logger.info("Step 2/3: Running post-update doctor gate")
        doctor_res = run_doctor_gate(
            market_data_dir,
            max_lag_hours=args.max_lag_hours,
            fail_on_warning=args.fail_on_warning,
        )
        summary["doctor"] = doctor_res
        if not doctor_res["passed"]:
            logger.error("Doctor quality gate failed: %s", doctor_res)
            exit_code = 2
    else:
        summary["doctor"] = {"status": "skipped"}

    logger.info("Step 3/3: Refreshing manifest.json")
    summary["manifest"] = refresh_manifest(
        market_data_dir,
        manifest_path,
        dry_run=args.dry_run,
    )
    summary["elapsed_sec"] = round(time.time() - started, 2)
    summary["exit_code"] = exit_code

    rendered = json.dumps(summary, ensure_ascii=False, indent=2)
    print(rendered)

    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(rendered + "\n", encoding="utf-8")

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
