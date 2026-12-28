#!/usr/bin/env python3
"""Unified v2 routine data-lake updater for qdata.

Pure v2 pipeline (zero legacy DataFetcher / router / doctor dependencies):
  1. Auto-bootstrap from an existing ``market_data/`` tree if no snapshot exists yet.
  2. Incremental ingestion via ``IngestionService`` + native ``TushareProvider`` (coarse
     yearly partitions by default to avoid small-file explosion on Google Drive / rclone).
  3. Read-path quality & freshness gate via ``open_client(root)`` (manifest-first safe).
  4. Backward-compatible incremental ``market_data/`` projection + atomic ``manifest.json``.

Typical usage:
    python scripts/routine_update.py --root ./Shared_Quant_Market_Data_FullA --mode daily
    python scripts/routine_update.py --root ./Shared_Quant_Market_Data_FullA --mode weekly --days 5
    python scripts/routine_update.py --root ./Shared_Quant_Market_Data_FullA --date 2026-12-22
    python scripts/routine_update.py --root ./Shared_Quant_Market_Data_FullA --skip-fetch
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

from qdata.storage._io import write_text_atomic

logger = logging.getLogger("qdata.routine_update")
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

DAILY_DATASETS: tuple[str, ...] = (
    "stock_daily",
    "stock_valuation",
    "adj_factor",
    "stk_limit_price",
    "money_flow",
    "index_daily",
    "etf_hist",
    "margin_trading",
    "dragon_tiger",
    "block_trade",
    "north_money",
)

WEEKLY_EXTRA_DATASETS: tuple[str, ...] = (
    "financial_income",
    "financial_balance",
    "financial_cashflow",
    "fina_indicator",
)


def _post_close_shanghai_date(now_utc: datetime | None = None) -> str | None:
    """Return YYYY-MM-DD in Asia/Shanghai if it is a weekday at/after 16:00 CST."""
    now = now_utc or datetime.now(timezone.utc)
    now_sh = now.astimezone(_SHANGHAI_TZ)
    if now_sh.weekday() < 5 and now_sh.hour >= 16:
        return now_sh.strftime("%Y-%m-%d")
    return None


def _default_root_and_market_data(
    root_arg: Path | None, market_data_arg: Path | None
) -> tuple[Path, Path]:
    if root_arg is not None:
        root = root_arg.expanduser().resolve()
        md = market_data_arg.expanduser().resolve() if market_data_arg else (root / "market_data")
        return root, md
    if market_data_arg is not None:
        md = market_data_arg.expanduser().resolve()
        return md.parent, md
    env_root = os.environ.get("QDATA_ROOT", "").strip()
    if env_root:
        root = Path(env_root).expanduser().resolve()
        return root, root / "market_data"
    env_md = os.environ.get("QDATA_MARKET_DATA_DIR", "").strip()
    if env_md:
        md = Path(env_md).expanduser().resolve()
        return md.parent, md
    root = Path("./data").resolve()
    return root, root / "market_data"


def _resolve_date_window(
    *,
    mode: str,
    explicit_date: str | None,
    days: int,
    now_utc: datetime | None = None,
) -> tuple[str, str]:
    if explicit_date:
        return explicit_date, explicit_date
    now = now_utc or datetime.now(timezone.utc)
    now_sh = now.astimezone(_SHANGHAI_TZ)
    today_post = _post_close_shanghai_date(now)
    end_dt = (
        datetime.strptime(today_post, "%Y-%m-%d").date()
        if today_post
        else (now_sh.date() - timedelta(days=1))
    )
    if mode == "daily":
        lookback = max(days, 3)
    elif mode == "weekly":
        lookback = max(days, 10)
    else:
        lookback = max(days, 31)
    start_dt = end_dt - timedelta(days=lookback)
    return start_dt.strftime("%Y-%m-%d"), end_dt.strftime("%Y-%m-%d")


def _table_key_from_path(market_data_dir: Path, parquet_file: Path) -> str:
    rel = parquet_file.relative_to(market_data_dir)
    parts = rel.parts
    if len(parts) >= 3:
        return f"{parts[0]}/{parts[1]}"
    if len(parts) == 2:
        return f"{parts[0]}/{parquet_file.stem}"
    return parquet_file.stem


def scan_lake_stats(market_data_dir: Path) -> dict[str, Any]:
    """Metadata-only scan of all Parquet files under ``market_data_dir``."""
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
    snapshot_id: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Update ``manifest.json`` atomically while preserving existing metadata keys."""
    stats = scan_lake_stats(market_data_dir)
    now_utc = datetime.now(timezone.utc).isoformat()

    existing: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing = loaded
        except Exception as exc:
            logger.warning("Existing manifest %s unreadable (%s); recreating", manifest_path, exc)

    updated = dict(existing)
    updated.update(stats)
    updated["updated_at_utc"] = now_utc
    if snapshot_id:
        updated["v1_snapshot_id"] = snapshot_id
        updated["v2_snapshot_id"] = snapshot_id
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
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, manifest_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    return {
        "manifest_path": str(manifest_path),
        "dry_run": dry_run,
        "v1_snapshot_id": snapshot_id,
        "v2_snapshot_id": snapshot_id,
        **stats,
        "updated_at_utc": now_utc,
    }


def _maybe_bootstrap(
    root: Path,
    market_data_dir: Path,
    *,
    granularity: Literal["day", "month", "year"],
    skip_bootstrap: bool,
    dry_run: bool,
) -> dict[str, Any]:
    from qdata.catalog import Catalog
    from qdata.migration import migrate_legacy

    if skip_bootstrap or dry_run:
        return {"status": "skipped"}
    catalog = Catalog(root, read_only=True)
    if catalog.current_snapshot() is not None:
        return {"status": "already_initialized", "snapshot_id": catalog.current_snapshot()}
    if not market_data_dir.is_dir() or not any(market_data_dir.rglob("*.parquet")):
        return {"status": "no_legacy_data"}
    report = migrate_legacy(
        market_data_dir,
        root,
        granularity=granularity,
        incremental=True,
        run_id="routine-bootstrap",
    )
    return {"status": "bootstrapped", **report.summary()}


def run_ingestion(
    *,
    root: Path,
    mode: str,
    source: str,
    date: str | None,
    days: int,
    tables: list[str] | None,
    granularity: Literal["day", "month", "year"],
    dry_run: bool,
    pro_api: Any | None = None,
) -> dict[str, Any]:
    """Run incremental v2 ingestion using native providers."""
    from qdata.ingestion import IngestionService, IngestionStatus
    from qdata.providers import (
        ProviderRegistry,
        default_bindings,
        register_free_providers,
        register_tushare_provider,
    )

    if tables:
        datasets = list(tables)
    elif mode == "daily":
        datasets = list(DAILY_DATASETS)
    else:
        datasets = [*DAILY_DATASETS, *WEEKLY_EXTRA_DATASETS]

    start, end = _resolve_date_window(mode=mode, explicit_date=date, days=days)
    if dry_run:
        return {
            "status": "dry_run",
            "mode": mode,
            "start": start,
            "end": end,
            "granularity": granularity,
            "datasets": datasets,
            "post_close_today_cst": _post_close_shanghai_date(),
        }

    registry = ProviderRegistry()
    if source in ("tushare", "all"):
        register_tushare_provider(registry, pro_api=pro_api)
    if source in ("free", "all"):
        register_free_providers(registry)

    service = IngestionService(root, providers=registry)
    service.register_contracts()
    service.register_bindings(default_bindings())

    # Keep trading_calendar current when running with Tushare
    if source in ("tushare", "all") and "trading_calendar" not in datasets:
        cal_day = end
        cal_plan = service.plan(["trading_calendar"], start=cal_day, end=cal_day, mode="incremental")
        if cal_plan.tasks:
            service.run(cal_plan)

    plan = service.plan(
        datasets,
        start=start,
        end=end,
        mode="incremental",
        partition_granularity=granularity,
    )
    receipt = service.run(plan, publish=True, dry_run=False)
    ok = receipt.status in (IngestionStatus.SUCCEEDED, IngestionStatus.PLANNED)
    return {
        "ok": ok,
        "mode": mode,
        "start": start,
        "end": end,
        "granularity": granularity,
        **receipt.summary(),
    }


def run_quality_gate(
    root: Path,
    *,
    max_lag_hours: int = 96,
) -> dict[str, Any]:
    """Verify the published snapshot is readable via the pure manifest-first read path."""
    from qdata.api import DataQuery, open_client
    from qdata.catalog import Catalog

    catalog = Catalog(root, read_only=True)
    sid = catalog.current_snapshot()
    if not sid:
        return {"passed": True, "snapshot_id": None, "reason": "no_snapshot_yet"}

    client = open_client(root, snapshot=sid)
    datasets = catalog.snapshot_datasets(sid)
    latest_date: str | None = None
    lag_hours: float | None = None
    if "stock_daily" in datasets:
        res = client.query(DataQuery("stock_daily", columns=("date",)))
        if not res.data.empty and "date" in res.data.columns:
            latest_ts = max(str(v)[:10] for v in res.data["date"].dropna().unique())
            latest_date = latest_ts
            latest_dt = datetime.strptime(latest_ts, "%Y-%m-%d").replace(tzinfo=_SHANGHAI_TZ)
            lag_hours = round((datetime.now(_SHANGHAI_TZ) - latest_dt).total_seconds() / 3600.0, 1)

    fresh = lag_hours is None or lag_hours <= max_lag_hours
    return {
        "passed": fresh,
        "snapshot_id": sid,
        "datasets": len(datasets),
        "stock_daily_latest": latest_date,
        "lag_hours": lag_hours,
        "max_lag_hours": max_lag_hours,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Routine v2 updater for qdata canonical lake.")
    parser.add_argument("--root", type=Path, default=None, help="qdata platform root directory.")
    parser.add_argument(
        "--market-data-dir",
        type=Path,
        default=None,
        help="Optional backward-compat market_data directory (defaults to <root>/market_data).",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help="Path to manifest.json (defaults to <root>/manifest.json).",
    )
    parser.add_argument(
        "--mode",
        choices=("daily", "weekly", "monthly"),
        default="daily",
        help="Update cadence mode (default: daily).",
    )
    parser.add_argument(
        "--source",
        choices=("tushare", "free", "all"),
        default="tushare",
        help="Provider source(s) to register (default: tushare).",
    )
    parser.add_argument(
        "--granularity",
        choices=("year", "month", "day"),
        default="year",
        help="Canonical partition granularity (default: year for cloud-sync friendliness).",
    )
    parser.add_argument("--date", default=None, help="Specific trading date YYYY-MM-DD.")
    parser.add_argument("--days", type=int, default=5, help="Lookback calendar days (default: 5).")
    parser.add_argument(
        "--table",
        action="append",
        dest="tables",
        default=None,
        help="Restrict to specific dataset(s); repeatable.",
    )
    parser.add_argument("--skip-bootstrap", action="store_true", help="Skip auto-migration bootstrap.")
    parser.add_argument("--skip-fetch", action="store_true", help="Skip upstream ingestion.")
    parser.add_argument("--skip-doctor", action="store_true", help="Skip post-update quality gate.")
    parser.add_argument(
        "--skip-export-legacy",
        action="store_true",
        help="Skip incremental market_data/ compatibility export.",
    )
    parser.add_argument(
        "--max-lag-hours",
        type=int,
        default=96,
        help="Freshness gate max lag hours (default: 96).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Preview without mutating disk.")
    parser.add_argument("--report-json", type=Path, default=None, help="Write JSON run summary.")
    parser.add_argument("--verbose", action="store_true", help="Verbose logging.")
    return parser


def main(argv: list[str] | None = None, *, pro_api: Any | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    started = time.time()
    root, market_data_dir = _default_root_and_market_data(args.root, args.market_data_dir)
    manifest_path = (
        args.manifest.expanduser().resolve() if args.manifest else (root / "manifest.json")
    )

    summary: dict[str, Any] = {
        "mode": args.mode,
        "source": args.source,
        "granularity": args.granularity,
        "root": str(root),
        "market_data_dir": str(market_data_dir),
        "manifest_path": str(manifest_path),
        "dry_run": args.dry_run,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    exit_code = 0

    logger.info("Step 1/4: Checking v2 snapshot bootstrap")
    summary["bootstrap"] = _maybe_bootstrap(
        root,
        market_data_dir,
        granularity=args.granularity,
        skip_bootstrap=args.skip_bootstrap,
        dry_run=args.dry_run,
    )

    if not args.skip_fetch:
        logger.info("Step 2/4: Running v2 ingestion (mode=%s, source=%s)", args.mode, args.source)
        fetch_res = run_ingestion(
            root=root,
            mode=args.mode,
            source=args.source,
            date=args.date,
            days=args.days,
            tables=args.tables,
            granularity=args.granularity,
            dry_run=args.dry_run,
            pro_api=pro_api,
        )
        summary["fetch"] = fetch_res
        if not args.dry_run and not fetch_res.get("ok", False):
            logger.error("Ingestion reported non-succeeded status: %s", fetch_res.get("status"))
            exit_code = 1
    else:
        summary["fetch"] = {"status": "skipped"}

    snapshot_id: str | None = None
    if not args.skip_doctor:
        logger.info("Step 3/4: Running read-path quality & freshness gate")
        gate_res = run_quality_gate(root, max_lag_hours=args.max_lag_hours)
        summary["gate"] = gate_res
        snapshot_id = gate_res.get("snapshot_id")
        if not gate_res.get("passed", False):
            logger.error("Quality gate failed: %s", gate_res)
            exit_code = 2
    else:
        from qdata.catalog import Catalog

        snapshot_id = Catalog(root, read_only=True).current_snapshot()
        summary["gate"] = {"status": "skipped", "snapshot_id": snapshot_id}

    if not args.skip_export_legacy and not args.dry_run and snapshot_id:
        from qdata.migration import export_legacy_view

        logger.info("Step 4/4: Projecting incremental market_data/ compatibility view")
        export_res = export_legacy_view(root, market_data_dir, snapshot_id=snapshot_id, incremental=True)
        summary["export_legacy"] = export_res.summary()
    else:
        summary["export_legacy"] = {"status": "skipped"}

    summary["manifest"] = refresh_manifest(
        market_data_dir,
        manifest_path,
        snapshot_id=snapshot_id,
        dry_run=args.dry_run,
    )
    summary["snapshot_id"] = snapshot_id
    summary["elapsed_sec"] = round(time.time() - started, 2)
    summary["exit_code"] = exit_code

    rendered = json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False)
    print(rendered)

    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        write_text_atomic(args.report_json, rendered + "\n")

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
