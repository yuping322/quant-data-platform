#!/usr/bin/env python3
"""Thin CLI wrapper for qdata staging/snapshots daily snapshot collector.

Delegates all fetching, PIT metadata injection, atomic writes, and manifest
updates to ``qdata.providers.akshare_staging``.
"""

from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from qdata.providers.akshare_staging import (
    SH_TZ,
    build_default_tasks,
    is_trading_day,
    run_task,
    select_tasks,
    update_staging_manifest,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="qdata staging/snapshots daily collector")
    parser.add_argument(
        "--profile",
        default="post_close",
        choices=["call_auction", "intraday", "post_close", "all"],
        help="Capture profile window (default: post_close)",
    )
    parser.add_argument(
        "--tier",
        default="core",
        choices=["core", "cn_only", "all"],
        help="Task tier: core (live-verified reliable) or all (default: core)",
    )
    parser.add_argument(
        "--tasks",
        nargs="+",
        default=None,
        help="Optional explicit list of task names to run",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path("./Shared_Quant_Market_Data_FullA"),
        help="Local root of Shared_Quant_Market_Data_FullA",
    )
    parser.add_argument(
        "--date",
        default=datetime.now(SH_TZ).strftime("%Y-%m-%d"),
        help="Trade date YYYY-MM-DD (default: today in Asia/Shanghai)",
    )
    parser.add_argument("--force", action="store_true", help="Overwrite existing date partition")
    parser.add_argument("--dry-run", action="store_true", help="Print selected tasks without fetching")
    parser.add_argument("--list-tasks", action="store_true", help="List registered snapshot tasks")
    parser.add_argument("--sleep-min", type=float, default=0.5, help="Min inter-task sleep seconds")
    parser.add_argument("--sleep-max", type=float, default=1.2, help="Max inter-task sleep seconds")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    all_tasks = build_default_tasks()
    if args.list_tasks:
        for t in all_tasks:
            print(
                f"{t.name:22s} profile={t.profile:12s} tier={t.tier:7s} "
                f"func={t.source_func:38s} | {t.description}"
            )
        return 0

    selected = select_tasks(
        all_tasks,
        profile=args.profile,
        tier=args.tier,
        task_names=args.tasks,
    )
    if args.dry_run:
        print(
            f"[DRY-RUN] date={args.date} profile={args.profile} "
            f"tier={args.tier} tasks={[t.name for t in selected]}"
        )
        return 0

    if not is_trading_day(args.date, args.root):
        print(f"[SKIP] {args.date} is not an A-share trading day.")
        return 0

    snap_root = args.root / "staging" / "snapshots"
    log_file = snap_root / "_logs" / f"{args.date}.jsonl"
    log_file.parent.mkdir(parents=True, exist_ok=True)

    results: list[dict[str, Any]] = []
    for idx, task in enumerate(selected):
        res = run_task(task, args.date, snap_root, force=args.force)
        res["ts"] = datetime.now(SH_TZ).isoformat(timespec="seconds")
        results.append(res)
        with log_file.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(res, ensure_ascii=False, allow_nan=False) + "\n")
        status_tag = res["status"].upper()
        print(
            f"[{status_tag:14s}] {task.name:22s} "
            f"rows={res.get('rows', 0):5d} elapsed={res.get('elapsed_s', 0):4.1f}s"
        )
        if idx < len(selected) - 1 and args.sleep_max > 0:
            time.sleep(random.uniform(args.sleep_min, args.sleep_max))

    manifest = update_staging_manifest(snap_root, latest_results=results)
    failed = [r for r in results if r["status"] == "failed"]
    ok_cnt = sum(1 for r in results if r["status"] in {"ok", "skipped_exists"})
    print(
        f"[SUMMARY] date={args.date} profile={args.profile} tier={args.tier} "
        f"ok={ok_cnt}/{len(results)} failed={len(failed)} "
        f"manifest_tables={manifest['summary']['total_tables']} "
        f"manifest_rows={manifest['summary']['total_rows']}"
    )
    return 1 if results and len(failed) == len(results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
