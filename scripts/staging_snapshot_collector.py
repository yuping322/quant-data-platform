#!/usr/bin/env python3
"""Thin CLI wrapper for qdata staging/snapshots daily snapshot collector.

Delegates all fetching, PIT metadata injection, atomic writes, and manifest
updates to ``qdata.providers.akshare_staging``.
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path

from qdata.providers.akshare_staging import (
    SH_TZ,
    build_default_tasks,
    select_tasks,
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

    parser.error("Retired write path. Use fulla-backfill or routine-data-update on a verified snapshot.")


if __name__ == "__main__":
    raise SystemExit(main())
