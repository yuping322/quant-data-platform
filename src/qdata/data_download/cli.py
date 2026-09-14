"""数据下载 CLI 入口

用法:
    # 自动增量更新（探测缺失 / TTL 过期）
    python -m qdata.data_download.cli

    # 指定日期（单日/范围/回填）
    python -m qdata.data_download.cli --date 2026-04-28
    python -m qdata.data_download.cli --start 2026-03-01 --end 2026-03-15
    python -m qdata.data_download.cli --backfill --years 5

    # 维护
    python -m qdata.data_download.cli --clean --dry-run
    python -m qdata.data_download.cli --clean
    python -m qdata.data_download.cli --migrate --dry-run
    python -m qdata.data_download.cli --migrate

    # 完整性校验 & 补漏
    python -m qdata.data_download.cli --verify
    python -m qdata.data_download.cli --fill-gaps
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time

from .config import BACKFILL_YEARS, DEFAULT_SYMBOLS
from .fetcher import DataFetcher


def _get_default_symbols_for_backfill():
    """backfill 模式默认股票列表（商业 900 支）。

    非 backfill 模式（--date / --start/--end / auto_update）调用方应传入 None，
    由 fetcher 内部走 `_load_full_symbols()` 取全市场。
    """
    try:
        from qdata.data.stock_pools import get_commercial_symbols

        syms = get_commercial_symbols()
        return syms[:900] if syms else DEFAULT_SYMBOLS
    except Exception:
        return DEFAULT_SYMBOLS


def main():
    parser = argparse.ArgumentParser(description="离线数据下载（默认自动增量更新）")
    parser.add_argument("--date", type=str, help="日期 YYYY-MM-DD（单日模式）")
    parser.add_argument("--start", type=str, help="开始日期 YYYY-MM-DD（范围模式）")
    parser.add_argument("--end", type=str, help="结束日期 YYYY-MM-DD（范围模式）")
    parser.add_argument("--backfill", action="store_true", help="全量回填模式")
    parser.add_argument(
        "--years",
        type=int,
        default=BACKFILL_YEARS,
        help=f"回填年数（默认{BACKFILL_YEARS}年）",
    )
    parser.add_argument("--table", action="append", help="只处理指定表")
    parser.add_argument("--force", action="store_true", help="强制刷新（忽略缓存）")
    parser.add_argument(
        "--symbols", type=str, nargs="*", help="股票代码列表，默认全市场"
    )
    parser.add_argument("--verbose", action="store_true", help="详细日志")
    parser.add_argument(
        "--clean", action="store_true", help="清理垃圾数据（part残留/错位数据/过期锁）"
    )
    parser.add_argument(
        "--migrate", action="store_true", help="迁移旧 flat 格式 → 新分区格式"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="预览模式（配合 --clean / --migrate）"
    )
    parser.add_argument("--verify", action="store_true", help="校验本地 symbol 完整性")
    parser.add_argument(
        "--fill-gaps", action="store_true", help="补充缺失的 symbol 数据"
    )
    parser.add_argument(
        "--days", type=int, default=5, help="最近 N 天（配合 --verify / --fill-gaps）"
    )
    parser.add_argument(
        "--merge",
        action="store_true",
        help="字段级合并下载：从多个源取不同字段拼成完整记录（自动校验数据一致性）",
    )
    parser.add_argument(
        "--cross-validate",
        action="store_true",
        help="交叉验证模式：merge + 检测多源数值差异，超阈值 log WARNING",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    from qdata.data.abstract_data_source import DataSourceContext
    from qdata.data.router import AutoDataSource

    _shutdown_flag = False

    def _shutdown(signum, frame):
        nonlocal _shutdown_flag
        if _shutdown_flag:
            return
        _shutdown_flag = True
        os.write(1, b"\nReceived SIGTERM, shutting down...\n")
        AutoDataSource._shutdown_call_pool()
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, _shutdown)

    # 启用 merge 模式（必须在 DataFetcher 实例化之前或之后均可）
    if args.merge or args.cross_validate:
        ds = DataSourceContext.get_data_source()
        if hasattr(ds, "set_merge_mode"):
            ds.set_merge_mode(enabled=True)
            logger = logging.getLogger(__name__)
            mode = "cross_validate" if args.cross_validate else "field"
            logger.info("Merge mode enabled: %s", mode)

    fetcher = DataFetcher()

    try:
        if args.clean:
            logging.info("=== Clean mode ===")
            fetcher.clean(dry_run=args.dry_run)
            return

        if args.migrate:
            logging.info("=== Migrate mode ===")
            fetcher.migrate(dry_run=args.dry_run)
            return

        if args.verify:
            logging.info("=== Verify completeness mode ===")
            tables = args.table
            results = fetcher.verify_completeness(tables=tables, days=args.days)
            for r in results:
                status = (
                    "OK" if r["missing_count"] == 0 else f"MISSING {r['missing_count']}"
                )
                logger = logging.getLogger(__name__)
                logger.info(
                    "  %s %s: %d/%d symbols [%s]",
                    r["table"],
                    r["date"],
                    r["total_local"],
                    r["total_full"],
                    status,
                )
                if r["missing_count"] > 0 and r["missing_count"] <= 10:
                    logger.info("    missing: %s", r["missing_symbols"])
            return

        if args.fill_gaps:
            logging.info("=== Fill gaps mode ===")
            tables = args.table
            report = fetcher.fill_gaps(dates=None, tables=tables)
            for d, info in sorted(report.items()):
                logging.getLogger(__name__).info(
                    "  %s: filled=%d, failed=%d",
                    d,
                    info["filled"],
                    info["failed"],
                )
            return

        if not args.symbols:
            if args.backfill:
                symbols = _get_default_symbols_for_backfill()
                logging.info(
                    "Using commercial 900 symbols for backfill (override with --symbols)"
                )
            else:
                # 非 backfill：传 None 让 fetcher 内部走 `_load_full_symbols()`
                symbols = None
                logging.info(
                    "Using full-market symbols (use --symbols/--backfill to override)"
                )
        else:
            symbols = args.symbols
        start_time = time.time()
        tables = args.table or None

        if args.backfill:
            logging.info(
                "=== Backfill mode: years=%d, tables=%s ===",
                args.years,
                tables or "all",
            )
            fetcher.backfill(symbols, years=args.years, tables=tables, force=args.force)
        elif args.date:
            logging.info("=== Daily fetch mode: date=%s ===", args.date)
            success = fetcher.fetch_daily(
                args.date, symbols, force=args.force, tables=tables
            )
            if not success:
                logging.error("Daily fetch failed for %s", args.date)
                sys.exit(1)
        elif args.start or args.end:
            logging.info(
                "=== Range fetch mode: start=%s, end=%s ===", args.start, args.end
            )
            success = fetcher.fetch(
                symbols,
                start_date=args.start,
                end_date=args.end,
                tables=tables,
                force=args.force,
            )
            if not success:
                logging.error("Range fetch failed")
                sys.exit(1)
        else:
            logging.info("=== Auto incremental update mode ===")
            success = fetcher.auto_update(symbols=None, force=args.force)
            if not success:
                logging.error("Auto update had failures")
                sys.exit(1)

        elapsed = time.time() - start_time
        logging.info("=== Done in %.1fs ===", elapsed)
    finally:
        AutoDataSource._shutdown_call_pool()


if __name__ == "__main__":
    sys.exit(main())
