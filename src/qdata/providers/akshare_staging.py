"""Staging snapshot provider for non-backfillable A-share alternative datasets.

Writes Hive-partitioned ZSTD Parquet files under ``<lake_root>/staging/snapshots/``
(physically isolated from ``<lake_root>/market_data/`` and ``manifest.json``).
Lazy-imports ``akshare`` only inside fetcher callables to preserve the core
read-path zero-provider-SDK invariant.
"""

from __future__ import annotations

import json
import logging
import random
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

logger = logging.getLogger("qdata.providers.akshare_staging")
SH_TZ = ZoneInfo("Asia/Shanghai")


@dataclass(frozen=True)
class SnapshotTask:
    name: str
    profile: str  # "call_auction" | "intraday" | "post_close"
    tier: str  # "core" (live-verified reliable) | "cn_only" (mainland IP / session)
    source_func: str
    fetcher: Callable[[str], pd.DataFrame]
    min_rows: int = 1
    description: str = ""


def _ak() -> Any:
    import akshare as ak

    return ak


def _fetch_changes_batch(_: str) -> pd.DataFrame:
    ak = _ak()
    change_types = ["大笔买入", "大笔卖出", "封涨停板", "打开涨停板", "火箭发射", "高台跳水"]
    frames: list[pd.DataFrame] = []
    for symbol in change_types:
        df = ak.stock_changes_em(symbol=symbol)
        if df is not None and not df.empty:
            chunk = df.copy()
            chunk["_change_type"] = symbol
            frames.append(chunk)
        time.sleep(random.uniform(0.3, 0.7))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def build_default_tasks() -> list[SnapshotTask]:
    return [
        # --- core: 12 live-verified reliable post-close snapshots ---
        SnapshotTask(
            name="zt_pool_today",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_zt_pool_em",
            fetcher=lambda d: _ak().stock_zt_pool_em(date=d.replace("-", "")),
            min_rows=0,
            description="东方财富涨停股池(封板资金、连板数、炸板次数)",
        ),
        SnapshotTask(
            name="zt_pool_previous",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_zt_pool_previous_em",
            fetcher=lambda d: _ak().stock_zt_pool_previous_em(date=d.replace("-", "")),
            min_rows=0,
            description="东方财富昨日涨停股池(次日溢价与承接表现)",
        ),
        SnapshotTask(
            name="zt_pool_strong",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_zt_pool_strong_em",
            fetcher=lambda d: _ak().stock_zt_pool_strong_em(date=d.replace("-", "")),
            min_rows=0,
            description="东方财富强势股池(阶段强势与新高动量)",
        ),
        SnapshotTask(
            name="zt_pool_sub_new",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_zt_pool_sub_new_em",
            fetcher=lambda d: _ak().stock_zt_pool_sub_new_em(date=d.replace("-", "")),
            min_rows=0,
            description="东方财富次新股池",
        ),
        SnapshotTask(
            name="zt_pool_zbgc",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_zt_pool_zbgc_em",
            fetcher=lambda d: _ak().stock_zt_pool_zbgc_em(date=d.replace("-", "")),
            min_rows=0,
            description="东方财富炸板股池(炸板次数、振幅、换手)",
        ),
        SnapshotTask(
            name="zt_pool_dtgc",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_zt_pool_dtgc_em",
            fetcher=lambda d: _ak().stock_zt_pool_dtgc_em(date=d.replace("-", "")),
            min_rows=0,
            description="东方财富跌停股池(封单额、连跌天数、撬板次数)",
        ),
        SnapshotTask(
            name="em_stock_comment",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_comment_em",
            fetcher=lambda _: _ak().stock_comment_em(),
            min_rows=3000,
            description="东方财富千股千评全市场截面(主力成本、机构参与度、综合得分)",
        ),
        SnapshotTask(
            name="em_changes_close",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_changes_em",
            fetcher=_fetch_changes_batch,
            min_rows=1,
            description="东方财富盘口异动汇总(大笔买卖、封板/开板、火箭发射、高台跳水)",
        ),
        SnapshotTask(
            name="ths_concept_flow",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_fund_flow_concept",
            fetcher=lambda _: _ak().stock_fund_flow_concept(symbol="即时"),
            min_rows=100,
            description="同花顺概念板块资金流截面",
        ),
        SnapshotTask(
            name="em_lhb_detail",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_lhb_detail_em",
            fetcher=lambda d: _ak().stock_lhb_detail_em(
                start_date=d.replace("-", ""), end_date=d.replace("-", "")
            ),
            min_rows=0,
            description="东方财富龙虎榜每日明细与解读",
        ),
        SnapshotTask(
            name="ths_industry_summary",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_board_industry_summary_ths",
            fetcher=lambda _: _ak().stock_board_industry_summary_ths(),
            min_rows=50,
            description="同花顺行业一览表(上涨/下跌家数、净流入、领涨股)",
        ),
        SnapshotTask(
            name="em_lhb_jgmmtj",
            profile="post_close",
            tier="core",
            source_func="akshare.stock_lhb_jgmmtj_em",
            fetcher=lambda d: _ak().stock_lhb_jgmmtj_em(
                start_date=d.replace("-", ""), end_date=d.replace("-", "")
            ),
            min_rows=0,
            description="东方财富龙虎榜机构买卖每日统计",
        ),
        # --- cn_only: 7 mainland-IP / session-sensitive snapshots ---
        SnapshotTask(
            name="ths_industry_flow",
            profile="post_close",
            tier="cn_only",
            source_func="akshare.stock_fund_flow_industry",
            fetcher=lambda _: _ak().stock_fund_flow_industry(symbol="即时"),
            min_rows=50,
            description="同花顺行业板块资金流截面(易触发反爬,建议国内节点单独跑)",
        ),
        SnapshotTask(
            name="em_call_auction",
            profile="call_auction",
            tier="cn_only",
            source_func="akshare.stock_zh_a_spot_em",
            fetcher=lambda _: _ak().stock_zh_a_spot_em(),
            min_rows=4000,
            description="09:26 全市场集合竞价快照(需国内IP访问 push2)",
        ),
        SnapshotTask(
            name="em_tail_spot",
            profile="intraday",
            tier="cn_only",
            source_func="akshare.stock_zh_a_spot_em",
            fetcher=lambda _: _ak().stock_zh_a_spot_em(),
            min_rows=4000,
            description="14:55 全市场尾盘截面快照(需国内IP访问 push2)",
        ),
        SnapshotTask(
            name="em_hot_rank",
            profile="post_close",
            tier="cn_only",
            source_func="akshare.stock_hot_rank_em",
            fetcher=lambda _: _ak().stock_hot_rank_em(),
            min_rows=50,
            description="东方财富个股人气榜(需国内IP)",
        ),
        SnapshotTask(
            name="xq_hot_follow",
            profile="post_close",
            tier="cn_only",
            source_func="akshare.stock_hot_follow_xq",
            fetcher=lambda _: _ak().stock_hot_follow_xq(symbol="最热门"),
            min_rows=50,
            description="雪球热门关注榜(需国内IP/免WAF环境)",
        ),
        SnapshotTask(
            name="ths_new_high",
            profile="post_close",
            tier="cn_only",
            source_func="akshare.stock_rank_cxg_ths",
            fetcher=lambda _: _ak().stock_rank_cxg_ths(symbol="创月新高"),
            min_rows=0,
            description="同花顺创月新高技术选股榜(需国内IP)",
        ),
        SnapshotTask(
            name="em_concept_spot",
            profile="post_close",
            tier="cn_only",
            source_func="akshare.stock_board_concept_name_em",
            fetcher=lambda _: _ak().stock_board_concept_name_em(),
            min_rows=100,
            description="东方财富概念板块当日截面(需国内IP访问 push2)",
        ),
    ]


def is_trading_day(trade_date: str, lake_root: Path) -> bool:
    """Check whether trade_date (YYYY-MM-DD) is an A-share trading day."""
    from qdata.time_utils import parse_iso_date_series

    meta = lake_root / "market_data" / "meta"
    flat = meta / "trading_calendar.parquet"
    paths = ([flat] if flat.exists() else []) + sorted((meta / "trading_calendar").glob("*.parquet"))
    flags: set[bool] = set()
    for path in paths:
        cal = pd.read_parquet(path)
        date_col = "date" if "date" in cal.columns else "cal_date"
        open_col = "is_open" if "is_open" in cal.columns else "is_trading_day"
        if date_col not in cal or open_col not in cal:
            raise ValueError("Invalid trading calendar schema")
        hit = cal.loc[parse_iso_date_series(cal[date_col], errors="raise") == trade_date, open_col]
        for raw in hit:
            flag = str(raw).strip().lower()
            if flag not in {"1", "1.0", "true", "0", "0.0", "false"}:
                raise ValueError("Invalid trading day flag")
            flags.add(flag in {"1", "1.0", "true"})
    if paths and len(flags) != 1:
        raise ValueError(f"Missing or conflicting calendar entry for {trade_date}")
    return flags.pop() if flags else datetime.strptime(trade_date, "%Y-%m-%d").weekday() < 5


def atomic_write_parquet(df: pd.DataFrame, target: Path) -> None:
    """Atomically write DataFrame as ZSTD Parquet, coercing mixed object columns safely."""
    from qdata.storage._parquet import write_atomic_parquet

    out = df.copy()
    for col in out.select_dtypes(include=["object", "string"]).columns:
        out[col] = out[col].astype("string")
    write_atomic_parquet(out, target, compression="zstd")


def run_task(
    task: SnapshotTask,
    trade_date: str,
    snap_root: Path,
    *,
    force: bool = False,
    retries: int = 3,
    retry_base_sleep: float = 1.5,
) -> dict[str, Any]:
    """Execute one snapshot task with retry, PIT metadata injection, and atomic write."""
    out_file = snap_root / task.name / f"date={trade_date}.parquet"
    if out_file.exists() and not force:
        return {
            "task": task.name,
            "tier": task.tier,
            "profile": task.profile,
            "status": "skipped_exists",
            "rows": int(pq.read_metadata(out_file).num_rows),
            "file": str(out_file.relative_to(snap_root)),
        }

    t0 = time.monotonic()
    last_err = ""
    last_tb = ""
    for attempt in range(1, retries + 1):
        try:
            df = task.fetcher(trade_date)
            if df is None:
                df = pd.DataFrame()
            if len(df) < task.min_rows:
                raise ValueError(f"rows={len(df)} < min_rows={task.min_rows}")

            try:
                ak_ver = getattr(_ak(), "__version__", "unknown")
            except Exception:
                ak_ver = "unknown"

            out = df.copy()
            out["_trade_date"] = trade_date
            out["_snapshot_ts"] = datetime.now(SH_TZ).isoformat(timespec="seconds")
            out["_profile"] = task.profile
            out["_source_func"] = f"{task.source_func}@{ak_ver}"

            atomic_write_parquet(out, out_file)
            size_kb = round(out_file.stat().st_size / 1024, 2)
            return {
                "task": task.name,
                "tier": task.tier,
                "profile": task.profile,
                "status": "ok",
                "rows": len(out),
                "cols": len(out.columns),
                "size_kb": size_kb,
                "elapsed_s": round(time.monotonic() - t0, 2),
                "attempt": attempt,
                "file": str(out_file.relative_to(snap_root)),
            }
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            last_tb = traceback.format_exc(limit=3)
            logger.warning(
                "Staging task %s (%s) attempt %d/%d failed: %s",
                task.name,
                trade_date,
                attempt,
                retries,
                last_err,
            )
            if attempt < retries:
                time.sleep(retry_base_sleep * attempt + random.uniform(0.2, 0.8))

    return {
        "task": task.name,
        "tier": task.tier,
        "profile": task.profile,
        "status": "failed",
        "rows": 0,
        "elapsed_s": round(time.monotonic() - t0, 2),
        "error": last_err,
        "traceback": last_tb,
    }


def update_staging_manifest(
    snap_root: Path,
    latest_results: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Scan staging/snapshots and atomically refresh _staging_manifest.json."""
    tables: dict[str, dict[str, Any]] = {}
    total_files = 0
    total_rows = 0
    max_shard_mb = 0.0

    result_by_task = {r["task"]: r for r in (latest_results or [])}

    if snap_root.exists():
        for child in sorted(snap_root.iterdir()):
            if not child.is_dir() or child.name.startswith("_") or child.name.startswith("."):
                continue
            files = sorted(child.glob("date=*.parquet"))
            if not files:
                continue
            dates: list[str] = []
            t_rows = 0
            t_max_bytes = 0
            for pf in files:
                dates.append(pf.stem.removeprefix("date="))
                t_max_bytes = max(t_max_bytes, pf.stat().st_size)
                try:
                    t_rows += int(pq.read_metadata(pf).num_rows)
                except Exception as exc:
                    logger.warning("Failed to read parquet metadata for %s: %s", pf, exc)
            total_files += len(files)
            total_rows += t_rows
            t_max_mb = round(t_max_bytes / (1024 * 1024), 3)
            max_shard_mb = max(max_shard_mb, t_max_mb)
            entry: dict[str, Any] = {
                "files": len(files),
                "rows": t_rows,
                "min_date": min(dates),
                "max_date": max(dates),
                "max_mb": t_max_mb,
            }
            if child.name in result_by_task:
                entry["last_status"] = result_by_task[child.name]["status"]
            tables[child.name] = entry

    manifest = {
        "schema_version": "staging-snapshots/1.0",
        "updated_at_shanghai": datetime.now(SH_TZ).isoformat(timespec="seconds"),
        "summary": {
            "total_tables": len(tables),
            "total_files": total_files,
            "total_rows": total_rows,
            "max_shard_mb": round(max_shard_mb, 3),
        },
        "tables": tables,
    }
    from qdata.storage._io import write_text_atomic

    manifest_path = snap_root / "_staging_manifest.json"
    payload = json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=False)
    write_text_atomic(manifest_path, payload + "\n")
    return manifest


def select_tasks(
    all_tasks: list[SnapshotTask],
    *,
    profile: str,
    tier: str,
    task_names: list[str] | None = None,
) -> list[SnapshotTask]:
    if task_names:
        wanted = set(task_names)
        return [t for t in all_tasks if t.name in wanted]
    selected = [t for t in all_tasks if profile == "all" or t.profile == profile]
    if tier != "all":
        selected = [t for t in selected if t.tier == tier]
    return selected


__all__ = [
    "SH_TZ",
    "SnapshotTask",
    "atomic_write_parquet",
    "build_default_tasks",
    "is_trading_day",
    "run_task",
    "select_tasks",
    "update_staging_manifest",
]
