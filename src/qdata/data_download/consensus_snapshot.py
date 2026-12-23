"""共识快照下载器 — 每日分析师一致预期历史快照

存储为 Hive 风格分区 Parquet：
    data_cache/consensus_snapshots/date=YYYY-MM-DD/analyst_forecast.parquet

用法:
    from qdata.data_download.consensus_snapshot import ConsensusSnapshotDownloader
    downloader = ConsensusSnapshotDownloader()
    downloader.run("2026-07-03")
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import pandas as pd

from ..core.config import CONSENSUS_SNAPSHOT_DIR
from ..data.abstract_data_source import DataSourceContext
from qdata.core.store.normalize import normalize_for_storage

logger = logging.getLogger(__name__)

# 默认并行度
_MAX_WORKERS = 8


def _as_int(value: Any) -> int | None:
    """NaN / 非数值 → None。直接 int(NaN) 会抛 ValueError，整条记录被丢弃。"""
    try:
        if value is None or pd.isna(value):
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _as_float(value: Any) -> float:
    try:
        if value is None or pd.isna(value):
            return float("nan")
        return float(value)
    except (TypeError, ValueError):
        return float("nan")


class ConsensusSnapshotDownloader:
    """分析师一致预期快照下载器

    属性:
        snapshot_dir: 快照根目录
        max_workers: 并行线程数
    """

    def __init__(
        self,
        snapshot_dir: str | Path | None = None,
        max_workers: int = _MAX_WORKERS,
    ) -> None:
        self.snapshot_dir = Path(snapshot_dir or CONSENSUS_SNAPSHOT_DIR)
        self.max_workers = max_workers
        self.snapshot_dir.mkdir(parents=True, exist_ok=True)

    def run(
        self,
        date: str,
        symbols: list[str] | None = None,
    ) -> int:
        """下载指定日期的分析师一致预期快照。

        Args:
            date: 日期 YYYY-MM-DD
            symbols: 股票列表；None 时从全量股票列表读取

        Returns:
            下载成功的 symbol 数量

        Notes:
            - 幂等：当日快照已存在则跳过
            - 容错：单 symbol 失败仅记日志，不影响其他
        """
        # 检查是否已存在
        date_partition = f"date={date}"
        snapshot_path = self.snapshot_dir / date_partition / "analyst_forecast.parquet"
        if snapshot_path.exists():
            logger.info("Snapshot for %s already exists, skipping", date)
            return 0

        if symbols is None:
            symbols = self._load_all_symbols()

        logger.info(
            "Downloading consensus snapshot for %s (%d symbols)...",
            date, len(symbols),
        )

        records: list[dict[str, Any]] = []
        ds = DataSourceContext.get_data_source()

        def _fetch_one(sym: str) -> dict[str, Any] | None:
            try:
                forecast = ds.get_analyst_forecast(sym)
                if forecast is None or forecast.empty:
                    return None
                # 取最新年份
                forecast = forecast.sort_values("year", ascending=False)
                row = forecast.iloc[0]
                return {
                    "symbol": sym,
                    "year": _as_int(row.get("year")),
                    "eps_mean": _as_float(row.get("eps_mean")),
                    "eps_min": _as_float(row.get("eps_min")),
                    "eps_max": _as_float(row.get("eps_max")),
                    "num_analysts": _as_int(row.get("num_analysts")),
                    "date": date,
                }
            except Exception as e:
                logger.debug("Failed to fetch forecast for %s: %s", sym, e)
                return None

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(_fetch_one, sym): sym for sym in symbols}
            for future in as_completed(futures):
                try:
                    result = future.result()
                    if result is not None:
                        records.append(result)
                except Exception as e:
                    logger.debug("Unexpected error fetching %s: %s", futures[future], e)

        if not records:
            logger.warning("No consensus data collected for %s", date)
            return 0

        df = pd.DataFrame(records)
        # 写入 Hive 风格分区 Parquet（统一走 write_atomic_parquet 保障 ZSTD + 无 Arrow null）
        from ..core.store.parquet import write_atomic_parquet

        (self.snapshot_dir / date_partition).mkdir(parents=True, exist_ok=True)
        write_atomic_parquet(
            normalize_for_storage(df),
            self.snapshot_dir / date_partition / "analyst_forecast.parquet",
            schema={"date": "date"},
            compression="zstd",
        )
        logger.info(
            "Written %d records to consensus_snapshots/%s", len(df), date_partition,
        )
        return len(df)

    def _load_all_symbols(self) -> list[str]:
        """加载全量股票列表"""
        try:
            from ..core.symbols import get_symbols_for_universe
            return get_symbols_for_universe("all")
        except Exception:
            from ..core.config import ALL_SYMBOLS_FILE
            if ALL_SYMBOLS_FILE.exists():
                with open(ALL_SYMBOLS_FILE) as f:
                    return [line.strip() for line in f if line.strip()]
            return []

    def snapshot_exists(self, date: str) -> bool:
        """检查指定日期快照是否已存在"""
        date_partition = f"date={date}"
        return (self.snapshot_dir / date_partition / "analyst_forecast.parquet").exists()
