"""从本地 Tushare/日刷新 staging 导入 qdata 标准分区。

该模块不绕过 qdata 的 schema、质量门禁和原子 upsert；只负责把已有的
``stock_daily`` / ``daily_basic`` staging 数据转换成 canonical 字段。适用于
外部免费接口受限、但本机已有可信批量缓存的回补场景。
"""

from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path

import pandas as pd

from qdata.core.config import CACHE_DIR
from qdata.core.store import StoreManager
from qdata.data_download.config import DEFAULT_BASE_DIR
from qdata.data_download.normalizers import DataNormalizer
from qdata.schemas import TABLES


@dataclass
class ImportReport:
    start_date: str
    end_date: str
    source_root: str
    tables: dict[str, dict] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


def _canonical_symbol(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip().upper()
    if "." in text:
        left, right = text.split(".", 1)
        if right in {"SH", "SZ", "BJ"}:
            return f"{left}.{right}"
        if left in {"SH", "SZ", "BJ"}:
            return f"{right}.{left}"
    return text


def _choose_daily_files(root: Path, filename: str) -> dict[str, Path]:
    """按交易日选一个 staging 文件；重复 refresh 取排序最后一个。"""
    grouped: dict[str, list[Path]] = defaultdict(list)
    candidates = list(root.glob(f".staging/daily_refresh/trade_date=*/{filename}"))
    candidates.extend(root.glob(f".staging/daily_refresh/trade_date=*/**/{filename}"))
    for path in set(candidates):
        try:
            date = path.parent.name
            if not date.startswith("trade_date="):
                date = path.parent.parent.name
            if date.startswith("refresh-"):
                date = path.parent.parent.parent.name.split("=", 1)[-1]
            elif date.startswith("trade_date="):
                date = date.split("=", 1)[-1]
            if len(date) == 10:
                grouped[date].append(path)
        except OSError:
            continue
    return {date: sorted(paths)[-1] for date, paths in grouped.items()}


def _read_range(path: Path, start: str, end: str) -> pd.DataFrame:
    frame = pd.read_parquet(path)
    date_col = "trade_date" if "trade_date" in frame.columns else "date"
    frame[date_col] = pd.to_datetime(frame[date_col], errors="coerce")
    return frame.loc[
        (frame[date_col] >= pd.Timestamp(start))
        & (frame[date_col] <= pd.Timestamp(end))
    ].copy()


def _normalise_daily(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.rename(
        columns={
            "stock_code": "symbol",
            "trade_date": "date",
            "pct_change": "change_pct",
        }
    )
    frame["symbol"] = frame["symbol"].map(_canonical_symbol)
    frame["adjust"] = "none"
    frame["_source"] = "local_tushare_staging"
    return frame


def _normalise_valuation(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.rename(
        columns={
            "stock_code": "symbol",
            "trade_date": "date",
            "pe": "pe_ratio",
            "pe_ttm": "pe_ttm",
            "pb": "pb_ratio",
            "ps_ttm": "ps_ratio",
            "total_mv": "market_cap",
            "circ_mv": "circulating_market_cap",
            "turnover_rate_f": "turnover_ratio",
        }
    )
    frame["symbol"] = frame["symbol"].map(_canonical_symbol)
    frame["_source"] = "local_tushare_daily_basic"
    return frame


DEFAULT_STAGING_SOURCE_ROOT = Path(
    os.environ.get("QDATA_STAGING_SOURCE_ROOT")
    or (Path.home() / ".short-alpha-admission" / "shared" / "qsearch-data")
)


def import_recent_staging(
    start_date: str,
    end_date: str,
    source_root: str | Path = DEFAULT_STAGING_SOURCE_ROOT,
    base_dir: str | Path = DEFAULT_BASE_DIR,
) -> ImportReport:
    root = Path(source_root)
    report = ImportReport(start_date=start_date, end_date=end_date, source_root=str(root))
    manager = StoreManager(base_dir, table_registry=TABLES)
    normalizer = DataNormalizer()

    # stock_daily: staging 覆盖到 6/24 起，历史全量文件补齐 6/11~6/23。
    daily_files = _choose_daily_files(root, "stock_daily.parquet")
    full_daily = root / "stocks" / "stock_daily_full.parquet"
    daily_frames: dict[str, pd.DataFrame] = {}
    if full_daily.exists():
        historical = _read_range(full_daily, start_date, end_date)
        if not historical.empty:
            historical = _normalise_daily(historical)
            for date, group in historical.groupby(historical["date"].dt.strftime("%Y-%m-%d")):
                daily_frames[date] = group
    for date, path in daily_files.items():
        if start_date <= date <= end_date:
            daily_frames[date] = _normalise_daily(_read_range(path, start_date, end_date))

    daily_rows = 0
    daily_symbols: dict[str, int] = {}
    for date in sorted(daily_frames):
        frame = daily_frames[date]
        if frame.empty:
            continue
        frame = normalizer.normalize("stock_daily", frame)
        manager.upsert_write("stock_daily", frame, partition_value=date)
        daily_rows += len(frame)
        daily_symbols[date] = int(frame["symbol"].nunique())
    report.tables["stock_daily"] = {
        "partitions": len(daily_symbols),
        "rows": daily_rows,
        "symbols_by_date": daily_symbols,
        "source_mode": "local_tushare_staging + stock_daily_full",
    }

    # stock_valuation: daily_basic 历史大表补齐早期日期，日刷新 staging 覆盖后期。
    valuation_files = _choose_daily_files(root, "daily_basic.parquet")
    full_valuation = root / "tushare" / "daily_basic" / "all_daily_basic.parquet"
    valuation_frames: dict[str, pd.DataFrame] = {}
    if full_valuation.exists():
        historical = _read_range(full_valuation, start_date, end_date)
        if not historical.empty:
            historical = _normalise_valuation(historical)
            for date, group in historical.groupby(historical["date"].astype(str).str[:10]):
                valuation_frames[date] = group
    for date, path in valuation_files.items():
        if start_date <= date <= end_date:
            valuation_frames[date] = _normalise_valuation(_read_range(path, start_date, end_date))

    valuation_rows = 0
    valuation_symbols: dict[str, int] = {}
    for date in sorted(valuation_frames):
        frame = valuation_frames[date]
        if frame.empty:
            continue
        frame = normalizer.normalize("stock_valuation", frame)
        manager.upsert_write("stock_valuation", frame, partition_value=date)
        valuation_rows += len(frame)
        valuation_symbols[date] = int(frame["symbol"].nunique())
    report.tables["stock_valuation"] = {
        "partitions": len(valuation_symbols),
        "rows": valuation_rows,
        "symbols_by_date": valuation_symbols,
        "source_mode": "local_tushare_daily_basic + staging",
    }
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="导入本地 Tushare staging 的最近区间数据")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--source-root", default=str(DEFAULT_STAGING_SOURCE_ROOT))
    parser.add_argument("--output", default=str(CACHE_DIR / "recent_staging_import_report.json"))
    args = parser.parse_args()
    report = import_recent_staging(args.start, args.end, args.source_root)
    Path(args.output).write_text(json.dumps(asdict(report), ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"output": args.output, "tables": report.tables}, ensure_ascii=False))
    return 0 if not report.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
