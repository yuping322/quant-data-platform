"""最近区间数据的结构、覆盖率和可用性验收。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR
from qdata.data_quality._layout import list_table_parquet_files
from qdata.data_quality.value_rules import check_frame_value_sanity


def _expected_dates(start: str, end: str, source_root: Path | None) -> list[str]:
    from qdata.data_quality._layout import get_market_data_dir

    mroot = get_market_data_dir()
    candidates = [
        mroot / "meta" / "trading_calendar.parquet",
        mroot / "meta" / "trade_calendar.parquet",
        mroot / "meta" / "trade_calendar" / "all.parquet",
    ]
    if source_root is not None:
        candidates.insert(0, source_root / "tushare" / "trade_cal" / "all.parquet")
    for cal in candidates:
        if not cal.exists():
            continue
        frame = pd.read_parquet(cal)
        dcol = "date" if "date" in frame.columns else ("trade_date" if "trade_date" in frame.columns else None)
        if dcol is None:
            continue
        dt_series = pd.to_datetime(frame[dcol], errors="coerce")
        mask = (dt_series >= pd.Timestamp(start)) & (dt_series <= pd.Timestamp(end))
        if "is_open" in frame.columns:
            mask &= frame["is_open"].astype(int) == 1
        dates = sorted(dt_series[mask].dt.strftime("%Y-%m-%d").dropna().unique())
        if dates:
            return dates
    return [d.strftime("%Y-%m-%d") for d in pd.bdate_range(start, end)]


def _load_date_frames(
    root: Path, start: str, end: str
) -> tuple[dict[str, Path], list[tuple[str, Path, pd.DataFrame]], list[str]]:
    files: dict[str, Path] = {}
    date_frames: list[tuple[str, Path, pd.DataFrame]] = []
    bad_files: list[str] = []
    if not root.exists():
        return files, date_frames, bad_files

    hive_files = {
        p.parent.name.split("=", 1)[-1]: p
        for p in root.glob("date=*/data.parquet")
        if start <= p.parent.name.split("=", 1)[-1] <= end
    }
    hive_path_set = set(hive_files.values())

    grouped: dict[str, list[tuple[Path, pd.DataFrame]]] = {}
    for cpath in list_table_parquet_files(root):
        if cpath in hive_path_set or "=" in cpath.parent.name:
            continue
        try:
            cframe = pd.read_parquet(cpath)
            if cframe.empty or "date" not in cframe.columns:
                continue
            ds = pd.to_datetime(cframe["date"], errors="coerce").dt.strftime("%Y-%m-%d")
            mask = (ds >= start) & (ds <= end)
            sub = cframe[mask].copy()
            if sub.empty:
                continue
            sub["_dstr"] = ds[mask]
            for d_val, grp in sub.groupby("_dstr"):
                d_key = str(d_val)
                files[d_key] = cpath
                grouped.setdefault(d_key, []).append((cpath, grp.drop(columns=["_dstr"])))
        except Exception as exc:
            bad_files.append(f"{cpath}: {exc}")

    # Hive partitions override coarse rows for the same date key when both exist
    for d_str, path in sorted(hive_files.items()):
        try:
            files[d_str] = path
            grouped[d_str] = [(path, pd.read_parquet(path))]
        except Exception as exc:
            bad_files.append(f"{path}: {exc}")

    for d_key in sorted(grouped):
        parts = grouped[d_key]
        merged_df = (
            parts[0][1]
            if len(parts) == 1
            else pd.concat([g for _, g in parts], ignore_index=True)
        )
        date_frames.append((d_key, parts[-1][0], merged_df))
    return files, date_frames, bad_files


def _scan_table_with_frames(
    table: str,
    start: str,
    end: str,
    expected: list[str],
    *,
    market_root: Path | None = None,
) -> tuple[dict, dict[str, pd.DataFrame]]:
    root = (Path(market_root) if market_root is not None else Path(MARKET_DATA_DIR)) / "daily" / table
    files, date_frames, bad_files = _load_date_frames(root, start, end)
    bad_dates: list[str] = []
    null_pk = 0
    duplicate_pk = 0
    rows = 0
    symbols_by_date: dict[str, int] = {}
    rows_by_date: dict[str, int] = {}
    adjust_by_date: dict[str, dict[str, int]] = {}
    field_nonnull: dict[str, int] = {}
    value_anomalies = 0
    frames_by_date: dict[str, pd.DataFrame] = {}

    for date_str, path, frame in sorted(date_frames, key=lambda x: x[0]):
        try:
            frames_by_date[date_str] = frame
            rows += len(frame)
            rows_by_date[date_str] = len(frame)
            if "date" in frame.columns:
                actual = pd.to_datetime(frame["date"], errors="coerce")
                if ((actual.dt.strftime("%Y-%m-%d") != date_str) | actual.isna()).any():
                    bad_dates.append(date_str)
            if "symbol" in frame.columns:
                symbols_by_date[date_str] = int(frame["symbol"].nunique())
            if table == "stock_daily":
                pk = [c for c in ["symbol", "date", "adjust"] if c in frame.columns]
                if "adjust" in frame.columns:
                    adjust_by_date[date_str] = {
                        str(k): int(v) for k, v in frame["adjust"].fillna("<null>").value_counts().items()
                    }
            elif table == "stock_valuation":
                pk = [c for c in ["symbol", "date"] if c in frame.columns]
            else:
                pk = [c for c in ["date"] if c in frame.columns]
            if pk:
                null_pk += int(frame[pk].isna().any(axis=1).sum())
                duplicate_pk += int(frame.duplicated(pk).sum())
            for col in (
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "turnover_rate",
                "turnover_ratio",
                "pe_ttm",
                "pb_ratio",
                "market_cap",
            ):
                if col in frame.columns:
                    field_nonnull[col] = field_nonnull.get(col, 0) + int(frame[col].notna().sum())
            if table == "stock_daily":
                for col in ("open", "high", "low", "close", "volume", "amount"):
                    if col in frame.columns:
                        value_anomalies += int((pd.to_numeric(frame[col], errors="coerce") < 0).sum())
            for issue in check_frame_value_sanity(table, frame):
                if issue.severity == "critical":
                    value_anomalies += 1
        except Exception as exc:
            bad_files.append(f"{path}: {exc}")
    missing_dates = sorted(set(expected) - set(files))
    partial_dates = sorted(
        d for d, count in symbols_by_date.items() if count < 1000
    )
    coverage = {
        col: round(100 * count / rows, 2) if rows else 0.0
        for col, count in field_nonnull.items()
    }
    report = {
        "table": table,
        "rows": rows,
        "partitions": len(files),
        "expected_partitions": len(expected),
        "missing_dates": missing_dates,
        "partial_dates": partial_dates,
        "first_date": min(files) if files else None,
        "last_date": max(files) if files else None,
        "bad_partition_dates": sorted(set(bad_dates)),
        "bad_files": bad_files,
        "null_primary_key": null_pk,
        "duplicate_primary_key": duplicate_pk,
        "symbols_by_date": symbols_by_date,
        "rows_by_date": rows_by_date,
        "adjust_by_date": adjust_by_date,
        "field_nonnull_pct": coverage,
        "negative_numeric_values": value_anomalies,
        "structurally_usable": bool(files) and not bad_files and not bad_dates and null_pk == 0 and duplicate_pk == 0 and value_anomalies == 0,
    }
    return report, frames_by_date


def _scan_table(table: str, start: str, end: str, expected: list[str]) -> dict:
    report, _ = _scan_table_with_frames(table, start, end, expected)
    return report


def verify_recent_range(
    start: str,
    end: str,
    source_root: str | Path | None = None,
    output: str | Path | None = None,
    *,
    market_root: Path | None = None,
) -> dict:
    expected = _expected_dates(start, end, Path(source_root) if source_root is not None else None)
    daily_report, daily_frames = _scan_table_with_frames(
        "stock_daily", start, end, expected, market_root=market_root
    )
    val_report, val_frames = _scan_table_with_frames(
        "stock_valuation", start, end, expected, market_root=market_root
    )
    result = {
        "range": [start, end],
        "expected_trading_days": expected,
        "tables": {
            "stock_daily": daily_report,
            "stock_valuation": val_report,
        },
    }
    join_by_date: dict[str, dict[str, int]] = {}
    for date_str in sorted(set(daily_frames) & set(val_frames)):
        try:
            prices = daily_frames[date_str]
            values = val_frames[date_str]
            if "adjust" in prices.columns:
                prices_raw = prices.loc[prices["adjust"].eq("none")]
            else:
                prices_raw = prices
            price_keys = set(
                zip(
                    prices_raw["symbol"].astype(str),
                    pd.to_datetime(prices_raw["date"], errors="coerce").dt.strftime("%Y-%m-%d"),
                )
            )
            value_keys = set(
                zip(
                    values["symbol"].astype(str),
                    pd.to_datetime(values["date"], errors="coerce").dt.strftime("%Y-%m-%d"),
                )
            )
            join_by_date[date_str] = {
                "price_rows": len(price_keys),
                "valuation_rows": len(value_keys),
                "matched_rows": len(price_keys & value_keys),
                "price_only": len(price_keys - value_keys),
                "valuation_only": len(value_keys - price_keys),
            }
        except Exception as exc:
            join_by_date[date_str] = {"error": str(exc)}
    result["daily_join"] = {
        "by_date": join_by_date,
        "all_dates_exact": bool(join_by_date)
        and all(
            row.get("price_only") == 0
            and row.get("valuation_only") == 0
            for row in join_by_date.values()
        ),
    }
    structural = all(
        info["structurally_usable"]
        and not info["bad_files"]
        and not info["bad_partition_dates"]
        for info in result["tables"].values()
    ) and result["daily_join"]["all_dates_exact"]
    complete = all(
        not info["missing_dates"] and not info["partial_dates"]
        for info in result["tables"].values()
    )
    result["structurally_usable"] = structural
    result["range_complete"] = complete
    result["usable_for_available_window"] = structural
    result["usable"] = structural and complete
    if output:
        Path(output).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="验收最近区间 qdata 分区数据")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--output", default="data_cache/recent_range_quality_report.json")
    parser.add_argument("--source-root", default=None)
    args = parser.parse_args()
    result = verify_recent_range(args.start, args.end, args.source_root, args.output)
    print(json.dumps({"usable": result["usable"], "tables": result["tables"]}, ensure_ascii=False))
    return 0 if result["usable"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
