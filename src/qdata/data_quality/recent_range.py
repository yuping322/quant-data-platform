"""最近区间数据的结构、覆盖率和可用性验收。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR


def _expected_dates(start: str, end: str, source_root: Path) -> list[str]:
    cal = source_root / "tushare" / "trade_cal" / "all.parquet"
    if cal.exists():
        frame = pd.read_parquet(cal)
        frame["trade_date"] = pd.to_datetime(frame["trade_date"], errors="coerce")
        frame = frame[
            (frame["trade_date"] >= pd.Timestamp(start))
            & (frame["trade_date"] <= pd.Timestamp(end))
            & (frame["is_open"] == 1)
        ]
        return sorted(frame["trade_date"].dt.strftime("%Y-%m-%d").unique())
    return [d.strftime("%Y-%m-%d") for d in pd.bdate_range(start, end)]


def _scan_table(table: str, start: str, end: str, expected: list[str]) -> dict:
    from qdata.core.store.parquet import is_valid_parquet_file

    root = MARKET_DATA_DIR / "daily" / table
    files = {
        p.parent.name.split("=", 1)[-1]: p
        for p in root.glob("date=*/data.parquet")
        if start <= p.parent.name.split("=", 1)[-1] <= end
    } if root.exists() else {}
    bad_dates: list[str] = []
    bad_files: list[str] = []
    null_pk = 0
    duplicate_pk = 0
    rows = 0
    symbols_by_date: dict[str, int] = {}
    rows_by_date: dict[str, int] = {}
    adjust_by_date: dict[str, dict[str, int]] = {}
    field_nonnull: dict[str, int] = {}
    value_anomalies = 0

    date_frames: list[tuple[str, Path, pd.DataFrame]] = []
    if files:
        for date, path in sorted(files.items()):
            try:
                date_frames.append((date, path, pd.read_parquet(path)))
            except Exception as exc:
                bad_files.append(f"{path}: {exc}")
    elif root.exists():
        for cpath in sorted(p for p in root.glob("*.parquet") if is_valid_parquet_file(p)):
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
                    files[str(d_val)] = cpath
                    date_frames.append((str(d_val), cpath, grp.drop(columns=["_dstr"])))
            except Exception as exc:
                bad_files.append(f"{cpath}: {exc}")

    for date, path, frame in sorted(date_frames, key=lambda x: x[0]):
        try:
            rows += len(frame)
            rows_by_date[date] = len(frame)
            if "date" in frame.columns:
                actual = pd.to_datetime(frame["date"], errors="coerce")
                bad_dates.append(date) if ((actual.dt.strftime("%Y-%m-%d") != date) | actual.isna()).any() else None
            if "symbol" in frame.columns:
                symbols_by_date[date] = int(frame["symbol"].nunique())
            if table == "stock_daily":
                pk = [c for c in ["symbol", "date", "adjust"] if c in frame.columns]
                if "adjust" in frame.columns:
                    adjust_by_date[date] = {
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
        except Exception as exc:
            bad_files.append(f"{path}: {exc}")
    missing_dates = sorted(set(expected) - set(files))
    # A partition with only a handful of symbols is not a complete market-day
    # partition. This catches accidental smoke-test rows in an otherwise full
    # historical range (the expected universe is ~5.5k symbols/day here).
    partial_dates = sorted(
        date for date, count in symbols_by_date.items() if count < 1000
    )
    coverage = {
        col: round(100 * count / rows, 2) if rows else 0.0
        for col, count in field_nonnull.items()
    }
    return {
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


def verify_recent_range(
    start: str,
    end: str,
    source_root: str | Path = "/Users/yuping/.short-alpha-admission/shared/qsearch-data",
    output: str | Path | None = None,
) -> dict:
    expected = _expected_dates(start, end, Path(source_root))
    result = {
        "range": [start, end],
        "expected_trading_days": expected,
        "tables": {
            table: _scan_table(table, start, end, expected)
            for table in ("stock_daily", "stock_valuation")
        },
    }
    # Verify the intended daily join between raw prices and valuation rows.
    # Only the raw/unadjusted price view participates in this join.
    daily_root = MARKET_DATA_DIR / "daily"
    join_by_date: dict[str, dict[str, int]] = {}
    for date in sorted(
        set(result["tables"]["stock_daily"]["rows_by_date"])
        & set(result["tables"]["stock_valuation"]["rows_by_date"])
    ):
        try:
            prices = pd.read_parquet(daily_root / "stock_daily" / f"date={date}" / "data.parquet")
            values = pd.read_parquet(daily_root / "stock_valuation" / f"date={date}" / "data.parquet")
            price_keys = set(
                zip(
                    prices.loc[prices["adjust"].eq("none"), "symbol"],
                    prices.loc[prices["adjust"].eq("none"), "date"].astype(str),
                )
            )
            value_keys = set(zip(values["symbol"], values["date"].astype(str)))
            join_by_date[date] = {
                "price_rows": len(price_keys),
                "valuation_rows": len(value_keys),
                "matched_rows": len(price_keys & value_keys),
                "price_only": len(price_keys - value_keys),
                "valuation_only": len(value_keys - price_keys),
            }
        except Exception as exc:
            join_by_date[date] = {"error": str(exc)}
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
    parser.add_argument("--source-root", default="/Users/yuping/.short-alpha-admission/shared/qsearch-data")
    args = parser.parse_args()
    result = verify_recent_range(args.start, args.end, args.source_root, args.output)
    print(json.dumps({"usable": result["usable"], "tables": result["tables"]}, ensure_ascii=False))
    return 0 if result["usable"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
