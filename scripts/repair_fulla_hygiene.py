"""Dry-run-by-default atomic repair tool for historical FullA canonical hygiene issues.

Fixes the four concrete hygiene anomalies surfaced by 01_qdata_quality_audit:
  1. stock_valuation: backfill NULL pub_date with date.
  2. shareholder: nullify inverted pub_date < report_date and deduplicate (symbol, report_date).
  3. dividend: nullify inverted announce_date < report_date.
  4. convert_bond_hist / commodity_futures_daily: nullify non-positive open/high/low when close > 0.

Never mutates any file unless --apply is explicitly passed. Writes atomically via
a temporary file + os.replace preserving original Parquet compression (zstd).
"""

from __future__ import annotations

import argparse
import json
import os
import uuid
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SUPPORTED_DATASETS = (
    "stock_valuation",
    "shareholder",
    "dividend",
    "convert_bond_hist",
    "commodity_futures_daily",
)


def _iter_dataset_files(lake_root: Path, dataset: str) -> list[Path]:
    canon = lake_root / "canonical" / f"dataset={dataset}"
    if canon.is_dir():
        return sorted(canon.rglob("data.parquet"))
    files: list[Path] = []
    for layer in ("daily", "quarterly", "event", "meta", "macro", ""):
        base = lake_root / "market_data" / layer / dataset if layer else lake_root / dataset
        if base.is_dir():
            files.extend(sorted(base.rglob("*.parquet")))
        elif (base.parent / f"{dataset}.parquet").is_file():
            files.append(base.parent / f"{dataset}.parquet")
    return sorted(dict.fromkeys(files))


def _atomic_write_parquet(df: pd.DataFrame, path: Path, schema: pa.Schema | None = None) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        table = pa.Table.from_pandas(df, schema=schema, preserve_index=False, safe=False)
        pq.write_table(table, tmp, compression="zstd")
        if pq.read_table(tmp).num_rows != len(df):
            raise RuntimeError(f"Read-back row mismatch for {path}")
        os.replace(tmp, path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def _coerce_date_like(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce")


def repair_stock_valuation(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    if "date" not in df.columns:
        return df, {"pub_date_backfilled": 0}
    out = df.copy()
    if "pub_date" not in out.columns:
        out["pub_date"] = out["date"]
        return out, {"pub_date_backfilled": int(out["date"].notna().sum())}
    null_mask = out["pub_date"].isna() & out["date"].notna()
    count = int(null_mask.sum())
    if count:
        is_pub_dt = pd.api.types.is_datetime64_any_dtype(out["pub_date"])
        is_date_dt = pd.api.types.is_datetime64_any_dtype(out["date"])
        if is_pub_dt and is_date_dt:
            out.loc[null_mask, "pub_date"] = out.loc[null_mask, "date"]
        else:
            src_dt = _coerce_date_like(out.loc[null_mask, "date"])
            if pd.api.types.is_object_dtype(out["pub_date"]):
                out.loc[null_mask, "pub_date"] = src_dt.dt.date
            elif pd.api.types.is_string_dtype(out["pub_date"]):
                out.loc[null_mask, "pub_date"] = src_dt.dt.strftime("%Y-%m-%d")
            else:
                out.loc[null_mask, "pub_date"] = src_dt
    return out, {"pub_date_backfilled": count}


def repair_shareholder(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    out = df.copy()
    pit_nullified = 0
    if "report_date" in out.columns and "pub_date" in out.columns:
        rep_dt = _coerce_date_like(out["report_date"])
        pub_dt = _coerce_date_like(out["pub_date"])
        inv = rep_dt.notna() & pub_dt.notna() & (pub_dt < rep_dt)
        pit_nullified = int(inv.sum())
        if pit_nullified:
            is_pub_dt = pd.api.types.is_datetime64_any_dtype(out["pub_date"])
            out.loc[inv, "pub_date"] = pd.NaT if is_pub_dt else None

    deduped = 0
    if {"symbol", "report_date"}.issubset(out.columns):
        before = len(out)
        if "pub_date" in out.columns:
            out["_sort_pub"] = _coerce_date_like(out["pub_date"])
            out = out.sort_values(
                ["symbol", "report_date", "_sort_pub"],
                kind="mergesort",
                na_position="first",
            )
            out = out.drop_duplicates(subset=["symbol", "report_date"], keep="last")
            out = out.drop(columns=["_sort_pub"])
        else:
            out = out.drop_duplicates(subset=["symbol", "report_date"], keep="last")
        out = out.reset_index(drop=True)
        deduped = before - len(out)
    return out, {"pit_nullified": pit_nullified, "duplicates_removed": deduped}


def repair_dividend(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    out = df.copy()
    pit_nullified = 0
    if "report_date" in out.columns and "announce_date" in out.columns:
        rep_dt = _coerce_date_like(out["report_date"])
        ann_dt = _coerce_date_like(out["announce_date"])
        inv = rep_dt.notna() & ann_dt.notna() & (ann_dt < rep_dt)
        pit_nullified = int(inv.sum())
        if pit_nullified:
            out.loc[inv, "announce_date"] = (
                pd.NaT if pd.api.types.is_datetime64_any_dtype(out["announce_date"]) else None
            )
    return out, {"pit_nullified": pit_nullified}


def repair_non_positive_ohl(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    if "close" not in df.columns:
        return df, {"ohl_nullified": 0}
    out = df.copy()
    valid_close = pd.to_numeric(out["close"], errors="coerce").gt(0)
    fixed = 0
    for col in ("open", "high", "low"):
        if col in out.columns:
            vals = pd.to_numeric(out[col], errors="coerce")
            bad = valid_close & vals.le(0)
            if bad.any():
                out.loc[bad, col] = float("nan")
                fixed += int(bad.sum())
    return out, {"ohl_nullified": fixed}


REPAIR_FNS = {
    "stock_valuation": repair_stock_valuation,
    "shareholder": repair_shareholder,
    "dividend": repair_dividend,
    "convert_bond_hist": repair_non_positive_ohl,
    "commodity_futures_daily": repair_non_positive_ohl,
}


def repair_lake(
    lake_root: str | Path,
    *,
    datasets: tuple[str, ...] = SUPPORTED_DATASETS,
    apply: bool = False,
) -> dict[str, Any]:
    root = Path(lake_root)
    report: dict[str, Any] = {"lake_root": str(root), "apply": apply, "datasets": {}}
    for ds in datasets:
        if ds not in REPAIR_FNS:
            raise ValueError(f"Unsupported dataset for repair: {ds}")
        fn = REPAIR_FNS[ds]
        files = _iter_dataset_files(root, ds)
        ds_totals: dict[str, int] = {}
        files_changed = 0
        for path in files:
            table = pq.read_table(path)
            orig_schema = table.schema.remove_metadata()
            df = table.to_pandas()
            repaired, stats = fn(df)
            changed = any(v > 0 for v in stats.values())
            for k, v in stats.items():
                ds_totals[k] = ds_totals.get(k, 0) + int(v)
            if changed:
                files_changed += 1
                if apply:
                    # Ensure schema stays compatible when pub_date was missing before
                    write_schema = orig_schema if set(repaired.columns) == set(orig_schema.names) else None
                    _atomic_write_parquet(repaired, path, schema=write_schema)
        report["datasets"][ds] = {
            "files_scanned": len(files),
            "files_changed": files_changed,
            "totals": ds_totals,
        }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Repair historical FullA canonical hygiene anomalies.")
    parser.add_argument("--lake-root", required=True, help="Path to FullA lake root.")
    parser.add_argument(
        "--datasets",
        default=",".join(SUPPORTED_DATASETS),
        help="Comma-separated datasets to inspect/repair.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Atomically overwrite affected Parquet files (default is dry-run).",
    )
    args = parser.parse_args(argv)
    ds_list = tuple(d.strip() for d in args.datasets.split(",") if d.strip())
    result = repair_lake(args.lake_root, datasets=ds_list, apply=bool(args.apply))
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
