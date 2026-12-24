"""Null-rate scanning for all market data tables.

Usage:
    python -m qdata.data_quality.scan
    python -m qdata.data_quality.scan --table stock_daily
    python -m qdata.data_quality.scan --table stock_daily --latest-only
    python -m qdata.data_quality.scan --table financial_income --json
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any

import duckdb

from qdata.core.config import MARKET_DATA_DIR

logger = logging.getLogger(__name__)

DAILY_DIR = MARKET_DATA_DIR / "daily"
QUARTERLY_DIR = MARKET_DATA_DIR / "quarterly"

def _discover_table_locations() -> list[tuple[str, str]]:
    """Lazily discover table locations across all 5 lake layers from disk."""
    from qdata.data_quality._layout import discover_lake_tables

    return [(layer, tname) for layer, tname, _ in discover_lake_tables()]

ALL_TABLE_LOCATIONS = _discover_table_locations()


def _discover_tables() -> list[tuple[str, str]]:
    """Return [(layer, table_name), ...] for all tables found across all 5 lake layers."""
    return sorted(set(_discover_table_locations()))


def _partition_col(table_path: Path) -> str | None:
    from qdata.data_quality._layout import is_internal_or_backup

    if not table_path.is_dir():
        return None
    for d in table_path.iterdir():
        if d.is_dir() and not is_internal_or_backup(d) and "=" in d.name:
            return d.name.split("=", 1)[0]
    return None


def _list_partition_values(table_path: Path) -> list[str]:
    from qdata.data_quality._layout import is_internal_or_backup, natural_sort_key

    parts = []
    if not table_path.is_dir():
        return parts
    for d in table_path.iterdir():
        if d.is_dir() and not is_internal_or_backup(d) and "=" in d.name:
            parts.append(d.name.split("=", 1)[1])
    return sorted(parts, key=lambda v: natural_sort_key(Path(v)))


def _latest_partition_value(table_path: Path) -> str | None:
    parts = _list_partition_values(table_path)
    return parts[-1] if parts else None


def _collect_parquet_files(
    table_path: Path, partition_value: str | None = None
) -> list[Path]:
    """Collect all .parquet files under table_path, excluding rollback/temp/conflict files."""
    from qdata.data_quality._layout import is_internal_or_backup, list_table_parquet_files, natural_sort_key

    if partition_value:
        part_dir = table_path / f"{_partition_col(table_path)}={partition_value}"
        if not part_dir.exists():
            return []
        return sorted(
            (p for p in part_dir.glob("*.parquet") if not is_internal_or_backup(p)),
            key=natural_sort_key,
        )
    return list_table_parquet_files(table_path)


def _quote(s: str) -> str:
    return s.replace("\\", "\\\\").replace('"', '\\"')


def scan_table(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    layer: str,
    latest_only: bool = False,
) -> dict[str, Any]:
    """Return null-rate report for a single table."""
    from qdata.data_quality._layout import get_market_data_dir

    market_dir = get_market_data_dir()
    layer_root = market_dir / layer
    base_path = layer_root / table_name
    if not base_path.exists():
        single_file = layer_root / f"{table_name}.parquet"
        if single_file.exists():
            base_path = single_file
        else:
            from qdata.core.store.parquet import PartitionManager

            resolved_layer, resolved_loc, _ = PartitionManager(
                market_dir
            ).resolve_table_location(table_name, layer)
            if resolved_loc is not None and resolved_loc.exists():
                layer = resolved_layer
                base_path = resolved_loc
            else:
                return {"table": table_name, "layer": layer, "error": "path_not_found"}

    partition_col = _partition_col(base_path)
    partition_value: str | None = None

    if latest_only and partition_col:
        partition_value = _latest_partition_value(base_path)
        if not partition_value:
            return {"table": table_name, "layer": layer, "error": "no_partitions"}

    files = _collect_parquet_files(base_path, partition_value)
    if not files:
        return {"table": table_name, "layer": layer, "error": "no_files"}
    if latest_only and not partition_col:
        files = [files[-1]]
        partition_value = files[0].stem

    from qdata.core.store.duckdb import build_parquet_from_clause

    from_clause = build_parquet_from_clause(
        files, hive_partitioning=True, union_by_name=True
    )
    base_sql = f"SELECT * FROM {from_clause}"
    subquery_sql = f"({base_sql})"

    try:
        cols_df = con.execute(
            f"SELECT column_name FROM (DESCRIBE {base_sql}) ORDER BY column_name"
        ).fetchdf()
    except Exception as e:
        return {"table": table_name, "layer": layer, "error": str(e)}

    col_names = cols_df["column_name"].tolist()

    try:
        total_df = con.execute(f"SELECT count(*) as _cnt FROM {subquery_sql}").fetchdf()
        total = int(total_df["_cnt"].iloc[0])
    except Exception:
        total = 0

    if total == 0:
        return {
            "table": table_name,
            "layer": layer,
            "partition": partition_value or "all",
            "rows": 0,
            "columns": {},
        }

    null_checks = ", ".join(
        f'SUM(CASE WHEN "{_quote(c)}" IS NULL THEN 1 ELSE 0 END) AS "{_quote(c)}_null"'
        for c in col_names
    )
    null_sql = f"SELECT {null_checks} FROM {subquery_sql}"
    try:
        null_row = con.execute(null_sql).fetchone()
    except Exception as e:
        return {"table": table_name, "layer": layer, "error": f"null_query: {e}"}

    columns = {}
    for c, n in zip(col_names, null_row):
        pct = round(n / total * 100, 2) if total > 0 else 0.0
        columns[c] = {"null_count": int(n), "null_pct": pct}

    null_col_count = sum(1 for c, v in columns.items() if v["null_count"] > 0)

    schema_drift = _detect_schema_drift(con, files, col_names)

    result: dict[str, Any] = {
        "table": table_name,
        "layer": layer,
        "partition": partition_value or "all",
        "rows": total,
        "columns": columns,
        "summary": {
            "total_cols": len(col_names),
            "null_cols": null_col_count,
            "clean_cols": len(col_names) - null_col_count,
        },
    }
    if schema_drift:
        result["schema_drift"] = schema_drift
    return result


def _detect_schema_drift(
    con: duckdb.DuckDBPyConnection, files: list[Path], union_cols: list[str]
) -> dict[str, Any] | None:
    """Compare schemas across partitions; return drift info if differences found."""
    part_files: dict[str, list[Path]] = {}
    for f in files:
        parent = f.parent.name
        part_files.setdefault(parent, []).append(f)

    if len(part_files) < 2:
        return None

    from qdata.data_quality._layout import natural_sort_key

    parts = sorted(part_files, key=lambda v: natural_sort_key(Path(v)))
    if len(parts) <= 5:
        sampled_parts = parts
    else:
        sampled_parts = parts[:2] + parts[-2:] + [parts[len(parts) // 2]]
    schemas: dict[str, set[str]] = {}
    for p in sampled_parts:
        sample = part_files[p][0]
        try:
            df = con.execute(
                f"SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet('{str(sample.resolve()).replace(chr(39), chr(39) + chr(39))}'))"
            ).fetchdf()
            schemas[p] = set(df["column_name"].tolist())
        except Exception:
            continue

    if len(schemas) < 2:
        return None

    common = set.intersection(*schemas.values()) if schemas else set()
    drift_by_part = {}
    for p, cols in schemas.items():
        extra = cols - common
        if extra:
            drift_by_part[p] = {"extra_cols": sorted(extra)}

    if not drift_by_part:
        return None

    all_union = set(union_cols)
    missing_from_union = all_union - common
    return {
        "partitions_compared": len(schemas),
        "common_cols": len(common),
        "drift": drift_by_part,
        "cols_missing_from_some_partitions": sorted(missing_from_union)
        if missing_from_union
        else None,
    }


def print_report(results: list[dict[str, Any]], json_output: bool = False) -> None:
    if json_output:
        print(json.dumps(results, indent=2, ensure_ascii=False))
        return

    for r in results:
        layer = r.get("layer", "")
        table = r.get("table", "")
        partition = r.get("partition", "all")
        rows = r.get("rows", 0)
        err = r.get("error")

        header = f"{'─' * 70}"
        if err:
            print(f"\n{header}")
            print(f"  {table} [{layer}] — ❌ {err}")
            print(header)
            continue

        cols = r.get("columns", {})
        summary = r.get("summary", {})
        total = rows
        drift = r.get("schema_drift")

        print(f"\n{header}")
        print(f"  📊 {table} [{layer}]  partition={partition}  rows={total:,}")
        print(
            f"  ✅ {summary.get('clean_cols', 0)}/{summary.get('total_cols', 0)} cols 0% null"
        )
        if drift:
            print(
                f"  ⚠️  Schema drift detected across {drift['partitions_compared']} partitions"
            )
            for part, info in drift.get("drift", {}).items():
                extra = info.get("extra_cols", [])
                if extra:
                    print(f"      partition {part}: +{extra}")
            if drift.get("cols_missing_from_some_partitions"):
                print(
                    f"      columns missing from some partitions: {drift['cols_missing_from_some_partitions']}"
                )
        print(header)

        if not cols:
            print("  (no columns)")
            continue

        sorted_cols = sorted(cols.items(), key=lambda x: x[1]["null_pct"], reverse=True)
        print(f"  {'Column':<35} {'Nulls':>10} {'Null%':>8}  Bar")
        print(f"  {'-' * 35} {'-' * 10} {'-' * 8}  {'-' * 20}")

        for col_name, info in sorted_cols:
            n = info["null_count"]
            pct = info["null_pct"]
            bar = "█" * int(pct / 5) + "░" * (20 - int(pct / 5))
            if n == 0:
                print(f"  {col_name:<35} {'-':>10} {'0.00%':>8}  {'░' * 20}")
            else:
                print(f"  {col_name:<35} {n:>10,} {pct:>7.2f}%  {bar}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Scan null rates across all market data tables."
    )
    parser.add_argument(
        "--table", type=str, default=None, help="Scan a specific table only"
    )
    parser.add_argument(
        "--latest-only", action="store_true", help="Only scan the latest partition"
    )
    parser.add_argument("--json", action="store_true", help="Output JSON format")
    from qdata.data_quality._layout import LAKE_LAYERS

    parser.add_argument(
        "--layer",
        type=str,
        choices=list(LAKE_LAYERS),
        default=None,
        help="Filter by layer (daily, quarterly, event, macro, meta)",
    )
    args = parser.parse_args()

    con = duckdb.connect(database=":memory:")

    try:
        if args.table:
            if args.layer is not None:
                tables = [(args.layer, args.table)]
            else:
                discovered = _discover_tables()
                matched = [(lay, t) for lay, t in discovered if t == args.table]
                if not matched:
                    print(
                        f"Table '{args.table}' not found in any lake layer ({', '.join(LAKE_LAYERS)})",
                        file=sys.stderr,
                    )
                    return 1
                tables = matched
        else:
            tables = _discover_tables()

        if args.layer:
            tables = [(lay, t) for lay, t in tables if lay == args.layer]

        if not tables:
            print("No tables found.", file=sys.stderr)
            return 1

        results = []
        for layer, table_name in tables:
            r = scan_table(con, table_name, layer, latest_only=args.latest_only)
            results.append(r)

        print_report(results, json_output=args.json)

    finally:
        con.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
