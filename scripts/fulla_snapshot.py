"""Import an immutable FullA shard set into a portable v2 snapshot, one bucket at a time.

The compatibility archive has extra columns, irregular date splits and legitimate
null dates. Never drop a column, deduplicate revisions or discard undated rows.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pyarrow.parquet as pq

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.ingestion import IngestionService
from qdata.providers import FieldState


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def partition_stats(path: Path, fields=None):
    """Count physical values using row-group statistics, projecting only when unavailable."""
    pf = pq.ParquetFile(path)
    present = set(pf.schema_arrow.names)
    if fields is None:
        fields = present
    counts = {}
    for field in sorted(present.intersection(fields)):
        index = pf.schema_arrow.get_field_index(field)
        counts[field] = 0
        for group in range(pf.num_row_groups):
            column = pf.metadata.row_group(group).column(index)
            if column.path_in_schema != field:
                raise ValueError("Expected flat FullA columns")
            stats = column.statistics
            if stats is None or not stats.has_null_count:
                values = pf.read_row_group(group, columns=[field]).column(0)
                counts[field] += len(values) - values.null_count
            else:
                counts[field] += column.num_values - stats.null_count
    return {"rows": pf.metadata.num_rows, "non_null": counts, "absent": sorted(set(fields) - present)}


def inventory(source: Path) -> tuple[dict[str, list[str]], dict[str, str], dict[str, int]]:
    groups: dict[str, list[str]] = defaultdict(list)
    hashes: dict[str, str] = {}
    counts: dict[str, int] = defaultdict(int)
    for file in sorted(source.rglob("*.parquet")):
        rel = file.relative_to(source)
        if any(x.startswith((".", "_")) for x in rel.parts):
            continue
        name = rel.parts[1].removesuffix(".parquet")
        DEFAULT_CONTRACTS.get(name)
        groups[name].append(str(file))
        hashes[rel.as_posix()] = digest(file)
        counts[name] += pq.read_metadata(file).num_rows
    if not groups:
        raise ValueError("No source shards")
    return groups, hashes, counts


def read_manifest(root: Path, sid: str) -> dict[str, Any]:
    return dict(json.loads((root / "snapshots" / f"{sid}.json").read_text(encoding="utf-8")))


def _dataset_of(relpath: str) -> str:
    return relpath.split("/")[1].removesuffix(".parquet")


def build(
    root: Path,
    source: Path,
    *,
    minimum: int = 40,
    allow_replace: set[str] | None = None,
) -> str:
    groups, hashes, counts = inventory(source)
    if len(groups) < minimum:
        raise ValueError("Incomplete FullA archive")
    parent = Catalog(root, read_only=True).current_snapshot()
    base = read_manifest(root, parent) if parent else {}
    old = base.get("metadata", {}).get("fulla_files", {})
    if parent and not old:
        raise ValueError("Unexpected parent snapshot format")
    allowed = set(allow_replace) if allow_replace else set()
    mutated = [k for k, v in old.items() if hashes.get(k) != v]
    if any(_dataset_of(k) not in allowed for k in mutated):
        raise ValueError("Missing or modified existing FullA files")
    if parent and hashes == old:
        print("Identical inventory, reusing verified snapshot", parent, flush=True)
        return parent

    replaced = {_dataset_of(k) for k in mutated}
    changed = {_dataset_of(k) for k in hashes if k not in old} | replaced
    service = IngestionService(root)
    service.register_contracts()
    db = duckdb.connect()
    db.execute("SET threads=2")
    db.execute("SET memory_limit='3GB'")
    prior = {(p["dataset"], p["partition_value"]): p for p in base.get("partitions", [])}
    parts = [p for p in prior.values() if p["dataset"] not in changed]
    for name in sorted(changed):
        contract = DEFAULT_CONTRACTS.get(name)
        files = groups[name]
        view = db.read_parquet(files, union_by_name=True, hive_partitioning=False)
        col = contract.partition_spec
        # Split large panels by year. Keep sparse events, meta, macro and records
        # without a date together, including unresolved announcement dates.
        bucket = "'all'"
        if (
            col in ("date", "report_date")
            and col in view.columns
            and Path(files[0]).relative_to(source).parts[0] in ("daily", "quarterly")
        ):
            bucket = f"""coalesce(strftime(try_cast("{col}" as date), '%Y'), 'all')"""
        years = sorted(row[0] for row in view.project(f"{bucket} AS bucket").distinct().fetchall())
        if name in replaced:
            touched = set(years)
        else:
            added = [f for f in files if Path(f).relative_to(source).as_posix() not in old]
            delta = db.read_parquet(added, union_by_name=True, hive_partitioning=False)
            touched = {row[0] for row in delta.project(f"{bucket} AS bucket").distinct().fetchall()}
        total = 0
        print(f"Building {name} rows={counts[name]} buckets={len(years)}", flush=True)
        for year in years:
            if year not in touched and (name, year) in prior:
                part = prior[name, year]
                parts.append(part)
                total += pq.read_metadata(root / part["path"] / "data.parquet").num_rows
                continue
            subset = view.filter(f"{bucket}='{year}'")
            frame = subset.to_arrow_table().to_pandas()
            fields = pd.DataFrame(
                {
                    "field": list(frame.columns),
                    "state": FieldState.UNKNOWN_LEGACY.value,
                    "source_id": "fulla.parquet",
                }
            )
            result = service.materializer.materialize(
                name,
                year,
                frame,
                contract_version=contract.version,
                provenance={
                    "source": "fulla.parquet",
                    "provenance_state": FieldState.UNKNOWN_LEGACY.value,
                    "source_ids": ["fulla.parquet"],
                    "input_files": [Path(f).relative_to(source).as_posix() for f in files],
                },
                field_state=fields,
            )
            total += len(frame)
            del frame
            # Compare full multisets, including duplicates and nulls, before publishing.
            actual = db.read_parquet(result["data_path"], hive_partitioning=False)
            if (
                set(subset.columns) != set(actual.columns)
                or actual.count("*").fetchall()[0][0] != subset.count("*").fetchall()[0][0]
            ):
                raise ValueError(f"{name}/{year} shape changed")
            columns = ",".join('"' + c.replace('"', '""') + '"' for c in subset.columns)
            if subset.except_(actual.project(columns)).limit(1).fetchall():
                raise ValueError(f"{name}/{year} content changed")
            parts.append(
                {
                    "dataset": name,
                    "partition_value": year,
                    "version_id": result["version_id"],
                    "path": Path(result["path"]).resolve().relative_to(root.resolve()).as_posix(),
                }
            )
        if total != counts[name]:
            raise ValueError(f"Row mismatch for {name}")
    db.close()
    # Key counts by immutable version path, so adding a consumer is a manifest-only operation.
    # A legacy parent has no counts. Bootstrap it once, then read only changed Parquet footers.
    previous = base.get("metadata", {}).get("field_counts", {})
    field_counts = {}
    for part in parts:
        path = part["path"]
        folder = root / path
        if not folder.resolve().is_relative_to((root / "canonical").resolve()):
            raise ValueError("Non-portable partition")
        field_counts[path] = previous.get(path) or partition_stats(folder / "data.parquet")
    return service.catalog.create_snapshot(
        parts,
        expected_current=parent,
        metadata={
            "fulla_files": hashes,
            "rows": counts,
            "source": "FullA",
            "granularity": "year",
            "field_counts": field_counts,
        },
    )


def verify(root: Path, source: Path, *, minimum: int = 40) -> dict[str, Any]:
    catalog = Catalog(root, read_only=True)
    sid = catalog.current_snapshot()
    if not sid:
        raise ValueError("Missing snapshot")
    groups, hashes, counts = inventory(source)
    doc = read_manifest(root, sid)
    if len(groups) < minimum or hashes != doc["metadata"]["fulla_files"] or counts != doc["metadata"]["rows"]:
        raise ValueError("Snapshot source inventory changed")
    rows: dict[str, int] = defaultdict(int)
    for p in doc["partitions"]:
        folder = root / p["path"]
        if not folder.resolve().is_relative_to((root / "canonical").resolve()):
            raise ValueError("Non-portable partition")
        data = folder / "data.parquet"
        checksum = digest(data)
        if (folder / "_COMMITTED").read_text().strip() != checksum or p["version_id"] != "v_" + checksum[:24]:
            raise ValueError("Uncommitted or corrupt version")
        if json.loads((folder / "provenance.json").read_text())["checksum"] != checksum:
            raise ValueError("Provenance mismatch")
        rows[p["dataset"]] += pq.read_metadata(data).num_rows
    if rows != counts:
        raise ValueError("Per-table row count mismatch")
    checked = {}
    client = open_client(root, snapshot=sid)
    for name in ("stock_daily", "etf_hist", "adj_factor", "stock_valuation", "stk_limit_price", "money_flow"):
        if name not in groups:
            continue
        db = duckdb.connect()
        latest, n = (
            db.read_parquet(groups[name], union_by_name=True, hive_partitioning=False)
            .aggregate('"date",count(*)', '"date"')
            .order('"date" desc nulls last')
            .limit(1)
            .fetchall()[0]
        )
        db.close()
        day = str(latest)[:10]
        result = client.query(DataQuery(name, start=day, end=day, columns=("date",), all_revisions=True))
        if result.status != ResultStatus.COMPLETE or len(result.data) != n:
            raise ValueError(f"Read mismatch {name} {day}: {result.status} {len(result.data)} vs {n}")
        checked[name] = {"day": day, "rows": n}
    return {
        "snapshot": sid,
        "tables": len(rows),
        "partitions": len(doc["partitions"]),
        "files": len(hashes),
        "rows": sum(rows.values()),
        "by_table": dict(rows),
        "latest": checked,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["build", "verify"])
    parser.add_argument("root", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument(
        "--allow-replace",
        default="",
        help="Comma-separated dataset names allowed to replace existing shards",
    )
    args = parser.parse_args()
    src = args.source or args.root / "market_data"
    allow_replace = {x.strip() for x in args.allow_replace.split(",") if x.strip()} or None
    if args.mode == "build":
        snapshot = build(args.root, src, allow_replace=allow_replace)
        if build(args.root, src) != snapshot:
            raise ValueError("Non-idempotent snapshot")
    print(json.dumps(verify(args.root, src), sort_keys=True, allow_nan=False), flush=True)
