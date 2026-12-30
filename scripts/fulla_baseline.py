"""Check a fixed FullA snapshot. Report coverage exceptions without exporting market records."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

import duckdb

from qdata.contracts import DEFAULT_CONTRACTS
from scripts import fulla_demand as demand

PANELS = ("stock_daily", "daily_basic", "adj_factor", "money_flow", "stock_valuation", "stk_limit_price")


def inventory():
    report = demand.plan()
    policy = json.loads(Path(__file__).with_name("fulla_policy.json").read_text())
    if set(policy) != {t.name for t in DEFAULT_CONTRACTS.list()}:
        raise ValueError("Missing or obsolete FullA policy")
    for name, (batch, cadence) in policy.items():
        table = report["tables"].setdefault(name, {"required": [], "optional": []})
        table.update(
            batch=batch,
            priority=DEFAULT_CONTRACTS.get(name).metadata["legacy_priority"],
            target_cadence=cadence,
            fields=list(DEFAULT_CONTRACTS.get(name).field_names),
        )
    for name, consumer in report["projects"].items():
        profile = demand.PROFILES[name]
        consumer.update(since=profile.since, sessions=profile.sessions)
    return report


def inputs(root):
    sid = (root / "snapshots/CURRENT").read_text().strip()
    if not re.fullmatch(r"snap_[0-9]{14}_[a-f0-9]{10}", sid):
        raise ValueError("Invalid CURRENT")
    raw = (root / "snapshots" / f"{sid}.json").read_bytes()
    doc = json.loads(raw)
    manifest = json.loads((root / "manifest.json").read_bytes())
    if sid != doc["snapshot_id"] or sid != manifest["v2_snapshot_id"]:
        raise ValueError("Snapshot changed")
    parts = demand._index(doc, manifest["routine"])
    if set(parts) - inventory()["tables"].keys():
        raise ValueError("Unexpected contract")
    return doc, manifest, parts, hashlib.sha256(raw).hexdigest()


def _date(column):
    return f"""coalesce(try_cast(cast("{column}" as varchar) as date),
    try_strptime(cast("{column}" as varchar), '%Y%m%d')::date)"""


def _panel(db, paths):
    # Compare observed securities, not a survivorship-biased list of current listings.
    db.read_parquet(paths, union_by_name=True).create_view("source", replace=True)
    db.execute(f"""create or replace temp table observed as
       select {_date("date")} as d, trim(cast(symbol as varchar)) as s, count(*) as n
       from source group by 1,2""")
    if db.execute("select count(*) from observed where d is null or s is null or s=''").fetchall()[0][0]:
        raise ValueError("Invalid panel keys")


def inspect_keys(report, root, parts):
    def paths(name):
        return [str(root / item["path"] / "data.parquet") for item in parts[name].values()]

    tables = report["tables"]
    with duckdb.connect(config={"threads": 2, "memory_limit": "1800MB"}) as db:
        for name in PANELS:
            if not parts.get(name):
                continue
            _panel(db, paths(name))
            if name == "stock_daily":
                db.execute("create temp table reference_panel as select d,s from observed")
            if not parts.get("stock_daily"):
                continue
            rows = db.execute("""
                select d, count(r.s), count(o.s), count(*) filter(where o.s is null),
                       count(*) filter(where r.s is null), sum(coalesce(o.n-1,0))
                from reference_panel r full join observed o using(d,s) group by d order by d
                """).fetchall()
            # Extra symbols can include suspensions. Multiple rows may represent legitimate revisions.
            tables[name]["panel"] = {
                "reference": "stock_daily",
                "columns": ["day", "reference_keys", "observed_keys", "missing", "extra", "repeated"],
                "exceptions": [[str(day), *counts] for day, *counts in rows if any(counts[2:])],
                "missing": sum(r[3] for r in rows),
                "extra": sum(r[4] for r in rows),
                "repeated": sum(r[5] for r in rows),
            }
        for name, table in tables.items():
            pair = {"report_date", "pub_date"}
            if not pair.issubset(table["fields"]) or not parts.get(name):
                continue
            if any(pair.intersection(s["absent"]) for s in table["partitions"].values()):
                table["disclosure"] = {"missing_columns": True}
                continue
            db.read_parquet(paths(name), union_by_name=True).create_view("source", replace=True)
            counts = db.execute(f"""
                select count(*) filter(where r is null), count(*) filter(where p is null),
                       count(*) filter(where p < r)
                from (select {_date("report_date")} r, {_date("pub_date")} p from source)
                """).fetchall()[0]
            table["disclosure"] = dict(
                zip(("invalid_report", "invalid_publication", "reversed"), counts, strict=True)
            )


def baseline(root):
    doc, manifest, parts, digest = inputs(root)
    report = demand.audit(inventory(), doc, manifest, root=root)
    report["snapshot_sha256"] = digest
    inspect_keys(report, root, parts)
    for consumer in report["projects"].values():
        for name, use in consumer["uses"].items():
            table = report["tables"][name]
            if any(table.get("disclosure", {}).values()):
                use["issues"].append("review_disclosure_dates")
            if table.get("panel", {}).get("exceptions"):
                use["issues"].append("review_panel_history")
        consumer["review"] = {
            kind: sorted(n for n, u in consumer["uses"].items() if u["kind"] == kind and u["issues"])
            for kind in ("required", "optional")
        }
    if inputs(root)[3] != digest:
        raise ValueError("Snapshot changed during audit")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--files", type=Path)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if args.files:
        doc, _, _, _ = inputs(args.root)
        args.files.write_text(
            "".join(f"{p['path']}/{f}\n" for p in doc["partitions"] for f in ("_COMMITTED", "data.parquet"))
        )
    elif args.report:
        report = baseline(args.root)
        args.report.write_text(json.dumps(report, ensure_ascii=False, allow_nan=False))
        print(report["snapshot"], "through", report["through"], "tables", len(report["tables"]))
        for name, consumer in report["projects"].items():
            print(name, "required inputs for review", len(consumer["review"]["required"]))
    else:
        parser.error("specify --files or --report")


if __name__ == "__main__":
    main()
