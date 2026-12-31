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
from scripts.fulla_evidence_audit import inspect_evidence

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


def _option_days(db, bars, stats):
    """Compare both physical options panels against the consumer's equity sessions."""
    db.read_parquet(bars, union_by_name=True).create_view("bars")
    db.read_parquet(stats, union_by_name=True).create_view("stats")
    required = {
        "bars": {"date", "ts_code", "volume"},
        "stats": {"date", "underlying_code", "total_volume", "put_volume", "call_volume", "pcr_volume"},
    }
    absent = {table: sorted(cols - set(db.table(table).columns)) for table, cols in required.items()}
    if any(absent.values()):
        return {"absent": absent, "issues": ["missing_option_columns"]}
    start = f"{demand.PROFILES['short-alpha-admission'].since}-01-01"
    rows = db.execute(
        f"""
        WITH calendar AS (SELECT DISTINCT d FROM reference_panel WHERE d >= ?::date),
        raw AS (
            SELECT {_date("date")} AS d, count(*) AS n, count(distinct ts_code) AS contracts,
                   sum(volume) AS volume, count(*) FILTER (WHERE isfinite(volume) AND volume >= 0) AS priced
              FROM bars GROUP BY 1
        ), published AS (
            SELECT {_date("date")} AS d, count(*) AS n, count(distinct underlying_code) AS labels,
                   sum(total_volume) AS volume,
                   count(*) FILTER (WHERE call_volume IS NULL OR put_volume IS NULL OR total_volume IS NULL
                      OR NOT isfinite(call_volume) OR NOT isfinite(put_volume)
                      OR call_volume < 0 OR put_volume < 0 OR call_volume+put_volume <> total_volume
                      OR (call_volume=0 AND pcr_volume IS NOT NULL)
                      OR (call_volume>0 AND (pcr_volume IS NULL OR NOT isfinite(pcr_volume)
                          OR abs(pcr_volume-put_volume/nullif(call_volume,0))>1e-6))) AS invalid
              FROM stats GROUP BY 1
        )
        SELECT d, raw.n, published.n, raw.n<>contracts OR raw.n<>priced,
               published.n<>labels, raw.volume<>published.volume, invalid
          FROM calendar LEFT JOIN raw USING(d) LEFT JOIN published USING(d) ORDER BY d
    """,
        [start],
    ).fetchall()
    checks = {
        "missing_bars": [str(r[0]) for r in rows if r[1] is None],
        "missing_stats": [str(r[0]) for r in rows if r[2] is None],
        "invalid_bars": [str(r[0]) for r in rows if r[3]],
        "invalid_stat_keys": [str(r[0]) for r in rows if r[4]],
        "volume_mismatch": [str(r[0]) for r in rows if r[5]],
        "invalid_ratios": [str(r[0]) for r in rows if r[6]],
    }
    return {
        "since": start,
        "expected": len(rows),
        "bar_sessions": len(rows) - len(checks["missing_bars"]),
        "stat_sessions": len(rows) - len(checks["missing_stats"]),
        "invalid_ratio_rows": sum(r[6] or 0 for r in rows),
        "issues": [k for k, v in checks.items() if v] if rows else ["no_reference_sessions"],
        **checks,
    }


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
        if all(parts.get(n) for n in ("stock_daily", "option_daily", "option_stats")):
            tables["option_stats"]["option_days"] = _option_days(
                db, paths("option_daily"), paths("option_stats")
            )
        inspect_evidence(db, tables, parts, paths)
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
            if table.get("evidence", {}).get("issues"):
                use["issues"].append("review_field_evidence")
            if table.get("option_days", {}).get("issues"):
                use["issues"].append("review_option_sessions")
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
