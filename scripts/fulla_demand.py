"""Plan shared inputs or audit one immutable FullA snapshot. No writes or provider calls."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import defaultdict
from datetime import date
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series
from scripts import fulla_backfill, fulla_supplement
from scripts.fulla_requirements import PROFILES, projections
from scripts.fulla_sessions import APIS
from scripts.fulla_snapshot import digest, partition_stats
from scripts.routine_update import WEEKLY_EXTRA_DATASETS

# Sparse events, monthly index rebalances and sample feeds have different denominators.
DAILY_PANELS = {
    "stock_daily",
    "stock_valuation",
    "adj_factor",
    "daily_basic",
    "stk_limit_price",
    "index_daily",
    "money_flow",
    "etf_hist",
    "option_stats",
}
NULLABLE_DATES = {"out_date", "delist_date"}


def plan(projects=None, datasets=None, *, required_only=False):
    consumers, tables = projections(projects, datasets, required_only=required_only)
    names = set(tables)
    supplements = sorted(names.intersection(fulla_supplement.planned("weekly")))
    trial = fulla_supplement.trial_plan(supplements) if supplements else []
    return {
        "mode": "plan",
        "projects": consumers,
        "tables": tables,
        "routes": {
            "primary_replay": sorted(names.intersection(APIS)),
            "disclosure_trial": sorted(names.intersection(WEEKLY_EXTRA_DATASETS)),
            "supplement_trial": supplements,
            "trial_with_dependencies": trial,
            "affected_views": fulla_supplement.affected_views(names),
            "backfill_supported": sorted(names.intersection(fulla_backfill.ALL_TABLES)),
        },
    }


def _days(path, name):
    pf = pq.ParquetFile(path)
    if name == "trading_calendar":
        cal = pf.read(columns=["date", "is_trading_day"]).to_pandas()
        flags = cal.is_trading_day.astype("string").str.lower()
        if not flags.isin(["1", "true", "1.0", "0", "false", "0.0"]).all():
            raise ValueError("Invalid session flag")
        values = cal.date[flags.isin(["1", "true", "1.0"])]
    else:
        values = pc.unique(pf.read(columns=["date"]).column(0)).to_pandas()
    parsed = parse_date_series(values, errors="raise")
    if parsed.isna().any():
        raise ValueError(f"Invalid dates in {name}")
    return set(parsed.dt.date)


def _inspect(root, part, fields):
    folder = root / part["path"]
    path = folder / "data.parquet"
    for file in (path, folder / "_COMMITTED"):
        if not file.resolve().is_relative_to(root.resolve()):
            raise ValueError("Partition outside the lake")
    checksum = digest(path)
    if "v_" + checksum[:24] != part["version_id"] or (folder / "_COMMITTED").read_text().strip() != checksum:
        raise ValueError(f"Corrupt partition: {part['path']}")
    stats = partition_stats(path, fields)
    if not stats["rows"]:
        raise ValueError(f"Empty FullA partition: {part['path']}")
    name = part["dataset"]
    days = (
        _days(path, name)
        if name in DAILY_PANELS | {"trading_calendar"} and "date" not in stats["absent"]
        else set()
    )
    if (
        name in DAILY_PANELS
        and part["partition_value"] != "all"
        and any(str(d.year) != part["partition_value"] for d in days)
    ):
        raise ValueError(f"Wrong year for {name}")
    return stats, days


def _index(doc, receipt):
    sid = doc["snapshot_id"]
    if doc["status"] != "COMMITTED" or not doc["partitions"]:
        raise ValueError("Not a committed FullA snapshot")
    if receipt.get("snapshot") != sid:
        raise ValueError("Receipt belongs to a different snapshot")
    rows = doc["metadata"]["rows"]
    if {k: v["rows"] for k, v in receipt["coverage"].items() if v["rows"]} != rows:
        raise ValueError("Receipt row totals differ from snapshot")
    parts = defaultdict(dict)
    for p in doc["partitions"]:
        name, year, version = p["dataset"], p["partition_value"], p["version_id"]
        if (
            not re.fullmatch(r"[a-z][a-z0-9_]*", name)
            or not re.fullmatch(r"all|[0-9]{4}", year)
            or not re.fullmatch(r"v_[a-f0-9]{24}", version)
            or p["path"] != f"canonical/dataset={name}/partition={year}/version={version}"
            or year in parts[name]
        ):
            raise ValueError("Invalid or duplicated FullA partition")
        parts[name][year] = p
    if set(parts) != set(rows) or any(type(n) is not int or n <= 0 for n in rows.values()):
        raise ValueError("Snapshot inventory mismatch")
    return parts


def audit(report, doc, manifest, *, root=None):
    """Reuse reported counts when available. Physical checks re-read columns and session dates."""
    if manifest["v2_snapshot_id"] != doc["snapshot_id"]:
        raise ValueError("Manifest belongs to a different snapshot")
    receipt = manifest["routine"]
    parts = _index(doc, receipt)
    through = date.fromisoformat(receipt["through"])
    report.update(
        mode="inventory" if root is None else "physical",
        snapshot=doc["snapshot_id"],
        through=through.isoformat(),
    )
    recorded = doc["metadata"].get("field_counts")
    report["field_evidence"] = "parquet" if root else ("snapshot" if recorded is not None else "unknown")
    dates = defaultdict(set)
    tables = report["tables"]
    if root is not None and DAILY_PANELS.intersection(tables) and "trading_calendar" not in tables:
        for part in parts["trading_calendar"].values():
            _, days = _inspect(root, part, ["date", "is_trading_day"])
            dates["trading_calendar"].update(days)
    for name, table in tables.items():
        info = receipt["coverage"].get(name, {})
        table.update(
            rows=info.get("rows", 0),
            state=info.get("state", "not_published"),
            latest=info.get("latest"),
            scope=info.get("scope"),
            years=sorted(parts[name]),
        )
        if not table["rows"] or (root is None and recorded is None):
            continue
        table["partitions"] = {}
        contract = DEFAULT_CONTRACTS.get(name)
        aliases = {
            f.name: [alias for alias in f.aliases if alias not in contract.field_names]
            for f in contract.fields if f.name in table["fields"] and f.aliases
        }
        extra = {alias for names in aliases.values() for alias in names}
        for year, part in sorted(parts[name].items()):
            if root is None:
                cached = recorded[part["path"]]
                counts = cached["non_null"]
                if cached["rows"] <= 0 or any(
                    type(n) is not int or not 0 <= n <= cached["rows"] for n in counts.values()
                ):
                    raise ValueError(f"Invalid field counts for {name}")
                stats = {
                    "rows": cached["rows"],
                    "non_null": {f: counts[f] for f in table["fields"] if f in counts},
                    "absent": sorted(set(table["fields"]) - counts.keys()),
                }
            else:
                stats, days = _inspect(root, part, [*table["fields"], *sorted(extra)])
                dates[name].update(days)
                counts = dict(stats["non_null"])
                for alias in extra:
                    stats["non_null"].pop(alias, None)
                stats["absent"] = sorted(set(stats["absent"]) - extra)
            # Preserve physical statistics. Match DataClient's legacy columns for
            # consumer availability without adding potentially overlapping counts.
            for field, names in aliases.items():
                evidence = {a: counts[a] for a in names if a in counts}
                if evidence:
                    stats.setdefault("alias_non_null", {})[field] = evidence
            table["partitions"][year] = stats
        if sum(s["rows"] for s in table["partitions"].values()) != table["rows"]:
            raise ValueError(f"Physical row count mismatch for {name}")
        if dates[name]:
            table.update(first=str(min(dates[name])), last=str(max(dates[name])), sessions=len(dates[name]))

    calendar = sorted(d for d in dates["trading_calendar"] if d <= through)
    for project, consumer in report["projects"].items():
        profile = PROFILES[project]
        for name, use in consumer["uses"].items():
            table = tables[name]
            info = receipt["coverage"].get(name, {})
            issues = use["issues"] = []
            if not table["rows"]:
                issues.append("not_published")
                continue
            if table["state"] not in {"ok", "checked", "cached", "not_due"}:
                issues.append(table["state"])
            if info.get("freshness") in {"stale", "unknown"}:
                issues.append(info["freshness"])
            if name in receipt.get("wide_retry", []):
                issues.append("pending_retry")
            if name in DAILY_PANELS:
                if profile.since and "all" not in table["years"]:
                    missing = [
                        y for y in range(profile.since, through.year + 1) if str(y) not in table["years"]
                    ]
                    if missing:
                        issues.append("missing_years")
                        use["missing_years"] = missing
                if root is not None:
                    expected = calendar[-profile.sessions :] if profile.sessions else calendar
                    if profile.since:
                        expected = [d for d in expected if d.year >= profile.since]
                    elif not profile.sessions and dates[name]:
                        expected = [d for d in expected if d >= min(dates[name])]
                    if (
                        not expected
                        or expected[-1] != through
                        or (profile.sessions and len(expected) < profile.sessions)
                        or (profile.since and expected[0].year > profile.since)
                    ):
                        issues.append("insufficient_calendar")
                    missing_days = sorted(set(expected) - dates[name])
                    if missing_days:
                        issues.append("missing_sessions")
                        use["missing_sessions"] = [str(d) for d in missing_days]
            for year, stats in table.get("partitions", {}).items():
                if name in DAILY_PANELS and profile.since and year != "all" and int(year) < profile.since:
                    continue
                for field in use["fields"]:
                    evidence = stats.get("alias_non_null", {}).get(field, {})
                    lower_bound = max([stats["non_null"].get(field, 0), *evidence.values()])
                    if field in stats["absent"] and not evidence:
                        issues.append(f"{year}.{field}:absent")
                    elif not lower_bound and field not in NULLABLE_DATES:
                        issues.append(f"{year}.{field}:all_null")
                    elif field in {"pub_date", "announce_date", "ann_date"} and (
                        lower_bound < stats["rows"]
                    ):
                        issues.append(f"{year}.{field}:undated_rows")
    return report


def summary(report):
    yield f"{report['mode']} {report.get('snapshot', '')} · {len(report['tables'])} datasets"
    if "field_evidence" in report:
        yield f"Field evidence · {report['field_evidence']}"
    for project, consumer in report["projects"].items():
        uses = consumer["uses"]
        issues = [f"{n} ({', '.join(u['issues'])})" for n, u in uses.items() if u.get("issues")]
        yield f"{project} · {len(uses)} 张表 · {consumer['history']}"
        if issues:
            yield "  review " + " / ".join(issues)
        if consumer["gaps"]:
            yield "  separate checks " + " / ".join(consumer["gaps"])
    for route in ("primary_replay", "disclosure_trial", "supplement_trial", "backfill_supported"):
        if report["routes"][route]:
            yield f"{route}  " + ",".join(report["routes"][route])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--projects", help="Comma-separated project names")
    parser.add_argument("--datasets", help="Restrict to these consumer datasets")
    parser.add_argument("--required-only", action="store_true")
    parser.add_argument("--root", type=Path, help="FullA root. Omit to print only the plan")
    parser.add_argument("--inventory", action="store_true", help="Check manifests only, no Parquet reads")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    if args.inventory and not args.root:
        parser.error("--inventory requires --root")

    def names(raw):
        return list(dict.fromkeys(n.strip() for n in raw.split(","))) if raw is not None else None

    try:
        report = plan(names(args.projects), names(args.datasets), required_only=args.required_only)
        if args.root:
            root = args.root
            sid = (root / "snapshots/CURRENT").read_text().strip()
            if not re.fullmatch(r"snap_[0-9]{14}_[a-f0-9]{10}", sid):
                raise ValueError("Invalid FullA pointer")
            raw = (root / "snapshots" / f"{sid}.json").read_bytes()
            doc = json.loads(raw)
            if doc["snapshot_id"] != sid:
                raise ValueError("Snapshot does not match CURRENT")
            report["snapshot_sha256"] = hashlib.sha256(raw).hexdigest()
            audit(
                report,
                doc,
                json.loads((root / "manifest.json").read_bytes()),
                root=None if args.inventory else root,
            )
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.error(str(exc))
    print(
        json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False)
        if args.json
        else "\n".join(summary(report))
    )
    return 2 if any(u.get("issues") for c in report["projects"].values() for u in c["uses"].values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
