"""Exercise refresh and materialization against disposable Drive samples."""

import argparse
import json
import os
import re
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import TushareProvider
from scripts import fulla_coverage, fulla_cycle, fulla_snapshot, fulla_status, fulla_supplement


def parse_datasets(value):
    names = [name.strip() for name in value.split(",")]
    fulla_supplement.trial_plan(names)
    return list(dict.fromkeys(names))


def parse_disclosures(value):
    names = list(dict.fromkeys(name.strip() for name in value.split(",")))
    if not names or set(names) - set(fulla_cycle.WEEKLY_EXTRA_DATASETS):
        raise ValueError("Invalid disclosure names")
    return names


def scope(datasets, disclosures):
    parents = fulla_supplement.trial_plan(datasets) if datasets else []
    reports = parse_disclosures(",".join(disclosures)) if disclosures else []
    if not parents and not reports:
        raise ValueError("Empty trial scope")
    return list(dict.fromkeys([*reports, *parents]))


def sample_files(files, datasets, disclosures=None):
    """Select the same sample locally and on the runner, including old single-file tables."""
    plan = set(scope(datasets, disclosures))
    wanted = plan | {"stock_daily", "trading_calendar"}
    if plan.intersection(fulla_supplement.NEWS):
        wanted.update({"news_flash", "news_raw", "stock_news"})
    selected = {}
    for path in files:
        if not re.fullmatch(r"[a-z]\w*/[a-z]\w*(?:/[A-Za-z0-9][\w.-]*)?\.parquet", path):
            raise ValueError(f"Invalid FullA shard path: {path!r}")
        name = path.split("/")[1].removesuffix(".parquet")
        if name in wanted:
            selected[path] = name

    # The daily archive also contains large monthly shards. When only the
    # reference date is needed one recent daily shard suffices.
    stock = [path for path, name in selected.items() if name == "stock_daily"]
    days = [path for path in stock if re.search(r"/\d{4}_\d{2}_\d{2}\.parquet$", path)]
    if days:
        latest = max(days)
        year = int(Path(latest).stem[:4])
        selected = {
            path: name
            for path, name in selected.items()
            if name not in fulla_coverage.APIS
            or not re.match(r"\d{4}", Path(path).stem)
            or int(Path(path).stem[:4]) >= year - 1
        }
        if "stock_daily" not in plan and "etf_option_iv_surface" not in plan:
            for path in stock:
                if path != latest and Path(path).stem[:7] <= Path(latest).stem[:7]:
                    selected.pop(path, None)
    if not {"stock_daily", "trading_calendar"} <= set(selected.values()):
        raise ValueError("Missing stock_daily or trading_calendar reference sample")
    return sorted(selected)


def trial(root, mode="weekly", datasets=None, manifest=None, *, disclosures=None, announcement_date=None):
    if announcement_date and not disclosures:
        raise ValueError("Specify financial tables for an announcement date")
    if datasets is None and disclosures is None:
        return _run(root, root, mode)
    datasets = datasets or []
    source = root / "market_data"
    if manifest is None:
        files = [
            p.relative_to(source).as_posix()
            for p in source.rglob("*.parquet")
            if not any(x.startswith((".", "_")) for x in p.relative_to(source).parts)
        ]
    else:
        if manifest.get("status") != "COMMITTED" or not manifest.get("snapshot_id"):
            raise ValueError("Expected a committed FullA sample manifest")
        files = manifest["metadata"]["fulla_files"]
    # Never append to the input shards or advance an existing CURRENT for a partial trial.
    with TemporaryDirectory() as tmp:
        stage = Path(tmp)
        for rel in sample_files(files, datasets, disclosures):
            target = stage / "market_data" / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / rel, target)
            if manifest is not None and fulla_snapshot.digest(target) != files[rel]:
                raise ValueError(f"FullA sample checksum mismatch: {rel}")
        return _run(stage, root, mode, datasets, manifest, disclosures, announcement_date)


def _seat_counts(prior, incoming):
    """Count candidates per disputed row, without assigning historical seats."""
    from scripts.fulla_seats import DETAIL, MONEY

    keys = list(incoming.index.names)
    sizes = incoming.groupby(level=keys, dropna=False).size()
    old_sizes = prior.groupby(level=keys, dropna=False).size().reindex(sizes.index, fill_value=0)
    pairs = (
        prior.assign(_old=range(len(prior)))
        .reset_index()
        .merge(incoming.assign(_new=range(len(incoming))).reset_index(), on=keys, suffixes=("", "_new"))
    )

    def candidates(mask):
        hits = pairs.loc[mask, ["_old", "_new"]]
        counts = hits._new.value_counts()
        return {
            "none": len(incoming) - len(counts),
            "one": int(counts.eq(1).sum()),
            "multiple": int(counts.gt(1).sum()),
            "one_to_one": int((~hits._old.duplicated(keep=False) & ~hits._new.duplicated(keep=False)).sum()),
        }

    # Missing sides are never equal to zero. Count a separate set
    # of candidates that agree with all recorded amounts and seat details.
    exact = pairs[MONEY].notna().all(axis=1)
    compatible = pairs[MONEY].notna().sum(axis=1).ge(2) & pairs[MONEY].fillna(0).ne(0).any(axis=1)
    for col in MONEY + DETAIL:
        same = pairs[col].eq(pairs[col + "_new"]).fillna(False)
        if col in MONEY:
            exact &= same
        compatible &= pairs[col].isna() | same
    return {
        "groups": len(sizes),
        "old_rows": len(prior),
        "review_rows": len(incoming),
        "old_larger_groups": int(old_sizes.gt(sizes).sum()),
        "new_larger_groups": int(old_sizes.lt(sizes).sum()),
        "missing_old": {col: int(prior[col].isna().sum()) for col in DETAIL + MONEY},
        "missing_new": {col: int(incoming[col].isna().sum()) for col in DETAIL + MONEY},
        "exact_amount_candidates": candidates(exact),
        "compatible_seat_candidates": candidates(compatible),
    }


def review_counts(root, source, name, item):
    """Measure unresolved discrepancies before the temporary shards disappear.

    Return aggregate counts only. Never include payloads or security identifiers.
    """
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    stats = {}
    if item.get("ambiguous_review_file"):
        rows = pd.read_parquet(root / item["ambiguous_review_file"])
        groups = rows.groupby(keys, dropna=False)
        counts = groups.nunique(dropna=True).gt(1).sum()
        stats["ambiguous_groups"] = len(groups)
        stats["disputed_metrics"] = {k: int(n) for k, n in counts.items() if n}
    if not item.get("review_file") or not item.get("existing_key_changes"):
        return stats
    rows = pd.read_parquet(root / item["review_file"])
    fields = [c for c in item.get("changed_fields", {}) if c in rows and c not in keys]
    if name in fulla_coverage.REPLAY_GROUPS:
        keys = sorted(fulla_coverage.REPLAY_GROUPS[name])
        fields = [c for c in fulla_coverage.replay_metrics(name) if c in rows]
    if not fields:
        return stats
    columns = fields
    if name == "dragon_tiger_detail":
        from scripts.fulla_seats import DETAIL, MONEY

        columns = MONEY + DETAIL
    source_rows = []
    current = fulla_coverage.keys_for(rows, keys)
    for path in fulla_coverage.files_for(source, name):
        schema = pq.read_schema(path)
        if not set(keys) <= set(schema.names):
            continue
        cols = [*keys, *(c for c in columns if c in schema.names)]
        filters = None
        for field in keys:
            if field.endswith("date") and str(schema.field(field).type).startswith("date"):
                days = pd.to_datetime(rows[field], errors="coerce").dt.date.dropna()
                if len(days) == len(rows):
                    filters = [(field, ">=", days.min()), (field, "<=", days.max())]
                    break
        old = pd.read_parquet(path, columns=cols, filters=filters)
        old.index = fulla_coverage.keys_for(old, keys)
        source_rows.append(old.loc[old.index.isin(current), cols].reindex(columns=columns))
    if not source_rows:
        return stats
    prior = pd.concat(source_rows)
    if name == "dragon_tiger_detail":
        stats["seats"] = _seat_counts(prior, rows.reindex(columns=columns).set_index(current))
    stats["no_match"] = int((~current.isin(prior.index)).sum())
    unique = prior.loc[~prior.index.duplicated(keep=False)]
    hit = current.isin(unique.index) & ~current.duplicated(keep=False)
    stats["unique_pairs"] = int(hit.sum())
    previous = unique.reindex(current[hit]).reset_index(drop=True)
    incoming = rows.loc[hit].reset_index(drop=True)
    details = {}
    for col in fields:
        x, y = incoming[col], previous[col]
        summary = {
            "missing_old": int((x.notna() & y.isna()).sum()),
            "missing_new": int((x.isna() & y.notna()).sum()),
            "equal": int(x.eq(y).sum()),
        }
        if pd.api.types.is_numeric_dtype(x) and pd.api.types.is_numeric_dtype(y):
            for factor in (-1, 100, 10000, 0.01, 0.0001):
                count = (x.ne(0) & x.eq(y * factor)).sum()
                if count:
                    summary[str(factor)] = int(count)
        details[col] = summary
    stats["metrics"] = details
    return stats


def _unit_preview(root, mode, datasets, end, now):
    """Replay only archive-derived views in an already disposable, verified trial."""

    def offline(*args, **kwargs):
        raise RuntimeError("Unexpected provider request in unit preview")

    start = end - timedelta(days=fulla_supplement.LOOKBACK[mode])
    source = root / "market_data"
    preview = {"start": str(start), "through": str(end), "snapshot_verified": False}
    phase = "enrich_history"
    try:
        from scripts.fulla_metrics import enrich_history

        # Only link files inside the temporary trial. enrich_history writes by atomic
        # replacement, so we can discard all incidental fills in the parent tables.
        work = shutil.copytree(source, root / "unit-sample", copy_function=os.link)
        metrics = enrich_history(work, start, end)
        preview["metrics"] = {}
        for item in metrics:
            name = item["table"]
            if name not in datasets:
                continue
            preview["metrics"][name] = {
                field: item[field]
                for field in (
                    "unit_verified_rows",
                    "converted_rows",
                    "unverified_unit_rows",
                    "unit_evidence_counts",
                    "unit_unverified_reasons",
                )
            }
            for rel in item["replaced_files"]:
                os.replace(work / rel, source / rel)

        phase = "rerun"
        rerun = fulla_supplement.update(source, end, mode, now, call=offline, datasets=datasets)
        preview["rerun"] = {
            name: {
                key: rerun[name][key]
                for key in ("state", "added", "held", "existing_key_changes", "changed_fields", "error")
                if key in rerun[name]
            }
            for name in datasets
        }
        phase = "snapshot"
        sid = fulla_snapshot.build(root, source, minimum=2, allow_replace=set(datasets))
        if sid != fulla_snapshot.build(root, source, minimum=2):
            raise ValueError("Repeat preview import produced another version")
        fulla_snapshot.verify(root, source, minimum=2)
        preview["snapshot_verified"] = True
    except Exception as exc:
        preview.update(failed_step=phase, error=fulla_supplement.error_kind(exc))
    return preview


def _run(root, output, mode, datasets=None, manifest=None, selected=None, announcement_date=None):
    source = root / "market_data"
    end = fulla_coverage.max_day(source, "stock_daily", "date")
    now = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    print("Reference", end)
    if datasets is None:
        disclosures = fulla_cycle.weekly(
            source,
            end,
            38 if mode == "monthly" else 16,
            TushareProvider(min_interval_sec=0.34, timeout=12, max_retries=2),
        )
        print("Reports", disclosures)
        result = fulla_supplement.update(source, end, mode, now, disclosures=disclosures)
        minimum = 40
    else:
        calendar = fulla_coverage.read(source, "trading_calendar", ["date", "is_trading_day"])
        opened = calendar.is_trading_day.astype(str).str.lower().isin({"1", "true", "1.0"})
        sessions = pd.to_datetime(calendar.date[opened].astype("string"), format="mixed").dt.date
        if not end or end > now or end.weekday() >= 5 or end not in set(sessions):
            raise ValueError("Unconfirmed stock_daily reference session")
        disclosures = {}
        if selected:
            if any(not fulla_coverage.files_for(source, name) for name in selected):
                raise ValueError("Missing financial reference sample")
            disclosures = fulla_cycle.weekly(
                source,
                end,
                38 if mode == "monthly" else 16,
                TushareProvider(min_interval_sec=0.34, timeout=12, max_retries=2),
                datasets=selected,
                announcement_date=announcement_date,
            )
        result = (
            fulla_supplement.update(
                source, end, mode, now, datasets=datasets, disclosures=disclosures, trial_seat_witness=True
            )
            if datasets
            else {}
        )
        minimum = 2  # reference session and calendar; absent targets go into trial.json
    baseline = fulla_snapshot.build(root, source, minimum=minimum)
    if baseline != fulla_snapshot.build(root, source, minimum=minimum):
        raise ValueError("Repeat import produced another version")
    verified = fulla_snapshot.verify(root, source, minimum=minimum)
    print("Sample verified", baseline, verified["tables"])
    rows = verified["by_table"]
    feed = {
        "through": str(end),
        "tables": {
            name: {"through": str(fulla_coverage.max_day(source, name, "date"))}
            for name in fulla_coverage.APIS
            if name in rows
        },
    }
    audit = fulla_coverage.coverage(source, feed, disclosures, result, rows)
    if datasets is not None:
        plan = scope(datasets, selected)
        audit = {name: audit[name] for name in plan}
        rows = {name: audit[name]["rows"] for name in plan}
        for name in set(plan).intersection(fulla_coverage.APIS):
            if rows[name] and audit[name]["latest"] != str(end):
                audit[name].update(state="partial", error="Reference session mismatch")
        for name in set(plan).intersection(fulla_coverage.WEEKLY_EXTRA_DATASETS):
            if rows[name] and audit[name]["freshness"] != "within_limit":
                audit[name].update(state="partial", error="Stale disclosure sample")
    report = {
        "mode": mode,
        "coverage": audit,
        "health": fulla_status.classify(audit),
        "review_counts": {
            name: review_counts(root, source, name, item)
            for name, item in audit.items()
            if item["state"] == "conflict"
        },
        "through": str(end),
        "weekly": disclosures,
        "supplement": result,
        "tables": rows,
    }
    if datasets is not None:
        report.update(
            requested=[*(selected or []), *datasets],
            announcement_date=str(announcement_date) if announcement_date else None,
            archived_inputs=sorted(set(audit) - set(result) - set(disclosures)),
            source_snapshot=manifest["snapshot_id"] if manifest else None,
        )
        if (
            manifest
            and root != output
            and not selected
            and datasets
            and set(datasets) <= {"market_spot", "block_deal_summary"}
            and any(audit[name]["state"] == "conflict" for name in datasets)
        ):
            report["unit_preview"] = _unit_preview(root, mode, datasets, end, now)
    (output / "trial.json").write_text(json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False))
    for name, info in result.items():
        if info["state"] in ("failed", "empty", "conflict"):
            print("Check", name, info)
    for name in ["financial_balance", "financial_cashflow"]:
        for path in (root / "disclosure_review" / name).glob("*.parquet"):
            data = pd.read_parquet(path)
            flags = data.get("_revision_flag", pd.Series(dtype=str))
            print(
                "Review",
                name,
                len(data),
                "flags",
                flags.value_counts().to_dict(),
                "differing fields",
                [k for k in data if data[k].nunique() > 1],
            )
    fulla_status.check(report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("mode", choices=("weekly", "monthly"), nargs="?", default="weekly")
    parser.add_argument("--datasets", help="Comma-separated supplement names; omit for a full trial")
    parser.add_argument("--disclosures", help="Comma-separated financial tables")
    parser.add_argument(
        "--announcement-date", type=date.fromisoformat, help="Single supplier announcement date"
    )
    parser.add_argument("--manifest", type=Path, help="Verify focused sample against this snapshot JSON")
    args = parser.parse_args()
    if args.manifest and args.datasets is None and not args.disclosures:
        parser.error("--manifest requires a scoped trial")
    try:
        names = parse_datasets(args.datasets) if args.datasets is not None else None
        reports = parse_disclosures(args.disclosures) if args.disclosures is not None else None
    except ValueError as exc:
        parser.error(str(exc))
    trial(
        args.root,
        args.mode,
        names,
        json.loads(args.manifest.read_text()) if args.manifest else None,
        disclosures=reports,
        announcement_date=args.announcement_date,
    )
