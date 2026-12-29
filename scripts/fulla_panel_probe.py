"""Sample dated daily_basic inputs against verified stock keys without building a candidate."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from scripts import fulla_baseline, fulla_demand
from scripts.fulla_backfill import TushareBackfillClient
from scripts.fulla_daily_basic import _covered, _fetch


def breakdown(expected, actual):
    if not expected.is_unique or expected.hasnans or not len(expected):
        raise ValueError("Invalid reference keys")
    common = actual.reindex(expected)
    groups = pd.Series(expected.str[-2:], index=expected)
    groups.loc[expected.str.fullmatch(r"(?:900\d{3}\.SH|200\d{3}\.SZ)")] = "B"
    missing = ~expected.isin(actual.index)
    invalid = ~(common.circ_mv.gt(0) & common.turnover_rate.ge(0) & common.turnover_rate_f.ge(0)).fillna(
        False
    )
    by_market = {}
    for market, keys in groups.groupby(groups):
        mask = expected.isin(keys.index)
        by_market[str(market)] = [
            len(keys),
            int((missing & mask).sum()),
            int((~missing & mask & invalid).sum()),
        ]
    return {
        "total": len(expected),
        "received": len(actual),
        "extra": int((~actual.index.isin(expected)).sum()),
        "valid": int((~invalid).sum()),
        "passed": bool(_covered(actual, expected)),
        "markets": by_market,
    }


def sample(root, parts, client):
    schema = {f.name: f.dtype for f in DEFAULT_CONTRACTS.get("daily_basic").fields}
    results = {}
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        for p in parts:
            _, days = fulla_demand._inspect(root, p, ["symbol", "date"])
            # First session of each month plus the last session in each yearly partition.
            sample_days = sorted(
                {**{d.strftime("%Y%m"): d for d in sorted(days, reverse=True)}, "last": max(days)}.values()
            )
            path = str(root / p["path"] / "data.parquet")
            for day in sorted(set(sample_days)):
                rows = db.execute(
                    "select symbol from read_parquet(?) where date::date=?", [path, day]
                ).fetchall()
                expected = pd.Index([r[0] for r in rows])
                point = breakdown(expected, _fetch(client, day, schema))
                results[str(day)] = point
                print(day, point, flush=True)
    if not results:
        raise ValueError("No stock reference in range")
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--files", type=Path)
    target.add_argument("--report", type=Path)
    args = parser.parse_args()
    doc, _, index, digest = fulla_baseline.inputs(args.root)
    parts = [p for k, p in sorted(index["stock_daily"].items()) if k == "all" or k >= "2016"]
    if not parts:
        raise ValueError("Missing reference partitions")
    if args.files:
        args.files.write_text(
            "".join(f"{p['path']}/{f}\n" for p in parts for f in ("_COMMITTED", "data.parquet"))
        )
        return
    results = sample(args.root, parts, TushareBackfillClient())
    report = {
        "snapshot": doc["snapshot_id"],
        "snapshot_sha256": digest,
        "columns": ["reference", "absent", "invalid"],
        "samples": results,
    }
    args.report.write_text(json.dumps(report, allow_nan=False))
    print(
        "Sampled", len(results), "sessions, below threshold", sum(not x["passed"] for x in results.values())
    )


if __name__ == "__main__":
    main()
