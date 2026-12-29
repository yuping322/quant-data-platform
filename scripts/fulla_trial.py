"""Exercise refresh and materialization against disposable Drive samples."""

import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from qdata.providers import TushareProvider
from scripts import fulla_coverage, fulla_cycle, fulla_snapshot, fulla_status, fulla_supplement


def trial(root, mode="weekly"):
    source = root / "market_data"
    end = fulla_coverage.max_day(source, "stock_daily", "date")
    now = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    print("Reference", end)
    disclosures = fulla_cycle.weekly(
        source,
        end,
        38 if mode == "monthly" else 16,
        TushareProvider(min_interval_sec=0.34, timeout=12, max_retries=2),
    )
    print("Reports", disclosures)
    result = fulla_supplement.update(source, end, mode, now)
    baseline = fulla_snapshot.build(root, source)
    assert baseline == fulla_snapshot.build(root, source)
    verified = fulla_snapshot.verify(root, source)
    print("Sample verified", baseline, verified["tables"])
    feed = {
        "through": str(end),
        "tables": {
            name: {"through": str(fulla_coverage.max_day(source, name, "date"))}
            for name in fulla_coverage.APIS
        },
    }
    audit = fulla_coverage.coverage(source, feed, disclosures, result, verified["by_table"])
    report = {
        "mode": mode,
        "coverage": audit,
        "health": fulla_status.classify(audit),
        "through": str(end),
        "weekly": disclosures,
        "supplement": result,
        "tables": verified["by_table"],
    }
    (root / "trial.json").write_text(json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False))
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
    trial(Path(sys.argv[1]), *sys.argv[2:])
