"""Build a separate QData revision archive. Never modify the main lake pointer."""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.ingestion import IngestionService
from scripts.fulla_sessions import batch, transform
from scripts.fulla_snapshot import digest

SCHEMA = "fulla-history/1"
SOURCE = {"industry": "tushare.index_member_all", "stock_valuation": "tushare.daily_basic"}
COUNT = 320
INDUSTRY_FROM = "2016-01-01"


def get_bytes(key):
    return subprocess.check_output(["rclone", "cat", os.environ["LAKE"] + "/" + key])


def trading_dates(root: Path):
    sid = get_bytes("snapshots/CURRENT").decode().strip()
    if not re.fullmatch(r"snap_\d{14}_[a-f0-9]{10}", sid):
        raise ValueError("snapshot")
    manifest = json.loads(get_bytes("snapshots/" + sid + ".json"))
    if manifest["status"] != "COMMITTED" or manifest["snapshot_id"] != sid:
        raise ValueError("snapshot")
    parts = sorted(
        (p for p in manifest["partitions"] if p["dataset"] == "stock_daily"),
        key=lambda p: p["partition_value"],
        reverse=True,
    )
    dates = set()
    for p in parts:
        path = p["path"]
        if not re.fullmatch(r"canonical/dataset=stock_daily/partition=\d{4}/version=v_[a-f0-9]{24}", path):
            raise ValueError("partition")
        file = root / (p["partition_value"] + ".parquet")
        subprocess.run(
            ["rclone", "copyto", os.environ["LAKE"] + "/" + path + "/data.parquet", str(file)], check=True
        )
        sha = digest(file)
        if sha != get_bytes(path + "/_COMMITTED").decode().strip() or not path.endswith("v_" + sha[:24]):
            raise ValueError("checksum")
        frame = pq.ParquetFile(file).read(columns=["date", "symbol"]).to_pandas()
        counts = frame.groupby("date").symbol.nunique()
        dates.update(pd.to_datetime(counts.index.astype(str)).strftime("%Y-%m-%d"))
        if len(dates) >= COUNT:
            break
    days = sorted(dates)[-COUNT:]
    if len(days) != COUNT or days[-1] > datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat():
        raise ValueError("sessions")
    return sid, days


def valuation(raw, day, minimum=4000):
    # Reuse FullA writer units including turnover in percentage points.
    frame = transform("stock_valuation", raw, day, None)
    frame["date"] = pd.to_datetime(frame.trade_date.astype(str), format="mixed")
    if (
        not frame.date.eq(pd.Timestamp(day)).all()
        or frame.symbol.duplicated().any()
        or not (frame.symbol.astype("string").str.fullmatch(r"\d{6}\.(SH|SZ|BJ)", na=False).all())
    ):
        raise ValueError("invalid keys")
    names = ["market_cap", "pb_ratio", "pe_ttm", "dv_ttm", "turnover_ratio"]
    values = frame[names].apply(pd.to_numeric, errors="raise").astype("float64")
    if (
        np.isinf(values.to_numpy()).any()
        or (values.market_cap <= 0).any()
        or values.market_cap.count() < minimum
        or values.turnover_ratio.lt(0).any()
    ):
        raise ValueError("invalid valuation")
    return pd.concat([frame[["symbol", "date", "pub_date"]], values], axis=1)


def build(root, base, days, sectors, quotes, minimum=4000):
    if not days or sorted(set(days)) != days:
        raise ValueError("session order")
    dates = pd.DatetimeIndex(days)
    counts = quotes.groupby("date").market_cap.count()
    if (
        quotes.duplicated(["symbol", "date"]).any()
        or not counts.index.equals(dates)
        or counts.min() < minimum
    ):
        raise ValueError("valuation coverage")
    if not quotes.date.eq(quotes.pub_date).all():
        raise ValueError("valuation date")
    sectors = sectors.sort_values(["symbol", "in_date"]).copy()
    following = sectors.groupby("symbol").in_date.shift(-1)
    if (
        sectors[["symbol", "industry_l1", "in_date"]].isna().any().any()
        or sectors.duplicated(["symbol", "in_date"]).any()
        or sectors.out_date.lt(sectors.in_date).any()
        or (following.notna() & (sectors.out_date.isna() | sectors.out_date.ge(following))).any()
    ):
        raise ValueError("membership intervals")
    # Endpoints are inclusive. Check coverage at every session, also between revisions.
    coverage = [
        sectors.loc[
            sectors.in_date.le(day) & (sectors.out_date.isna() | sectors.out_date.ge(day)), "symbol"
        ].nunique()
        for day in dates
    ]
    if min(coverage) < minimum:
        raise ValueError("industry coverage")
    l2_count = None
    if "industry_l2" in sectors:
        valid = sectors.industry_l2.astype("string").str.strip().ne("").fillna(False)
        l2_count = min(
            int(
                (valid & sectors.in_date.le(day) & (sectors.out_date.isna() | sectors.out_date.ge(day))).sum()
            )
            for day in dates
        )
    now = datetime.now(timezone.utc)
    sectors["fetch_date"] = pd.Timestamp(now.astimezone(ZoneInfo("Asia/Shanghai")).date())
    sectors["source"] = "SW"
    service = IngestionService(root)
    service.register_contracts()
    parts = []
    hashes = {}
    for name, frame in (("industry", sectors), ("stock_valuation", quotes)):
        contract = DEFAULT_CONTRACTS.get(name)
        result = service.materializer.materialize(
            name,
            "all",
            frame.reset_index(drop=True),
            contract_version=contract.version,
            provenance={
                "source": SOURCE[name],
                "source_ids": [SOURCE[name]],
                "observed_at": now.isoformat(),
                "historical_reconstruction": True,
            },
        )
        parts.append(
            {
                "dataset": name,
                "partition_value": "all",
                "version_id": result["version_id"],
                "path": result["path"],
            }
        )
        hashes[name] = result["checksum"]
        if pq.ParquetFile(result["data_path"]).metadata.num_rows != len(frame):
            raise ValueError("readback")
    metadata = {
        "schema": SCHEMA,
        "base_snapshot": base,
        "first": days[0],
        "through": days[-1],
        "sessions": len(days),
        "observed_at": now.isoformat(),
        "historical_reconstruction": True,
        "minimum_members": min(coverage),
        "minimum_l2_members": l2_count,
        "industry_first_effective": sectors.in_date.min().date().isoformat(),
        "industry_classification": "SW2021",
        "quarantined_membership_rows": sectors.attrs.get("quarantined_rows", 0),
        "minimum_valuations": int(counts.min()),
        "sha256": hashes,
        "turnover_unit": "percentage_points",
        "cap_unit": "CNY",
        "membership": "inclusive",
    }
    return service.catalog.create_snapshot(parts, metadata=metadata)


def main():
    import tushare as ts

    from scripts.fulla_history_sources import industries

    work = Path(os.environ["WORK"])
    pro = ts.pro_api(os.environ["TUSHARE_TOKEN"], timeout=25)
    pro._DataApi__http_url = "https://api.waditu.com/dataapi"
    base, days = trading_dates(work)
    sectors = industries(pro, min(INDUSTRY_FROM, days[0]), days[-1])
    frames = []
    for day in days:
        raw = batch(
            pro,
            "daily_basic",
            day,
            fields="ts_code,trade_date,pe_ttm,pb,dv_ttm,turnover_rate,total_mv,circ_mv,total_share,float_share",
        )
        frames.append(valuation(raw, day))
        time.sleep(0.35)
    sid = build(work / "archive", base, days, sectors, pd.concat(frames, ignore_index=True))
    metadata = json.loads((work / "archive" / "snapshots" / f"{sid}.json").read_text())["metadata"]
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as log:
        for key in (
            "sessions",
            "first",
            "through",
            "industry_classification",
            "industry_first_effective",
            "minimum_members",
            "minimum_l2_members",
            "quarantined_membership_rows",
        ):
            print(f"- {key} {metadata[key]}", file=log)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        import traceback

        frames = traceback.extract_tb(exc.__traceback__)
        src = {
            "fulla_history.py": "writer",
            "fulla_history_sources.py": "membership",
            "fulla_sessions.py": "sessions",
        }
        for frame in reversed(frames):
            if Path(frame.filename).name in src:
                with Path(os.environ["GITHUB_OUTPUT"]).open("a") as log:
                    print("phase=" + src[Path(frame.filename).name] + "_L" + str(frame.lineno), file=log)
                break
        raise
