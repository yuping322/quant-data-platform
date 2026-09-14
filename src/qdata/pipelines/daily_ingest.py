"""Full-market daily ingestion: Tushare -> qdata v1 canonical snapshot.

Pulls ``stock_daily`` / ``daily_basic`` / ``adj_factor`` for every trading day in
the requested range with one full-market API call per dataset per day (no
per-symbol looping), materializes monthly partitions through the existing v1
kernel (:class:`~qdata.ingestion.Materializer`), and commits a single snapshot
only after every requested trading day has passed a coverage check. A trading
day that fails the check aborts the run before any snapshot is published —
this mirrors the project's existing rule (see README) that a missing or
truncated day must stay an explicit gap, never a partial day silently
presented as complete.

Usage::

    python -m qdata.pipelines.daily_ingest --root /path/to/QDATA_HOME \\
        --start 2026-03-01 --end 2026-09-11

The Tushare token is read from ``ANALYSIS_TUSHARE_TOKEN`` (or
``QDATA_TUSHARE_TOKEN``), matching the existing :mod:`qdata.data.tushare_adapter`
convention, or may be passed explicitly with ``--token``.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from collections import defaultdict
from typing import Any

import pandas as pd

from qdata.catalog import Catalog
from qdata.ingestion import Materializer, RawArtifactStore

logger = logging.getLogger(__name__)

STOCK_DAILY_COLUMNS = [
    "symbol", "date", "open", "high", "low", "close", "pre_close", "change",
    "change_pct", "amplitude", "volume", "amount", "turnover_rate", "adjust",
    "_source",
]
DAILY_BASIC_COLUMNS = [
    "symbol", "date", "pe_ttm", "pb", "ps_ttm", "dv_ratio", "dv_ttm", "total_mv",
    "circ_mv", "turnover_rate", "turnover_rate_f", "volume_ratio", "total_share",
    "circulating_shares", "free_share", "_source",
]
ADJ_FACTOR_COLUMNS = ["symbol", "date", "adj_factor", "_source"]
CALENDAR_COLUMNS = ["date", "is_trading_day", "fetch_date", "_source"]

DATASETS = ("stock_daily", "daily_basic", "adj_factor")


def _connect(token: str | None = None):
    import tushare as ts

    token = (
        token
        or os.environ.get("ANALYSIS_TUSHARE_TOKEN")
        or os.environ.get("QDATA_TUSHARE_TOKEN")
    )
    if not token:
        raise RuntimeError(
            "Tushare token not set. Export ANALYSIS_TUSHARE_TOKEN "
            "(or QDATA_TUSHARE_TOKEN), or pass --token."
        )
    ts.set_token(token)
    return ts.pro_api(token)


def _call(fn, *args, tries: int = 5, base_sleep: float = 1.0, **kwargs):
    """Call a tushare pro_api method with exponential backoff.

    Tushare's SDK raises plain ``Exception`` for both rate limiting and
    transient network failures, so this retries any failure up to ``tries``
    times before giving up and propagating it.
    """
    last_exc: Exception | None = None
    for attempt in range(tries):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - tushare has no typed errors
            last_exc = exc
            if attempt == tries - 1:
                break
            sleep_for = base_sleep * (2**attempt)
            logger.warning("tushare call failed (%s); retrying in %.1fs", exc, sleep_for)
            time.sleep(sleep_for)
    assert last_exc is not None
    raise last_exc


def trading_days(pro, start: str, end: str) -> list[str]:
    """Return YYYYMMDD trading days between ``start`` and ``end`` (inclusive)."""
    cal = _call(
        pro.trade_cal,
        exchange="SSE",
        start_date=start.replace("-", ""),
        end_date=end.replace("-", ""),
    )
    cal = cal[cal["is_open"] == 1].sort_values("cal_date")
    return cal["cal_date"].tolist()


def _to_iso(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, format="%Y%m%d").dt.strftime("%Y-%m-%d")


def fetch_stock_daily(pro, trade_date: str) -> pd.DataFrame:
    """Full-market raw (unadjusted) OHLCV for one trading day."""
    df = _call(pro.daily, trade_date=trade_date)
    if df is None or df.empty:
        return pd.DataFrame(columns=STOCK_DAILY_COLUMNS)
    df = df.rename(
        columns={
            "ts_code": "symbol", "trade_date": "date", "vol": "volume",
            "pct_chg": "change_pct",
        }
    )
    df["date"] = _to_iso(df["date"])
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce") * 100  # 手 -> 股
    df["amount"] = pd.to_numeric(df["amount"], errors="coerce") * 1000  # 千元 -> 元
    df["amplitude"] = (
        (df["high"] - df["low"]) / df["pre_close"].replace(0, pd.NA) * 100
    )
    # turnover_rate is not in pro.daily(); backfilled from daily_basic in
    # _merge_turnover before materialization.
    df["turnover_rate"] = pd.NA
    df["adjust"] = "none"
    df["_source"] = "tushare"
    return df.reindex(columns=STOCK_DAILY_COLUMNS)


def fetch_daily_basic(pro, trade_date: str) -> pd.DataFrame:
    """Full-market valuation/turnover snapshot for one trading day."""
    df = _call(pro.daily_basic, trade_date=trade_date)
    if df is None or df.empty:
        return pd.DataFrame(columns=DAILY_BASIC_COLUMNS)
    df = df.rename(
        columns={
            "ts_code": "symbol", "trade_date": "date",
            "float_share": "circulating_shares",
        }
    )
    df["date"] = _to_iso(df["date"])
    # Tushare reports total_mv/circ_mv in 万元; canonical fields are in 元 to
    # stay consistent with stock_daily.amount.
    df["total_mv"] = pd.to_numeric(df["total_mv"], errors="coerce") * 10_000
    df["circ_mv"] = pd.to_numeric(df["circ_mv"], errors="coerce") * 10_000
    df["_source"] = "tushare"
    return df.reindex(columns=DAILY_BASIC_COLUMNS)


def fetch_adj_factor(pro, trade_date: str) -> pd.DataFrame:
    """Full-market cumulative adjustment factor for one trading day."""
    df = _call(pro.adj_factor, trade_date=trade_date)
    if df is None or df.empty:
        return pd.DataFrame(columns=ADJ_FACTOR_COLUMNS)
    df = df.rename(columns={"ts_code": "symbol", "trade_date": "date"})
    df["date"] = _to_iso(df["date"])
    df["_source"] = "tushare"
    return df.reindex(columns=ADJ_FACTOR_COLUMNS)


def _merge_turnover(stock_daily: pd.DataFrame, daily_basic: pd.DataFrame) -> pd.DataFrame:
    """daily_basic is the source of truth for turnover_rate."""
    if daily_basic.empty:
        return stock_daily
    rates = daily_basic[["symbol", "date", "turnover_rate"]]
    merged = stock_daily.drop(columns=["turnover_rate"]).merge(
        rates, on=["symbol", "date"], how="left"
    )
    return merged.reindex(columns=STOCK_DAILY_COLUMNS)


def _coverage_check(dataset: str, frame: pd.DataFrame, trade_date: str, *, min_rows: int) -> None:
    if frame.empty:
        raise ValueError(f"{dataset} returned no rows for {trade_date}")
    if len(frame) < min_rows:
        raise ValueError(
            f"{dataset} on {trade_date} has only {len(frame)} rows (<{min_rows}); "
            "refusing to commit a partial trading day"
        )
    dupes = int(frame.duplicated(["symbol", "date"]).sum())
    if dupes:
        raise ValueError(
            f"{dataset} on {trade_date} has {dupes} duplicate (symbol, date) rows"
        )


def run(
    root: str,
    start: str,
    end: str,
    *,
    token: str | None = None,
    min_rows: int = 1000,
) -> dict[str, Any]:
    """Ingest one full-market snapshot and return a small result summary.

    Nothing is committed to the catalog until every trading day in range has
    been fetched and has passed :func:`_coverage_check`; a failure partway
    through raises and leaves the previous snapshot (if any) untouched.
    """
    pro = _connect(token)
    days = trading_days(pro, start, end)
    if not days:
        raise ValueError(f"no trading days between {start} and {end}")
    logger.info("ingesting %d trading days (%s..%s)", len(days), days[0], days[-1])

    materializer = Materializer(root)
    raw_store = RawArtifactStore(root)
    monthly: dict[str, dict[str, list[pd.DataFrame]]] = defaultdict(lambda: defaultdict(list))
    cal_rows: list[dict[str, Any]] = []

    for i, d in enumerate(days):
        iso = f"{d[:4]}-{d[4:6]}-{d[6:]}"
        month = iso[:7]
        stock_daily = fetch_stock_daily(pro, d)
        daily_basic = fetch_daily_basic(pro, d)
        adj_factor = fetch_adj_factor(pro, d)
        _coverage_check("stock_daily", stock_daily, d, min_rows=min_rows)
        _coverage_check("daily_basic", daily_basic, d, min_rows=min_rows)
        _coverage_check("adj_factor", adj_factor, d, min_rows=min_rows)
        stock_daily = _merge_turnover(stock_daily, daily_basic)

        monthly[month]["stock_daily"].append(stock_daily)
        monthly[month]["daily_basic"].append(daily_basic)
        monthly[month]["adj_factor"].append(adj_factor)
        cal_rows.append(
            {"date": iso, "is_trading_day": True, "fetch_date": iso, "_source": "tushare"}
        )
        for dataset, frame in (
            ("stock_daily", stock_daily), ("daily_basic", daily_basic),
            ("adj_factor", adj_factor),
        ):
            raw_store.capture(source_id="tushare", dataset=dataset, request_id=d, response=frame)
        if (i + 1) % 20 == 0 or i == len(days) - 1:
            logger.info("fetched %d/%d trading days", i + 1, len(days))

    partitions: list[dict[str, Any]] = []
    for month, by_dataset in sorted(monthly.items()):
        for dataset, frames in by_dataset.items():
            frame = pd.concat(frames, ignore_index=True)
            result = materializer.materialize(
                dataset, month, frame, provenance={"source_ids": ["tushare"]}
            )
            partitions.append(
                {
                    "dataset": dataset, "partition_value": month,
                    "version_id": result["version_id"], "path": result["path"],
                }
            )

    cal_partition = f"{start[:4]}-{end[:4]}"
    cal_frame = pd.DataFrame(cal_rows).reindex(columns=CALENDAR_COLUMNS)
    cal_result = materializer.materialize(
        "trading_calendar", cal_partition, cal_frame, provenance={"source_ids": ["tushare"]}
    )
    partitions.append(
        {
            "dataset": "trading_calendar", "partition_value": cal_partition,
            "version_id": cal_result["version_id"], "path": cal_result["path"],
        }
    )

    catalog = Catalog(root)
    snapshot_id = catalog.create_snapshot(
        partitions,
        metadata={"start": start, "end": end, "trading_days": len(days), "source": "tushare"},
    )
    logger.info(
        "committed snapshot %s (%d partitions, %d trading days)",
        snapshot_id, len(partitions), len(days),
    )
    return {"snapshot_id": snapshot_id, "trading_days": len(days), "partitions": len(partitions)}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingest full-market daily data from Tushare into a qdata v1 snapshot"
    )
    parser.add_argument("--root", required=True, help="QDATA_HOME root directory")
    parser.add_argument("--start", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end", required=True, help="YYYY-MM-DD")
    parser.add_argument("--token", default=None, help="Tushare token (else env var)")
    parser.add_argument("--min-rows", type=int, default=1000, help="per-day coverage floor")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    result = run(args.root, args.start, args.end, token=args.token, min_rows=args.min_rows)
    print(result)


if __name__ == "__main__":
    main()
