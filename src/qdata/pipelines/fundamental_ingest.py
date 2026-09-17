"""Full-market financial statement ingestion: Tushare VIP -> qdata v1 canonical snapshot.

Pulls ``income_vip`` / ``balancesheet_vip`` / ``cashflow_vip`` for a set of
report periods with one full-market API call per statement per period (the
VIP endpoints, unlike the plain ``income``/``balancesheet``/``cashflow``
ones, accept ``period=`` without a mandatory ``ts_code``), deduplicates
restated filings (Tushare returns both the original and the corrected
version of roughly half of each period's filings; this keeps whichever has
``update_flag == 1``), normalizes to the existing ``financial_income`` /
``financial_balance`` / ``financial_cashflow`` contracts, and extends the
current snapshot (see :mod:`qdata.pipelines._snapshot`) rather than
replacing it — a run of this pipeline must not make ``stock_daily`` (etc.)
disappear from "latest", and vice versa.

Only a deliberately narrow set of raw statement line items is populated —
exactly what :class:`factor_compute.sources.qdata_source.QdataPanelLoader`
consumes for its "raw statement passthrough" ``fundamental.*`` inputs. This
is not a general financial-statement importer; see that module's docstring
for which fields are wired and why roughly forty legacy names (PEG,
``*_ttm``/``*_per_share``/``*_growth_rate`` variants, and other composites
with no verifiable public formula) are intentionally left unimplemented
rather than guessed at.

Values are stored exactly as filed — cumulative within the fiscal year (Q1
standalone, H1-to-date, 9M-to-date, full-year), per standard China A-share
reporting — not de-cumulated to a discrete quarter. A ratio computed
straight from two "as filed" cumulative fields (e.g. gross margin =
(revenue - cost) / revenue) is unaffected by this; a trailing-twelve-months
or year-over-year figure would need discrete quarterly values first (see
``quant_core.factors.fundamental.cumulative_to_quarterly``), which is exactly
the kind of derivation this ingest pipeline and the loader above stay out of.

Usage::

    python -m qdata.pipelines.fundamental_ingest --root /path/to/QDATA_HOME \\
        --periods 2023-03-31,2023-06-30,...,2026-06-30

    # or generate quarter-end periods covering [start, end]:
    python -m qdata.pipelines.fundamental_ingest --root /path/to/QDATA_HOME \\
        --start 2023-01-01 --end 2026-09-11
"""

from __future__ import annotations

import argparse
import logging
from typing import Any

import pandas as pd

from qdata.catalog import Catalog
from qdata.ingestion import Materializer, RawArtifactStore

from ._snapshot import merge_with_current_snapshot
from ._tushare import call as _call
from ._tushare import connect as _connect

logger = logging.getLogger(__name__)

INCOME_COLUMNS = [
    "symbol", "report_date", "pub_date", "report_type", "operating_revenue",
    "operating_cost", "operating_profit", "net_profit", "income_tax_expense",
    "interest_expense", "_source",
]
BALANCE_COLUMNS = [
    "symbol", "report_date", "pub_date", "report_type", "total_assets",
    "accounts_receivable", "inventory", "accounts_payable", "_source",
]
CASHFLOW_COLUMNS = ["symbol", "report_date", "pub_date", "report_type", "operating_cf", "_source"]

_INCOME_FIELDS = (
    "ts_code,ann_date,f_ann_date,end_date,report_type,comp_type,update_flag,"
    "revenue,oper_cost,operate_profit,n_income,income_tax,fin_exp_int_exp,int_exp"
)
_BALANCE_FIELDS = (
    "ts_code,ann_date,f_ann_date,end_date,report_type,comp_type,update_flag,"
    "total_assets,accounts_receiv,inventories,acct_payable"
)
_CASHFLOW_FIELDS = (
    "ts_code,ann_date,f_ann_date,end_date,report_type,comp_type,update_flag,n_cashflow_act"
)

DATASETS = ("financial_income", "financial_balance", "financial_cashflow")


def _to_iso(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, format="%Y%m%d").dt.strftime("%Y-%m-%d")


def _dedupe_latest(df: pd.DataFrame) -> pd.DataFrame:
    """Keep the latest revision per (ts_code, end_date).

    Tushare's *_vip endpoints return both the original and the corrected
    filing for roughly half of each period's symbols; ``update_flag`` is 1
    for the latest version, 0 for a superseded one.
    """
    if "update_flag" not in df.columns:
        return df
    df = df.sort_values(["ts_code", "end_date", "update_flag"], kind="mergesort")
    return df.drop_duplicates(["ts_code", "end_date"], keep="last")


def fetch_income(pro, period: str) -> pd.DataFrame:
    df = _call(pro.income_vip, period=period, fields=_INCOME_FIELDS)
    if df is None or df.empty:
        return pd.DataFrame(columns=INCOME_COLUMNS)
    df = _dedupe_latest(df)
    df = df.rename(columns={"ts_code": "symbol", "end_date": "report_date", "ann_date": "pub_date"})
    df["report_date"] = _to_iso(df["report_date"])
    df["pub_date"] = _to_iso(df["pub_date"])
    df["operating_revenue"] = pd.to_numeric(df["revenue"], errors="coerce")
    df["operating_cost"] = pd.to_numeric(df["oper_cost"], errors="coerce")
    df["operating_profit"] = pd.to_numeric(df["operate_profit"], errors="coerce")
    df["net_profit"] = pd.to_numeric(df["n_income"], errors="coerce")
    df["income_tax_expense"] = pd.to_numeric(df["income_tax"], errors="coerce")
    # General-company statements report interest expense inside financial
    # expense (fin_exp_int_exp); bank statements (comp_type=2) don't break it
    # out there and report it directly as int_exp instead.
    df["interest_expense"] = pd.to_numeric(df["fin_exp_int_exp"], errors="coerce").fillna(
        pd.to_numeric(df["int_exp"], errors="coerce")
    )
    df["report_type"] = df["report_type"].astype(str)
    df["_source"] = "tushare"
    return df.reindex(columns=INCOME_COLUMNS)


def fetch_balance(pro, period: str) -> pd.DataFrame:
    df = _call(pro.balancesheet_vip, period=period, fields=_BALANCE_FIELDS)
    if df is None or df.empty:
        return pd.DataFrame(columns=BALANCE_COLUMNS)
    df = _dedupe_latest(df)
    df = df.rename(columns={"ts_code": "symbol", "end_date": "report_date", "ann_date": "pub_date"})
    df["report_date"] = _to_iso(df["report_date"])
    df["pub_date"] = _to_iso(df["pub_date"])
    df["total_assets"] = pd.to_numeric(df["total_assets"], errors="coerce")
    df["accounts_receivable"] = pd.to_numeric(df["accounts_receiv"], errors="coerce")
    df["inventory"] = pd.to_numeric(df["inventories"], errors="coerce")
    df["accounts_payable"] = pd.to_numeric(df["acct_payable"], errors="coerce")
    df["report_type"] = df["report_type"].astype(str)
    df["_source"] = "tushare"
    return df.reindex(columns=BALANCE_COLUMNS)


def fetch_cashflow(pro, period: str) -> pd.DataFrame:
    df = _call(pro.cashflow_vip, period=period, fields=_CASHFLOW_FIELDS)
    if df is None or df.empty:
        return pd.DataFrame(columns=CASHFLOW_COLUMNS)
    df = _dedupe_latest(df)
    df = df.rename(columns={"ts_code": "symbol", "end_date": "report_date", "ann_date": "pub_date"})
    df["report_date"] = _to_iso(df["report_date"])
    df["pub_date"] = _to_iso(df["pub_date"])
    df["operating_cf"] = pd.to_numeric(df["n_cashflow_act"], errors="coerce")
    df["report_type"] = df["report_type"].astype(str)
    df["_source"] = "tushare"
    return df.reindex(columns=CASHFLOW_COLUMNS)


def quarter_end_periods(start: str, end: str) -> list[str]:
    """YYYYMMDD quarter-end report periods whose fiscal quarter ends within
    [start, end] (inclusive) — the report periods Tushare indexes filings by."""
    quarter_ends = pd.date_range(start, end, freq="QE")
    return [d.strftime("%Y%m%d") for d in quarter_ends]


def _coverage_check(dataset: str, frame: pd.DataFrame, period: str, *, min_rows: int) -> None:
    if frame.empty:
        raise ValueError(f"{dataset} returned no rows for period {period}")
    if len(frame) < min_rows:
        raise ValueError(
            f"{dataset} for period {period} has only {len(frame)} rows (<{min_rows}); "
            "refusing to commit a suspiciously thin period"
        )
    dupes = int(frame.duplicated(["symbol", "report_date"]).sum())
    if dupes:
        raise ValueError(
            f"{dataset} for period {period} has {dupes} duplicate (symbol, report_date) rows"
        )


def run(
    root: str,
    *,
    periods: list[str] | None = None,
    start: str | None = None,
    end: str | None = None,
    token: str | None = None,
    min_rows: int = 500,
) -> dict[str, Any]:
    """Ingest financial statements for ``periods`` (or every quarter-end in
    [start, end]) and extend the current snapshot.

    A thin/empty period is not, by itself, wrong the way a short trading day
    is for :mod:`daily_ingest` — a period very close to today may legitimately
    have far fewer filings in than a period whose filing deadline has long
    passed. ``min_rows`` defaults low (500) accordingly; pass periods that
    are comfortably past their filing deadline for a meaningful check.
    """
    if periods is None:
        if start is None or end is None:
            raise ValueError("either periods=, or both start= and end=, is required")
        periods = quarter_end_periods(start, end)
    if not periods:
        raise ValueError("no report periods to ingest")
    pro = _connect(token)
    logger.info("ingesting %d report periods: %s", len(periods), periods)

    materializer = Materializer(root)
    raw_store = RawArtifactStore(root)
    partitions: list[dict[str, Any]] = []

    for i, period in enumerate(periods):
        income = fetch_income(pro, period)
        balance = fetch_balance(pro, period)
        cashflow = fetch_cashflow(pro, period)
        _coverage_check("financial_income", income, period, min_rows=min_rows)
        _coverage_check("financial_balance", balance, period, min_rows=min_rows)
        _coverage_check("financial_cashflow", cashflow, period, min_rows=min_rows)

        for dataset, frame in (
            ("financial_income", income), ("financial_balance", balance),
            ("financial_cashflow", cashflow),
        ):
            raw_store.capture(source_id="tushare", dataset=dataset, request_id=period, response=frame)
            result = materializer.materialize(
                dataset, period, frame, provenance={"source_ids": ["tushare"]}
            )
            partitions.append(
                {
                    "dataset": dataset, "partition_value": period,
                    "version_id": result["version_id"], "path": result["path"],
                }
            )
        if (i + 1) % 5 == 0 or i == len(periods) - 1:
            logger.info("fetched %d/%d report periods", i + 1, len(periods))

    catalog = Catalog(root)
    snapshot_id = catalog.create_snapshot(
        merge_with_current_snapshot(catalog, partitions),
        metadata={"periods": periods, "source": "tushare"},
    )
    logger.info(
        "committed snapshot %s (%d partitions, %d report periods)",
        snapshot_id, len(partitions), len(periods),
    )
    return {"snapshot_id": snapshot_id, "periods": len(periods), "partitions": len(partitions)}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingest full-market financial statements from Tushare into a qdata v1 snapshot"
    )
    parser.add_argument("--root", required=True, help="QDATA_HOME root directory")
    parser.add_argument("--periods", default=None, help="comma-separated YYYY-MM-DD quarter ends")
    parser.add_argument("--start", default=None, help="YYYY-MM-DD (with --end, generates quarter ends)")
    parser.add_argument("--end", default=None, help="YYYY-MM-DD")
    parser.add_argument("--token", default=None, help="Tushare token (else env var)")
    parser.add_argument("--min-rows", type=int, default=500, help="per-period coverage floor")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    periods = None
    if args.periods:
        periods = [p.strip().replace("-", "") for p in args.periods.split(",") if p.strip()]
    result = run(args.root, periods=periods, start=args.start, end=args.end, token=args.token, min_rows=args.min_rows)
    print(result)


if __name__ == "__main__":
    main()
