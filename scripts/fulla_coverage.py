"""Append-only supplement storage and per-contract coverage for the portable lake."""

from __future__ import annotations

import hashlib
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.contracts.overlay import SHAREHOLDER_DISCLOSURES
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import parse_date_series
from scripts.fulla_sessions import APIS
from scripts.routine_update import WEEKLY_EXTRA_DATASETS


def files_for(source: Path, name: str) -> list[Path]:
    return sorted([*source.glob(f"*/{name}.parquet"), *source.glob(f"*/{name}/*.parquet")])


def read(source, name, cols=None):
    frames = []
    for file in files_for(source, name):
        frame = pd.read_parquet(file, columns=cols)
        frames.append(frame)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=cols)


def keys_for(frame, keys):
    out = frame[keys].copy()
    for key in keys:
        if key.endswith("date"):
            out[key] = pd.to_datetime(out[key].astype("string"), format="mixed", errors="raise").dt.strftime(
                "%Y-%m-%d"
            )
        else:
            out[key] = out[key].astype("string").str.strip()
    return pd.MultiIndex.from_frame(out)


def append(source: Path, name: str, frame: pd.DataFrame, origin: str) -> dict:
    """Never mutate a shard. Reject bad keys, all-null payloads and ambiguous revisions."""
    if frame.empty:
        return {"state": "empty", "added": 0}
    contract = DEFAULT_CONTRACTS.get(name)
    keys = ["date"] if name == "trading_calendar" else list(contract.storage_key)
    schema = {f.name: f.dtype for f in contract.fields}
    if name == "eco_calendar":
        schema.update({key + "_raw": "string" for key in ("value", "pre_value", "fore_value")})
    if name == "call_auction":
        # Both feeds describe one opening match. Retain its original time, but
        # never append a second match for that symbol/day when a provider recovers.
        keys = ["symbol", "date"]
        schema["_source"] = "string"
    if name == "index_minute":
        schema["_source"] = "string"
    if name in ("audit_opinion", "fund_portfolio", "revenue_composition", "institution_holdings"):
        schema.update(ann_date="date", fetch_date="date")
    data = frame[[c for c in frame if c in schema]].copy()
    if name == "convert_bond_list":
        for col in ("bond_code", "stock_code"):
            if col in data:
                data[col] = data[col].astype("string")
    if not set(keys) <= set(data):
        raise ValueError("missing key columns")
    for col in data:
        if schema[col] == "date":
            data[col] = pd.to_datetime(data[col].astype("string"), format="mixed", errors="coerce").dt.date
        elif schema[col] in ("float64", "int64"):
            data[col] = pd.to_numeric(data[col], errors="raise").astype(
                "Int64" if schema[col] == "int64" else "float64"
            )
        elif schema[col] == "string":
            data[col] = data[col].astype("string").str.strip().replace("", pd.NA)
    if name == "call_auction" and (
        not {"time", "price"} <= set(data)
        or data.time.isna().any()
        or data.price.isna().any()
        or (data.price <= 0).any()
    ):
        raise ValueError("invalid opening match")
    date_issues = {}
    if name in SHAREHOLDER_DISCLOSURES:
        missing = data[["pub_date", "report_date"]].isna().any(axis=1)
        early = parse_date_series(data.pub_date).lt(parse_date_series(data.report_date))
        if missing.any() or early.any():
            date_issues = {"undated": int(missing.sum()), "before_report": int(early.sum())}
            data = data.loc[~(missing | early)].copy()
            if data.empty:
                raise ValueError("null key" if missing.any() else "shareholder disclosure predates report")
    if data[keys].isna().any().any():
        raise ValueError("null key")
    metrics = [
        c for c in data if c not in (*keys, "_source", "source", "fetch_date", "ann_date", "announce_date")
    ]
    # These keys themselves encode a membership, a named theme or a visit.
    if not metrics and name not in {
        "index_components",
        "concept_member",
        "theme_stock",
        "institutional_research",
        "theme_meta",
    }:
        raise ValueError("missing observation")
    if metrics and name not in {"concept_member", "institutional_research"}:
        data = data.loc[~data[metrics].isna().all(axis=1)].copy()
        if data.empty:
            raise ValueError("missing observation")
    if "_source" in schema:
        data["_source"] = origin
    data = data.drop_duplicates()
    previous = files_for(source, name)
    if previous:
        # Never overlay minutes from different closing-auction conventions.
        # Both minute adapters validate whole sessions before appending.
        identity = [k for k in keys if k != "time"] if name in ("stock_minute", "index_minute") else keys
        if name in SHAREHOLDER_DISCLOSURES:
            # Old files carry no disclosure date and cannot establish any dated key.
            # Leave them untouched and accept the first verifiable disclosure on replay.
            dated = [
                pd.read_parquet(path, columns=identity)
                for path in previous
                if "pub_date" in pq.read_schema(path).names
            ]
            known = pd.concat(dated, ignore_index=True) if dated else pd.DataFrame(columns=identity)
            if not known.empty:
                for col in ("report_date", "pub_date"):
                    known[col] = parse_date_series(known[col])
                known = known.loc[known.pub_date.ge(known.report_date)]
        elif name == "daily_basic":
            # Bound memory after a multi-year backfill. Filter only native date columns.
            import pyarrow as pa

            window = [("date", ">=", data.date.min()), ("date", "<=", data.date.max())]
            slices = []
            for path in previous:
                filters = window if pa.types.is_date(pq.read_schema(path).field("date").type) else None
                slices.append(pd.read_parquet(path, columns=identity, filters=filters))
            known = pd.concat(slices, ignore_index=True)
        else:
            known = read(source, name, identity).drop_duplicates()
        data = data.loc[~keys_for(data, identity).isin(keys_for(known, identity))]
    ambiguous = data.duplicated(keys, keep=False)
    rejected = int(ambiguous.sum()) + sum(date_issues.values())
    data = data[~ambiguous].sort_values(keys).reset_index(drop=True)
    if not data.empty:
        layer = previous[0].relative_to(source).parts[0] if previous else contract.metadata["storage_layer"]
        folder = source / layer / name
        folder.mkdir(exist_ok=True, parents=True)
        h = hashlib.sha256(pd.util.hash_pandas_object(data, index=False).values.tobytes()).hexdigest()
        target = folder / f"extra_{h[:24]}.parquet"
        if target.exists():
            raise ValueError("refuse overwrite")
        write_atomic_parquet(data, target, schema=schema)
    report = {"state": "conflict" if rejected else "ok", "added": len(data), "held": rejected}
    if date_issues:
        report["held_disclosure_dates"] = date_issues
    return report


# Age limits are conservative warnings, not proof that a source published new records.
MONTHLY = {
    "cpi_data",
    "m2_supply",
    "pmi_index",
    "ppi_data",
    "social_financing",
    "index_weight",
    "index_components",
    "stock_monthly",
    "index_monthly",
}
EVENT = {
    "dividend": "ex_date",
    "name_history": "effective_date",
    "repurchase": "announce_date",
    "performance_express": "announce_date",
    "performance_forecast": "announce_date",
    "restricted_release": "release_date",
    "shareholder": "report_date",
}
META = {
    "stock_info",
    "concept_list",
    "fund_list",
    "etf_list",
    "convert_bond_list",
    "industry",
    "lof_list",
    "concept_member",
    "option_list",
}
LEGACY = (
    MONTHLY - {"stock_monthly", "index_components", "index_monthly"}
    | set(EVENT)
    | {
        "stock_info",
        "concept_list",
        "fund_list",
        "etf_list",
        "convert_bond_list",
        "gdp_data",
        "shibor_rate",
        "trading_calendar",
    }
)


def max_day(source, name, column):
    dates = []
    for path in files_for(source, name):
        pf = pq.ParquetFile(path)
        if column not in pf.schema_arrow.names:
            continue
        values = pf.read(columns=[column]).column(0).to_pandas()
        last = pd.to_datetime(values.astype("string"), format="mixed", errors="coerce").max()
        if pd.notna(last):
            dates.append(last.date())
    return max(dates, default=None)


def coverage(source: Path, feed, weekly, extra, rows):
    through = date.fromisoformat(feed["through"])
    out = {}
    for contract in DEFAULT_CONTRACTS.list():
        name = contract.name
        info = extra.get(name, weekly.get(name, {}))
        count = rows.get(name, 0)
        item = {"rows": count, **info}
        out[name] = item
        if name in weekly and "appended" in info:
            item.update(state="ok", added=info["appended"])
        if info.get("warning"):
            item["state"] = "unavailable"
        if not count:
            item.setdefault("state", "not_cached")
            continue
        if name in APIS:
            item.update(latest=feed["tables"][name]["through"], state="checked")
            if name == "north_money" and item["latest"] < feed["through"]:
                item["state"] = "no_connect_observation"
            continue
        column = EVENT.get(name, "fetch_date" if name in META else "date")
        age = 55 if name in MONTHLY else 14
        if name in WEEKLY_EXTRA_DATASETS:
            column = "pub_date"
            age = 120
        elif name in EVENT or name == "gdp_data":
            age = 160
        elif name == "foreign_trade":
            age = 90
        elif name == "institution_holdings":
            column = "report_date"
            age = 150
        elif name == "analyst_forecast":
            column = "report_date"
            age = 14
        elif name in ("stock_news", "news_flash"):
            column = "pub_date"
        elif name == "trading_calendar":
            age = -45
        elif name in ("audit_opinion", "revenue_composition", "fund_portfolio"):
            column = "date" if name == "fund_portfolio" else "report_date"
            age = {"audit_opinion": 510, "revenue_composition": 310, "fund_portfolio": 150}[name]
        elif name == "disclosure_date":
            column = "report_date"
            age = 180
        elif name in ("balance_detailed", "cashflow_detailed", "income_detailed", "finance_indicators"):
            column = "pub_date"
            age = 120
        elif name in ("stock_weekly", "index_weekly"):
            age = 12
        elif name in ("theme_meta", "theme_stock"):
            item["freshness"] = "undated"
            item.setdefault("state", "cached")
            continue
        elif name not in LEGACY and name not in META:
            column = next(
                (
                    c
                    for c in (
                        "date",
                        "pub_date",
                        "announce_date",
                        "report_date",
                        "fetch_date",
                        "survey_date",
                        "ex_date",
                        "trade_date",
                    )
                    if c in contract.field_names
                ),
                column,
            )
            if column != "date":
                age = 150
        if name in (
            "market_spot",
            "daily_basic",
            "index_spot",
            "shibor_rate",
            "index_valuation",
            "limit_stats",
            "etf_share_flow",
            "st_history",
        ):
            age = 3
        if name in ("call_auction", "stock_minute", "index_minute"):
            age = 0
        latest = max_day(source, name, column)
        item["as_of_field"] = column
        item["latest"] = str(latest) if latest else None
        item["freshness"] = (
            "unknown"
            if not latest
            else ("stale" if latest < through - timedelta(days=age) else "within_limit")
        )
        item.setdefault("state", "cached")
        if info.get("conflicting_rows_held") and not info.get("warning"):
            item["state"] = "conflict"
        if item["freshness"] != "within_limit" or item["state"] in ("conflict", "unavailable", "failed"):
            print(f"::warning::{name} {item['state']} {column} {latest}, {item['freshness']}")
    return out
