"""Append-only supplement storage and per-contract coverage for the portable lake."""

from __future__ import annotations

import hashlib
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.contracts.overlay import SHAREHOLDER_DISCLOSURES
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import parse_date_series
from scripts.fulla_event_resolution import (
    PROJECTION_TABLES,
    RANK_FIELDS,
    REPLAY_GROUPS,
    complete_observations,
    daily_insider_trades,
    qualified_listings,
    replay_metrics,
    seat_replay_proof,
    verified_replays,
)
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
        if key.endswith("date") or key == "available_at":
            out[key] = pd.to_datetime(out[key].astype("string"), format="mixed", errors="raise").dt.strftime(
                "%Y-%m-%d"
            )
        else:
            out[key] = out[key].astype("string").str.strip()
            if key in ("rank", "report_type", "forecast_year"):
                out[key] = out[key].str.replace(r"\.0$", "", regex=True)
    return pd.MultiIndex.from_frame(out)


_RANK_ORDER = {"dragon_tiger_detail": ("buy_amount", "sell_amount", "net_amount"), **RANK_FIELDS}
_EVENT_KEYS = {*_RANK_ORDER, "repurchase", "stock_announcement", "stock_suspend", "analyst_report"}


def event_identity(name, frame):
    """Rank distinguishable events after paging, independent of source order.

    Tied observations keep the same rank: unresolved payload changes must
    reach quarantine. Never renumber ranks from previously published shards.
    """
    if name not in _RANK_ORDER or frame.empty or ("rank" in frame and frame["rank"].notna().all()):
        return frame
    result = frame.copy()
    keys = [k for k in DEFAULT_CONTRACTS.get(name).storage_key if k != "rank"]
    order = [k for k in _RANK_ORDER[name] if k in frame]
    columns = keys + order
    values = result.reindex(columns=columns).reset_index(drop=True)
    for key in columns:
        if key.endswith("date"):
            values[key] = parse_date_series(values[key], errors="raise")
        elif key.endswith(("_amount", "_shares", "_price")):
            values[key] = pd.to_numeric(values[key], errors="raise")
        else:
            values[key] = values[key].astype("string").str.strip()
    distinct = values.drop_duplicates().sort_values(columns)
    distinct["rank"] = distinct.groupby(keys, dropna=False).cumcount() + 1
    ranks = values.merge(distinct, on=columns, how="left", validate="m:1")["rank"].astype("Int64")
    ranks.index = result.index
    result["rank"] = result["rank"].fillna(ranks) if "rank" in result else ranks
    return result


def _quarantine(source, name, label, frame):
    folder = source.parent / "disclosure_review" / label / name
    digest = hashlib.sha256(pd.util.hash_pandas_object(frame, index=False).values.tobytes()).hexdigest()
    target = folder / f"{digest}.parquet"
    if not target.exists():
        write_atomic_parquet(frame, target)
    return target.relative_to(source.parent).as_posix()


def _category_set(value):
    if pd.isna(value):
        return None
    return ",".join(sorted(part.strip() for part in str(value).split(",")))


def _auction_replays(pairs):
    """Match the lower-precision Tencent 09:30 replay to an archived 09:25 tick."""
    tick = pairs.volume_old
    board = pairs.index.get_level_values("symbol").astype(str)
    lots = ((tick + 50) // 100) * 100
    expected = lots.where(~board.str.startswith("688"), tick)
    return (
        pairs["_source"].eq("tencent.opening_print")
        & pairs["_source_old"].eq("tencent.opening_print")
        & pairs.time.eq("09:30:00")
        & pairs.time_old.astype("string").str.fullmatch(r"09:25:[0-5]\d")
        & pairs.price.eq(pairs.price_old)
        & board.str.fullmatch(r"\d{6}\.SH")
        & pairs.price.gt(0)
        & tick.gt(0)
        & tick.mod(1).eq(0)
        & pairs.volume.eq(expected)
        & pairs.volume.gt(0)
        & (pairs.amount_old - tick * pairs.price).abs().le(0.501)
        & (pairs.amount_old + (expected - tick) * pairs.price - pairs.amount).abs().le(0.011)
    ).fillna(False)


def unseen(source, name, data, paths, identity, metrics, audit, *, disputed_groups=None):
    """Compare overlapping keys per shard, archiving changed candidates outside the live lake."""
    data = data.reset_index(drop=True)
    incoming = keys_for(data, identity)
    taken = np.zeros(len(data), dtype=bool)
    changes: dict[str, set[int]] = {}
    legacy_matches = set()
    seat_parts = []
    repeated_hits = np.zeros(len(data), dtype=bool)
    reposts = set()
    replays = set()
    date_key = next((c for c in ("pub_date", "date", "fetch_date") if c in identity), None)
    if date_key:
        days = parse_date_series(data[date_key]).dt.date
    for path in paths:
        schema = pq.read_schema(path)
        if name in {*SHAREHOLDER_DISCLOSURES, "goodwill", "institution_holdings", "fund_portfolio"} and any(
            k not in schema.names for k in identity if k in ("pub_date", "ann_date")
        ):
            # An undated legacy row cannot suppress a newly dated filing.
            continue
        filters = None
        if date_key in schema.names and pa.types.is_date(schema.field(date_key).type):
            filters = [(date_key, ">=", days.min()), (date_key, "<=", days.max())]
        cols = [c for c in metrics if c in schema.names and c not in identity]
        if name == "call_auction" and "_source" in schema.names and "_source" in data:
            cols.append("_source")
        columns = [*identity, *cols]
        if name == "audit_opinion":
            # Some historical shards only stored ann_date. Never substitute
            # report_date or fetch_date when the disclosure date is missing.
            if "announce_date" not in schema.names:
                columns.remove("announce_date")
            if "ann_date" in schema.names and "ann_date" not in columns:
                columns.append("ann_date")
        if name in _EVENT_KEYS or name in {"revenue_composition", "etf_share_flow", "analyst_forecast"}:
            columns = [c for c in columns if c in schema.names]
            if "available_at" in identity or name == "etf_share_flow":
                columns.extend(
                    c
                    for c in ("ann_date", "fetch_date", "available_at")
                    if c in schema.names and c not in columns
                )
        if name in REPLAY_GROUPS:
            columns.extend(c for c in replay_metrics(name) if c in schema.names and c not in columns)
        old = pd.read_parquet(path, columns=columns, filters=filters)
        if old.empty:
            continue
        if name == "stock_info":
            old = qualified_listings(old, data)
        if name == "dragon_tiger_detail":
            seat_parts.append(old)
        if name in _EVENT_KEYS:
            original = old
            old = event_identity(name, old)
            # Some old shards omitted part of the natural key. A coarse hit
            # is not evidence of equality or a new observation. Hold it.
            # Missing end_date in an old schema cannot identify a dated
            # buyback. A recorded null in the new schema is a valid key.
            required = [k for k in identity if not (name == "repurchase" and k == "end_date" and k in old)]
            legacy = old.reindex(columns=required).isna().any(axis=1)
            if legacy.any():
                # Each historical row can rule out different incoming events.
                # Taking a shard-wide intersection loses those distinctions.
                partial = original.loc[legacy].reset_index(drop=True)
                available = [k for k in identity if k != "rank" and k in partial]
                if not available:
                    raise ValueError("missing legacy event identity")
                masks = partial[available].notna()
                for positions in masks.groupby(available, sort=False).indices.values():
                    present = masks.iloc[positions[0]]
                    common = present.index[present].tolist()
                    if not common:
                        raise ValueError("missing legacy event identity")
                    current_keys = keys_for(data, common)
                    rows = partial.iloc[positions]
                    old_keys = keys_for(rows, common)
                    overlap = current_keys.isin(old_keys)
                    if overlap.any():
                        legacy_matches.update(verified_replays(name, data, rows, current_keys, old_keys))
                        repeated_hits |= taken & overlap
                        taken |= overlap
                        changes.setdefault("legacy_identity", set()).update(np.flatnonzero(overlap))
                old = old.loc[~legacy].copy()
        if name == "etf_share_flow" and "available_at" not in identity:
            dates = old.reindex(columns=["ann_date", "available_at"])
            old = old.loc[dates.notna().any(axis=1)]
        if old.empty:
            continue
        if name == "analyst_forecast" and "forecast_year" not in old:
            continue
        if "available_at" in identity and "available_at" not in old:
            observed = old.reindex(columns=["ann_date", "fetch_date"])
            old["available_at"] = parse_date_series(observed.ann_date)
            if name == "revenue_composition":
                old["available_at"] = old.available_at.fillna(parse_date_series(observed.fetch_date))
        if name == "audit_opinion" and not old.empty:
            announced = parse_date_series(old.reindex(columns=["announce_date"]).announce_date)
            alternate = parse_date_series(old.reindex(columns=["ann_date"]).ann_date)
            mismatch = announced.notna() & alternate.notna() & announced.ne(alternate)
            old["announce_date"] = announced.fillna(alternate)
            invalid = (
                mismatch | old.announce_date.isna() | old.announce_date.lt(parse_date_series(old.report_date))
            )
            if invalid.any():
                audit["unverified_archive_dates"] = audit.get("unverified_archive_dates", 0) + int(
                    invalid.sum()
                )
                old = old.loc[~invalid]
        if old.empty:
            continue
        if name in SHAREHOLDER_DISCLOSURES:
            old = old.loc[parse_date_series(old.pub_date).ge(parse_date_series(old.report_date))]
        old.index = keys_for(old, identity)
        hit = incoming.isin(old.index)
        repeated_hits |= taken & hit
        taken |= hit
        if not cols or not hit.any():
            continue
        # Older archives can contain repeated keys. Compare each genuine source value.
        left = data.loc[hit, cols].copy()
        left.index = incoming[hit]
        left["_position"] = np.flatnonzero(hit)
        pairs = left.join(old[cols].add_suffix("_old"), how="inner")
        auction = None
        if name == "call_auction" and {"time", "price", "amount", "volume", "_source"} <= set(cols):
            auction = _auction_replays(pairs)
            replays.update(pairs.loc[auction, "_position"])
        repeated = None
        if name == "news_raw" and {"content", "source_id", "pub_ts", "url"} <= set(cols):
            # The raw key denotes a body. Reposts with a new URL and timestamp
            # have separate article IDs in news_flash, not a new content hash.
            repeated = (
                pairs.content.eq(pairs.content_old)
                & pairs.source_id.eq("sina")
                & pairs.source_id_old.eq("sina")
                & pairs.url.notna()
                & pairs.url_old.notna()
                & pairs.url.ne(pairs.url_old)
                & pairs.pub_ts.notna()
                & pairs.pub_ts_old.notna()
                & pairs.pub_ts.ne(pairs.pub_ts_old)
            ).fillna(False)
            hashes = pairs.content.fillna("").map(lambda v: hashlib.sha256(v.encode()).hexdigest())
            repeated &= hashes.eq(pairs.index.get_level_values("content_hash"))
            reposts.update(pairs.loc[repeated, "_position"])
        for col in cols:
            if col == "_source":
                continue
            x, y = pairs[col], pairs[col + "_old"]
            if pd.api.types.is_numeric_dtype(x):
                same = np.isclose(
                    x.to_numpy(float, na_value=np.nan),
                    pd.to_numeric(y, errors="coerce").to_numpy(float, na_value=np.nan),
                    atol=1e-12,
                    rtol=1e-10,
                )
            elif col.endswith("date"):
                same = parse_date_series(x).eq(parse_date_series(y))
            else:
                same = x.astype("string").str.strip().eq(y.astype("string").str.strip()).fillna(False)
            if name == "stock_announcement" and col == "category":
                # Article ID (URL), title, issuer and day already matched. Tags have no ordering.
                same |= x.map(_category_set).eq(y.map(_category_set))
            if auction is not None and col in ("time", "volume", "amount"):
                same = same | auction
            if repeated is not None and col in ("date", "url", "pub_ts"):
                same = same | repeated
            differing = pairs.loc[x.notna() & y.notna() & ~same, "_position"]
            if len(differing):
                changes.setdefault(col, set()).update(differing)
    if replays:
        audit["verified_opening_replays"] = len(replays)
    if reposts:
        audit["repeat_publications"] = len(reposts)
    # A second hit, even from a different shard or a fully keyed record,
    # invalidates a provisional one-to-one match. Keep the original rows
    # immutable and save the complete replay for a future identity backfill.
    verified = legacy_matches - set(np.flatnonzero(repeated_hits))
    if name == "dragon_tiger_detail" and changes.get("legacy_identity"):
        verified |= seat_replay_proof(data, seat_parts, changes["legacy_identity"])
    if verified and disputed_groups is not None:
        # An undated buyback may refer to a period already in quarantine.
        # Only legacy proofs need this veto. Fully keyed filings are independent.
        groups = keys_for(data, list(disputed_groups.names))
        verified.difference_update(np.flatnonzero(groups.isin(disputed_groups)))
    if verified:
        changes["legacy_identity"] -= verified
        if not changes["legacy_identity"]:
            del changes["legacy_identity"]
        audit["verified_legacy_replays"] = len(verified)
        audit["verified_replay_file"] = _quarantine(
            source, name, "verified_replays", data.loc[sorted(verified)]
        )
    if changes:
        if name in _RANK_ORDER:
            # Adding a newly reported event can shift earlier ranks. Never
            # republish yesterday's event as a new row at a shifted rank.
            group = keys_for(data, [k for k in identity if k != "rank"])
            affected = group.isin(group[sorted(set.union(*changes.values()))]) & ~taken
            if affected.any():
                taken |= affected
                changes["rank_shift"] = set(np.flatnonzero(affected))
        changed = data.loc[sorted(set.union(*changes.values()))]
        audit.update(
            existing_key_changes=len(changed),
            changed_fields={k: len(v) for k, v in changes.items()},
            review_file=_quarantine(source, name, "existing_keys", changed),
        )
    return data.loc[~taken]


def append(source: Path, name: str, frame: pd.DataFrame, origin: str) -> dict:
    """Never mutate a shard. Reject bad keys, all-null payloads and ambiguous revisions."""
    if frame.empty:
        return {"state": "empty", "added": 0}
    contract = DEFAULT_CONTRACTS.get(name)
    keys = ["date"] if name == "trading_calendar" else list(contract.storage_key)
    schema = {f.name: f.dtype for f in contract.fields}
    # Match the whole-session writer for per-symbol valuation repairs.
    # Never add a unit label to unversioned legacy observations.
    if name == "stock_valuation" and "_unit_version" in frame:
        schema["_unit_version"] = "string"
    if name == "eco_calendar":
        schema.update({key + "_raw": "string" for key in ("value", "pre_value", "fore_value")})
    if name == "call_auction":
        # Both feeds describe one opening match. Retain its original time, but
        # never append a second match for that symbol/day when a provider recovers.
        keys = ["symbol", "date"]
        schema["_source"] = "string"
    if name == "index_minute":
        schema["_source"] = "string"
    if name in ("fund_portfolio", "revenue_composition", "institution_holdings"):
        schema.update(ann_date="date", fetch_date="date")
    if name == "etf_share_flow" and "_share_receipt_time" in frame:
        schema.update(_share_receipt_time="string", _share_availability_source="string")
    if name == "audit_opinion" and "announce_date" not in frame and "ann_date" in frame:
        frame = frame.rename(columns={"ann_date": "announce_date"})
    if name == "revenue_composition":
        publication = frame.reindex(columns=["ann_date", "fetch_date"])
        frame = frame.assign(
            available_at=parse_date_series(publication.ann_date).fillna(
                parse_date_series(publication.fetch_date)
            )
        )
    data = event_identity(name, frame[[c for c in frame if c in schema]]).copy()
    if name == "repurchase" and "end_date" not in data:
        data["end_date"] = pd.NaT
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
    if name == "fund_portfolio" and parse_date_series(data.ann_date).lt(parse_date_series(data.date)).any():
        raise ValueError("fund position disclosure predates report")
    if name in SHAREHOLDER_DISCLOSURES:
        missing = data[["pub_date", "report_date"]].isna().any(axis=1)
        early = parse_date_series(data.pub_date).lt(parse_date_series(data.report_date))
        if missing.any() or early.any():
            date_issues = {"undated": int(missing.sum()), "before_report": int(early.sum())}
            data = data.loc[~(missing | early)].copy()
            if data.empty:
                raise ValueError("null key" if missing.any() else "shareholder disclosure predates report")
    if name in ("dividend", "dividend_detail") and {"announce_date", "report_date"} <= set(data.columns):
        early = parse_date_series(data.announce_date).lt(parse_date_series(data.report_date))
        if early.any():
            data = data.copy()
            data.loc[early, "announce_date"] = pd.NaT
            date_issues["before_report"] = int(early.sum())
    required = [k for k in keys if k not in contract.metadata.get("nullable_pk_cols", ())]
    if data[required].isna().any().any():
        raise ValueError("null key")
    metrics = [
        c
        for c in data
        if c not in {"_unit_version", "_share_receipt_time", "_share_availability_source"}
        and c not in (*keys, "_source", "source", "fetch_date", "ann_date", "announce_date", "first_seen_at")
    ]
    # These keys themselves encode a membership, a named theme or a visit.
    key_only = {
        "analyst_report",
        "stock_announcement",
        "stock_suspend",
        "repurchase",
        "concept_member",
        "institutional_research",
    }
    if name == "broker_recommend":
        # The collection day is not a change to a monthly recommendation.
        metrics = [c for c in metrics if c != "date"]
        key_only.add(name)
    if not metrics and name not in key_only | {
        "index_components",
        "theme_stock",
        "theme_meta",
    }:
        raise ValueError("missing observation")
    if metrics and name not in key_only:
        data = data.loc[~data[metrics].isna().all(axis=1)].copy()
        if data.empty:
            raise ValueError("missing observation")
    if "_source" in schema:
        data["_source"] = origin
    data = data.drop_duplicates()
    executions = {}
    if name == "insider_trade" and origin == "eastmoney.RPT_EXECUTIVE_HOLD_DETAILS":
        data, legs = daily_insider_trades(data, keys)
        if not legs.empty:
            executions = {
                "execution_rows": len(legs),
                "execution_days": len(legs.drop_duplicates(keys)),
                "execution_file": _quarantine(source, name, "insider_executions", legs),
            }
    original_rows = len(data)
    data = complete_observations(name, data, keys, metrics)
    projections = original_rows - len(data)
    previous = files_for(source, name)
    audit = {}
    preheld = 0
    disputed_groups = None
    if previous and name in PROJECTION_TABLES:
        # A null field in an archived observation cannot validate conflicting
        # values in today's batch. Preserve both claims before seen-key filtering.
        disputed = data.duplicated(keys, keep=False)
        if disputed.any():
            preheld = int(disputed.sum())
            audit["ambiguous_review_file"] = _quarantine(source, name, "ambiguous", data.loc[disputed])
            if name == "repurchase":
                disputed_groups = keys_for(data.loc[disputed], sorted(REPLAY_GROUPS[name])).unique()
            data = data.loc[~disputed].copy()
    if previous and name in {"index_weight", "index_components"}:
        from scripts.fulla_index_resolution import membership_conflicts

        prior = read(source, name, ["index_code", "date", "symbol"])
        drift, held = membership_conflicts(prior, data)
        if drift:
            return {
                "state": "conflict",
                "added": 0,
                "held": len(data),
                "membership_differences": drift,
                "review_file": _quarantine(source, name, "membership", held),
            }
    if previous and not data.empty:
        # Minute feeds can use different closing conventions. Retain entire observed sessions.
        minute = name in ("stock_minute", "index_minute")
        identity = [k for k in keys if k != "time"] if minute else keys
        if name == "etf_share_flow":
            # Re-observing an undated quote tomorrow does not give it a new
            # vintage. Real announcement dates remain distinct disclosures.
            unknown = data.ann_date.isna()
            parts = []
            for mask, match in [(unknown, ["etf_code", "date"]), (~unknown, identity)]:
                if mask.any():
                    parts.append(unseen(source, name, data.loc[mask], previous, match, metrics, audit))
            data = pd.concat(parts, ignore_index=True)
        else:
            data = unseen(
                source,
                name,
                data,
                previous,
                identity,
                [] if minute else metrics,
                audit,
                disputed_groups=disputed_groups,
            )
    ambiguous = data.duplicated(keys, keep=False)
    if ambiguous.any():
        audit["ambiguous_review_file"] = _quarantine(source, name, "ambiguous", data.loc[ambiguous])
    rejected = preheld + int(ambiguous.sum()) + sum(date_issues.values())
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
    report: dict[str, object] = {
        "state": "conflict" if rejected else "ok", "added": len(data), "held": rejected
    }
    if audit:
        report.update(audit)
        if audit.keys() - {
            "repeat_publications",
            "verified_opening_replays",
            "verified_legacy_replays",
            "verified_replay_file",
        }:
            report["state"] = "conflict"
    report.update(executions)
    if projections and name in RANK_FIELDS:
        report["verified_event_projections"] = projections
    if date_issues:
        report["held_disclosure_dates"] = date_issues
    return report


# Age limits are conservative warnings, not proof that a source published new records.
MONTHLY_MAX_AGE = 55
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


def max_day(source, name, column, *, through=None):
    dates = []
    for path in files_for(source, name):
        pf = pq.ParquetFile(path)
        if column not in pf.schema_arrow.names:
            continue
        values = pf.read(columns=[column]).column(0).to_pandas()
        parsed = pd.to_datetime(values.astype("string"), format="mixed", errors="coerce")
        if through is not None:
            parsed = parsed.loc[parsed < pd.Timestamp(through) + pd.Timedelta(days=1)]
        last = parsed.max()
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
        if info.get("warning") and info.get("state") != "unverified":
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
        age = MONTHLY_MAX_AGE if name in MONTHLY else 14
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
        # A historical rebuild may already include disclosures beyond the market cutoff.
        cutoff = through if column == "pub_date" and name in WEEKLY_EXTRA_DATASETS else None
        if name == "north_holdings":
            from scripts.fulla_connect_direction import archive_counts

            markets = archive_counts(source, through)
            item["archive_markets"] = markets
            valid_day = markets["latest_northbound"]
            latest = date.fromisoformat(valid_day) if valid_day else None
            if latest is None and item.get("state") in {None, "ok", "cached", "checked", "empty"}:
                item.update(state="unverified", error="no_usable_northbound_records")
        else:
            latest = max_day(source, name, column, through=cutoff)
        item["as_of_field"] = column
        item["latest"] = str(latest) if latest else None
        item["freshness"] = (
            "unknown"
            if not latest
            else ("stale" if latest < through - timedelta(days=age) else "within_limit")
        )
        item.setdefault("state", "cached")
        if (info.get("conflicting_rows_held") or info.get("existing_key_changes")) and not info.get(
            "warning"
        ):
            item["state"] = "conflict"
        if item["freshness"] != "within_limit" or item["state"] in ("conflict", "unavailable", "failed"):
            print(f"::warning::{name} {item['state']} {column} {latest}, {item['freshness']}")
    return out
