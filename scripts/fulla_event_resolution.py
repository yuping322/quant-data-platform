"""Evidence checks for append-only FullA event and security directory replays."""

import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series

_PLEDGE_ORDER = (
    "pledgee",
    "start_date",
    "end_date",
    "is_release",
    "release_date",
    "pledge_shares",
    "is_buyback",
)
RANK_FIELDS = {
    "shareholder_changes": ("after_shares", "change_shares", "avg_price"),
    "equity_pledge": _PLEDGE_ORDER,
    "stock_pledge_detail": _PLEDGE_ORDER,
}
PROJECTION_TABLES = {*RANK_FIELDS, "analyst_report", "repurchase"}

# Require the original group and non-trivial measurements. A missing period,
# seat reason or trade direction can never suffice on its own.
REPLAY_GROUPS = {
    "repurchase": {"symbol", "announce_date", "status"},
    "dragon_tiger_detail": {"symbol", "date", "broker"},
    "shareholder_changes": {"symbol", "announce_date", "shareholder"},
}


def confirm_retired_exclusions(pages, outside, observed):
    """Verify excluded identifiers individually. Never convert them to an in-scope ticker."""
    fields = ["ts_code", "symbol", "name", "industry", "list_date", "delist_date", "list_status"]
    if not set(fields) <= set(outside) or not 0 < len(outside) <= 10 or outside.ts_code.duplicated().any():
        return 0
    checked = 0
    for _, listing in outside[fields].iterrows():
        raw = listing.astype("string").str.strip()
        if raw.drop(labels="industry").isna().any() or not raw["name"]:
            continue
        if (
            raw.list_status != "D"
            or raw.ts_code not in {f"{raw.symbol}.{m}" for m in ("SH", "SZ", "BJ")}
            or not raw.symbol.isascii()
            or not raw.symbol.isalnum()
            or not 5 <= len(raw.symbol) <= 10
            or raw.symbol.isdigit()
        ):
            continue
        dates = parse_date_series(raw[["list_date", "delist_date"]])
        if not dates.list_date <= dates.delist_date <= pd.Timestamp(observed):
            continue
        try:
            answer = pages("stock_basic", ts_code=raw.ts_code, list_status="D", fields=",".join(fields))
        except Exception:
            break
        if len(answer) == 1 and set(fields) <= set(answer):
            second = answer[fields].iloc[0].astype("string").str.strip()
            if second.equals(raw):
                checked += 1
    return checked


def qualified_listings(old, data):
    """Compare a legacy six-digit listing only with a unique qualified code."""
    bare = old.symbol.astype("string").str.fullmatch(r"\d{6}", na=False)
    if not bare.any():
        return old
    codes = data.symbol.astype("string").drop_duplicates()
    codes = codes[codes.str.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", na=False)]
    stems = codes.str[:6]
    legacy = old.loc[bare, "symbol"].astype("string")
    if legacy.isin(stems[stems.duplicated(keep=False)]).any():
        raise ValueError("ambiguous historical listing code")
    aliases = dict(zip(stems, codes, strict=True))
    original = old.symbol.astype("string")
    return old.assign(symbol=original.map(aliases).astype("string").fillna(original))


def _event_anchors(name, rows):
    """Require measurements beyond a synthetic rank in every reported copy."""
    if name == "shareholder_changes":
        if not {"after_shares", "change_shares", "direction"} <= set(rows):
            return pd.Series(False, index=rows.index)
        after = pd.to_numeric(rows.after_shares, errors="coerce")
        change = pd.to_numeric(rows.change_shares, errors="coerce")
        increase = rows.direction.eq("IN") & change.gt(0) & after.ge(change)
        decrease = rows.direction.eq("DE") & change.lt(0) & after.ge(0)
        return (increase | decrease).fillna(False)
    if not {"pledgee", "start_date", "pledge_shares"} <= set(rows):
        return pd.Series(False, index=rows.index)
    shares = pd.to_numeric(rows.pledge_shares, errors="coerce")
    start = parse_date_series(rows.start_date)
    anchors = rows.pledgee.astype("string").str.strip().ne("") & start.notna() & shares.gt(0)
    for col in ("end_date", "release_date"):
        if col in rows:
            anchors &= rows[col].isna() | parse_date_series(rows[col]).ge(start)
    return anchors.fillna(False)


def _ranked_projections(name, data, keys, metrics, repeated):
    """Compare all tied rows together. Never assign a rank from a disputed ratio."""
    rows = data.loc[repeated]
    groups = rows.groupby(keys, dropna=False, sort=False).ngroup()
    fields = rows[metrics]
    # Missing dimensions of the event itself cannot establish identity.
    dimensions = [c for c in (*RANK_FIELDS[name], "_source") if c in rows]
    anchors = _event_anchors(name, rows) & rows[keys].notna().all(axis=1)
    anchors &= ~fields.isin([np.inf, -np.inf]).any(axis=1)
    valid = anchors.groupby(groups).all()
    if dimensions:
        valid &= rows[dimensions].groupby(groups).nunique(dropna=False).eq(1).all(axis=1)
    counts = fields.groupby(groups).nunique(dropna=True)
    valid &= counts.le(1).all(axis=1)
    # One *actual* row must contain the entire union of observations. This
    # rules out complementary fragments and does not depend on source order.
    complete = fields.notna().sum(axis=1).eq(groups.map(counts.gt(0).sum(axis=1)))
    valid &= complete.groupby(groups).sum().eq(1)
    return data.drop(index=rows.index[groups.map(valid) & ~complete])


def complete_observations(name, data, keys, metrics):
    """Keep an actual complete row only if all its duplicates are projections."""
    if name not in PROJECTION_TABLES or not metrics:
        return data
    repeated = data.duplicated(keys, keep=False)
    if not repeated.any():
        return data
    data = data.reset_index(drop=True)
    if name in RANK_FIELDS:
        return _ranked_projections(name, data, keys, metrics, repeated.to_numpy())
    skip = []
    for _, rows in data.loc[repeated.to_numpy()].groupby(keys, dropna=False, sort=False):
        observations = rows[metrics]
        if observations.nunique(dropna=True).gt(1).any():
            continue
        if name == "repurchase":
            anchors = observations.reindex(columns=["repurchase_shares", "repurchase_amount"])
            if not anchors.gt(0).all(axis=0).any():
                continue
        full = observations.notna().sum(axis=1).eq(observations.notna().any().sum())
        if full.sum() == 1:
            skip.extend(rows.index[~full])
    return data.drop(index=skip)


def legacy_alignment_inputs(old, fresh, keys):
    """Only a complete, undisputed group may establish an old rank or direction."""
    if old.empty:
        return old, fresh
    missing = {
        key: pd.Series(pd.NA, index=old.index, dtype=dtype)
        for key, dtype in (("rank", "Int64"), ("direction", "string"))
        if key in keys and key not in old
    }
    if missing:
        old = old.assign(**missing)
    if fresh.empty or not old[keys].isna().any().any():
        return old, fresh
    disputed = fresh[keys].isna().any(axis=1) | fresh.duplicated(keys, keep=False)
    if not disputed.any():
        return old, fresh
    group = [k for k in keys if k not in {"direction", "rank"}]
    blocked = pd.MultiIndex.from_frame(fresh.loc[disputed, group])
    eligible = ~pd.MultiIndex.from_frame(fresh[group]).isin(blocked)
    return old, fresh.loc[eligible]


def replay_metrics(name):
    contract = DEFAULT_CONTRACTS.get(name)
    return [c for c in contract.field_names if c not in (*contract.storage_key, "_source")]


def seat_replay_proof(data, parts, disputed):
    """Verify full seat groups across shards and different historical key masks.

    A complete archived seat can disambiguate a second row with no reason.
    Every old and new observation must participate in one forced assignment.
    The replay never changes a published key or appends an inferred row.
    """
    from scripts.fulla_seats import DETAIL, GROUP, MONEY, _forced_pairs

    if not parts or not disputed or not set(GROUP + DETAIL) <= set(data):
        return set()
    fields = GROUP + DETAIL + MONEY
    current = data.reindex(columns=fields).reset_index(drop=True)
    old = pd.concat([p.reindex(columns=fields) for p in parts], ignore_index=True)
    for rows in (current, old):
        rows["date"] = parse_date_series(rows.date, errors="raise")
        for key in ("broker", "symbol", "reason", "type"):
            rows[key] = rows[key].astype("string").str.strip()
    if old[GROUP].isna().any().any():
        return set()
    groups = pd.MultiIndex.from_frame(current[GROUP])
    candidates = groups[sorted(disputed)]
    current = current.loc[groups.isin(candidates)]
    old = old.loc[pd.MultiIndex.from_frame(old[GROUP]).isin(candidates)]
    if old.empty:
        return set()
    bad = current.duplicated(GROUP + DETAIL, keep=False) | current[GROUP + DETAIL].isna().any(axis=1)
    bad |= current[MONEY].isin([np.inf, -np.inf]).any(axis=1)
    pairs = old.assign(_old=old.index).merge(
        current.assign(_new=current.index), on=GROUP, suffixes=("", "_new")
    )
    amounts = pairs[MONEY]
    valid = amounts.notna().sum(axis=1).ge(2) & amounts.fillna(0).ne(0).any(axis=1)
    for key in DETAIL + MONEY:
        valid &= pairs[key].isna() | pairs[key].eq(pairs[key + "_new"]).fillna(False)
    # If the replay adds a third amount it must reconcile with both observed sides.
    full = pairs[[f"{k}_new" for k in MONEY]].notna().all(axis=1)
    discrepancy = (pairs.buy_amount_new - pairs.sell_amount_new - pairs.net_amount_new).abs()
    valid &= ~full | discrepancy.le(0.01)
    matches = _forced_pairs(pairs.loc[valid, ["_old", "_new"]])
    missing = old.loc[~old.index.isin(matches._old), GROUP]
    unmatched = current.loc[bad | ~current.index.isin(matches._new), GROUP]
    blocked = pd.MultiIndex.from_frame(pd.concat([missing, unmatched], ignore_index=True))
    return set(current.index[~groups[current.index].isin(blocked)]) & disputed


def verified_replays(name, data, old, current_keys, old_keys):
    """Prove one-to-one replays. Never infer an identity by order or partial amount alone."""
    if name not in REPLAY_GROUPS or not REPLAY_GROUPS[name].issubset(current_keys.names):
        return set()
    # A missing dimension (seat reason, filing period, trade direction) can
    # collapse several events into the same old key. Require a full bijection
    # on independent measurements, then compare every remaining claim.
    anchors = {
        "repurchase": ["repurchase_shares", "repurchase_amount"],
        "dragon_tiger_detail": ["buy_amount", "sell_amount", "net_amount"],
        "shareholder_changes": ["change_shares", "after_shares"],
    }[name]

    def measured(frame, index):
        observations = frame.reindex(columns=anchors).reset_index(drop=True)
        return pd.MultiIndex.from_frame(pd.concat([index.to_frame(index=False), observations], axis=1))

    incoming = measured(data, current_keys)
    archived = measured(old, old_keys)
    unique = ~incoming.duplicated(keep=False) & incoming.isin(archived[~archived.duplicated(keep=False)])
    positions = np.flatnonzero(unique)
    if not len(positions):
        return set()
    left = data.iloc[positions].reset_index(drop=True)
    right = old.set_index(archived)
    right = right[~right.index.duplicated(keep=False)].reindex(incoming[unique]).reset_index(drop=True)
    same = pd.Series(True, index=left.index)
    if "rank" in right:
        same &= right["rank"].isna() | right["rank"].eq(left["rank"]).fillna(False)
    metrics = replay_metrics(name)
    x, y = left.reindex(columns=metrics), right.reindex(columns=metrics)
    for col in metrics:
        # A later quote can fill missing price bounds, but it may never
        # contradict either bound or supply an absent volume/amount anchor.
        if name == "repurchase" and col in ("price_low", "price_high"):
            same &= y[col].isna() | x[col].eq(y[col]).fillna(False)
        else:
            same &= (x[col].isna() & y[col].isna()) | x[col].eq(y[col]).fillna(False)
    same &= ~x.isin([np.inf, -np.inf]).any(axis=1)
    if name == "repurchase":
        same &= x.repurchase_shares.gt(0) & x.repurchase_amount.gt(0)
        bounds = x[["price_low", "price_high"]]
        same &= (bounds.isna() | bounds.gt(0)).all(axis=1)
        same &= bounds.isna().any(axis=1) | x.price_low.le(x.price_high)
    elif name == "dragon_tiger_detail":
        same &= x.notna().sum(axis=1).ge(2) & x.fillna(0).ne(0).any(axis=1)
        complete = x[anchors].notna().all(axis=1)
        same &= ~complete | (x.buy_amount - x.sell_amount - x.net_amount).abs().le(0.01)
    elif name == "shareholder_changes":
        same &= x.change_shares.abs().gt(0) & x.after_shares.notna()
    exact = positions[same.fillna(False).to_numpy(dtype=bool)]
    # Reject an entire group on missing, duplicated or extra witnesses.
    missing_left = current_keys[~np.isin(np.arange(len(data)), exact)]
    missing_right = old_keys[~archived.isin(incoming[exact])]
    return set(exact[~current_keys[exact].isin(missing_left) & ~current_keys[exact].isin(missing_right)])


def daily_insider_trades(data, keys):
    """Consolidate disjoint trading methods at the contract's trader/day grain.

    Accept only one same-direction execution per distinct method with the
    same reported closing position. Leave possible amendments unresolved.
    """
    required = ["change_shares", "change_price", "hold_shares_after", "relation", "change_type"]
    if not set(required) <= set(data):
        return data, data.iloc[:0]
    data = data.reset_index(drop=True)
    duplicates = data.duplicated(keys, keep=False)
    accepted, daily = [], []
    methods = {"竞价交易", "大宗交易", "盘后定价"}
    for _, rows in data.loc[duplicates].groupby(keys, dropna=False, sort=False):
        if (
            rows[required].isna().any().any()
            or not rows.relation.eq("本人").all()
            or not rows.change_type.is_unique
            or not rows.change_type.isin(methods).all()
            or rows.hold_shares_after.nunique() != 1
            or not np.isfinite(rows[required[:3]].to_numpy(dtype=float)).all()
            or not rows.change_price.gt(0).all()
        ):
            continue
        volume = rows.change_shares
        total = volume.sum()
        closing = rows.hold_shares_after.iloc[0]
        if (
            not (volume.gt(0).all() or volume.lt(0).all())
            or not volume.mod(1).eq(0).all()
            or closing < 0
            or closing % 1
            or closing < total
        ):
            continue
        record = rows.sort_values("change_type").iloc[:1].copy()
        record["change_shares"] = total
        record["change_price"] = np.average(rows.change_price, weights=volume.abs())
        record["change_type"] = ",".join(sorted(rows.change_type))
        daily.append(record)
        accepted.extend(rows.index)
    if not daily:
        return data, data.iloc[:0]
    return pd.concat([data.drop(index=accepted), *daily], ignore_index=True), data.loc[accepted]
