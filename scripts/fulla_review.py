"""Archive only entire review files independently matched to a verified published snapshot."""

import json
import os
import re
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import _auction_replays
from scripts.fulla_demand import _index, _inspect
from scripts.fulla_event_resolution import qualified_listings
from scripts.fulla_release import POINTER, read_receipt, remote, sid, snapshot
from scripts.fulla_snapshot import digest

# These small projections can be checked against every published version of each key.
SCOPE = {
    "analyst_report",
    "audit_opinion",
    "option_stats",
    "broker_recommend",
    "call_auction",
    "chip_distribution",
    "stock_info",
    "stock_announcement",
    "etf_nav_premium",
    "dragon_tiger_detail",
    "shareholder_changes",
    "repurchase",
    "fund_nav",
}
BASE = "disclosure_review/existing_keys"
PATTERN = re.compile(r"([a-z][a-z_0-9]*)/[a-f0-9]{64}\.parquet")


def _auction_keys(frame):
    keys = frame[["symbol", "date"]].copy()
    keys["symbol"] = keys.symbol.astype("string").str.strip()
    keys["date"] = parse_date_series(keys.date, errors="raise")
    if keys.isna().any().any() or keys.symbol.eq("").any():
        raise ValueError("Incomplete auction key")
    return keys


def ambiguous_auction_files(candidates):
    """Two files claiming a single opening match must be reviewed together."""
    if not candidates:
        return set()
    try:
        keys = pd.concat(
            [_auction_keys(frame).assign(path=path) for path, frame in candidates.items()],
            ignore_index=True,
        )
    except (TypeError, KeyError, ValueError):
        # A malformed file could hide a claim to any of these keys.
        return set(candidates)
    return set(keys.loc[keys.duplicated(["symbol", "date"], keep=False), "path"])


def _auction_match(candidate, published):
    values = ["price", "volume", "amount"]
    fields = [*values, "time", "_source"]
    if not set(fields) <= set(candidate) & set(published):
        return False
    try:
        new = candidate.set_index(pd.MultiIndex.from_frame(_auction_keys(candidate)))
        old = published.set_index(pd.MultiIndex.from_frame(_auction_keys(published)))
    except (TypeError, KeyError, ValueError):
        return False
    old = old.loc[old.index.isin(new.index)]
    if not new.index.is_unique or not old.index.is_unique or len(old) != len(new):
        return False
    old = old.reindex(new.index)
    for frame in (new, old):
        if (
            frame[fields].isna().any().any()
            or not frame["_source"].eq("tencent.opening_print").all()
            or not all(pd.api.types.is_numeric_dtype(frame[field]) for field in values)
            or not np.isfinite(frame[values]).all().all()
            or not frame[values].gt(0).all().all()
        ):
            return False
    pairs = new[fields].join(old[fields].add_suffix("_old"), validate="1:1")
    # Only a lower-precision snapshot may replay an archived execution.
    # An incoming exact tick is extra evidence and must stay in review.
    if not _auction_replays(pairs).all():
        return False
    extra = set(candidate) - {"date", "symbol", *fields}
    for field in extra:
        mask = new[field].notna()
        if mask.any() and (
            field not in DEFAULT_CONTRACTS.get("call_auction").field_names
            or field not in old
            or not new.loc[mask, field].eq(old.loc[mask, field]).fillna(False).all()
        ):
            return False
    return True


def nav_pair_summary(candidates):
    """Count shared NAV revisions without using a projection as independent evidence."""
    inputs = []
    keys = ["code", "date", "ann_date"]
    for name, mapping in (
        ("etf_nav_premium", {"etf_code": "code"}),
        ("fund_nav", {"fund_code": "code", "nav": "unit_nav", "acc_nav": "accum_nav"}),
    ):
        if not candidates.get(name):
            return {}
        frame = pd.concat(candidates[name], ignore_index=True).rename(columns=mapping)
        frame = frame.reindex(columns=[*keys, "unit_nav", "accum_nav", "close", "premium_rate", "_source"])
        for key in ("date", "ann_date"):
            frame[key] = parse_date_series(frame[key])
        frame["code"] = frame.code.astype("string")
        inputs.append(frame.dropna(subset=keys))
    left, right = inputs
    pairs = left.loc[~left.duplicated(keys, keep=False)].merge(
        right.loc[~right.duplicated(keys, keep=False)], on=keys, suffixes=("", "_fund"), validate="1:1"
    )
    shared = pairs["_source"].eq("fund_nav") & pairs["_source_fund"].eq("fund_nav")
    for field in ("unit_nav", "accum_nav"):
        shared &= pairs[field].notna() & pairs[field].eq(pairs[field + "_fund"])
    nav = pd.to_numeric(pairs.unit_nav, errors="coerce")
    close = pd.to_numeric(pairs.close, errors="coerce")
    premium = pd.to_numeric(pairs.premium_rate, errors="coerce")
    valid = np.isfinite(nav) & nav.gt(0) & np.isfinite(close) & close.gt(0)
    equation = valid & premium.eq(close / nav.where(valid) - 1)
    return {
        "unique_shared_keys": len(pairs),
        "same_source_values": int(shared.sum()),
        "different_or_unverified": len(pairs) - int(shared.sum()),
        "verified_premium_formula": int(equation.sum()),
    }


def reconciled(name, candidate, published):
    """Require a unique counterpart and match every non-null claim, not just the key."""
    if name not in SCOPE or candidate.empty or published.empty:
        return False
    if name == "call_auction":
        return _auction_match(candidate, published)
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    if not set(keys) <= set(candidate) & set(published):
        return False
    if name == "stock_info":
        # Only the verified snapshot can supply an exchange for a bare code.
        try:
            candidate = qualified_listings(candidate, published)
            published = qualified_listings(published, published)
        except ValueError:
            return False
    if candidate[keys].isna().any().any() or candidate.duplicated(keys).any():
        return False
    ignored = {"_source"}
    if name == "broker_recommend":
        # Date is the observation day for a monthly membership, not a trading date.
        ignored.add("date")
    fields = [c for c in candidate if c not in ignored and c not in keys and candidate[c].notna().any()]
    if not set(fields) <= set(published) & set(contract.field_names):
        return False
    if not fields and name != "broker_recommend":
        return False
    old = published.set_index(keys)
    incoming = candidate.set_index(keys)
    old = old.loc[old.index.isin(incoming.index)]
    if old.index.has_duplicates or len(old) != len(incoming):
        return False
    old = old.reindex(incoming.index)
    for field in fields:
        mask = incoming[field].notna()
        if not incoming.loc[mask, field].eq(old.loc[mask, field]).fillna(False).all():
            return False
    return True


def archive(lake, local, relative, pointer, receipt):
    """Keep original bytes, and keep active receipt links in place."""
    if not PATTERN.fullmatch(relative) or relative.split("/")[0] not in SCOPE:
        raise ValueError("Not an eligible review file")
    source = f"{lake}/{BASE}/{relative}"
    dest = f"{lake}/_backup/resolved/{sid(pointer)}/{BASE}/{relative}"
    original = local.read_bytes()
    if remote("cat", lake + "/" + POINTER) != pointer or remote("cat", source) != original:
        raise ValueError("Review baseline changed")
    if relative.encode() in receipt:
        remote("copyto", source, dest, "--immutable", "--checksum")
        disposition = "copied_with_reference"
    else:
        remote("moveto", source, dest, "--immutable", "--checksum")
        disposition = "archived"
    if remote("cat", dest) != original:
        raise ValueError("Review archive mismatch")
    return disposition


def check(root, lake, apply=False):
    pointer = remote("cat", lake + "/" + POINTER)
    current = sid(pointer)
    doc = json.loads(remote("cat", f"{lake}/snapshots/{current}.json"))
    snapshot(doc, current)
    receipt = read_receipt(lake, doc)
    parts = _index(doc, json.loads(receipt)["routine"])
    paths = remote("lsf", f"{lake}/{BASE}", "-R", "--files-only").decode().splitlines()
    if len(paths) != len(set(paths)):
        raise ValueError("Ambiguous review inventory")
    selected = defaultdict(list)
    for path in paths:
        match = PATTERN.fullmatch(path)
        if match and match[1] in SCOPE and match[1] in parts:
            selected[match[1]].append(path)
    files = [f"{BASE}/{p}" for group in selected.values() for p in group]
    for name in selected:
        for part in parts[name].values():
            files.extend(f"{part['path']}/{f}" for f in ("_COMMITTED", "data.parquet"))
    print("Snapshot", current, "review files", len(paths), "in scope", sum(map(len, selected.values())))
    if not files:
        return
    (root / "list").write_text("\n".join(files) + "\n")
    remote("copy", lake, root, "--files-from", root / "list", "--no-traverse", "--transfers", 5)
    ready = {}
    nav = {}
    for name, group in sorted(selected.items()):
        frames = []
        for part in parts[name].values():
            _inspect(root, part, list(DEFAULT_CONTRACTS.get(name).field_names))
            frames.append(pq.ParquetFile(root / part["path"] / "data.parquet").read().to_pandas())
        published = pd.concat(frames, ignore_index=True)
        if len(published) != doc["metadata"]["rows"][name]:
            raise ValueError("Incomplete published observations")
        count = rows = 0
        candidates = {path: pd.read_parquet(root / BASE / path) for path in group}
        blocked = set()
        if name == "call_auction":
            blocked = ambiguous_auction_files(candidates)
            if any(path.startswith("call_auction/") and path not in candidates for path in paths):
                blocked = set(candidates)
            print("Opening files with unresolved key overlap", len(blocked))
        elif name in {"fund_nav", "etf_nav_premium"}:
            nav[name] = list(candidates.values())
        for path, candidate in candidates.items():
            local = root / BASE / path
            if path not in blocked and reconciled(name, candidate, published):
                count += 1
                rows += len(candidate)
                ready[path] = {"sha256": digest(local), "rows": len(candidate)}
        print(name, "eligible files", count, "eligible rows", rows, "unresolved files", len(group) - count)
    if summary := nav_pair_summary(nav):
        print("NAV projection check", summary)
    if remote("cat", lake + "/" + POINTER) != pointer:
        raise ValueError("Production baseline changed")
    if apply and ready:
        if any(path.startswith("call_auction/") for path in ready):
            live = remote("lsf", f"{lake}/{BASE}", "-R", "--files-only").decode().splitlines()
            if sorted(live) != sorted(paths):
                raise ValueError("Review inventory changed")
        evidence = root / "evidence.json"
        evidence.write_text(
            json.dumps({"snapshot": current, "matched": ready}, sort_keys=True, allow_nan=False)
        )
        target = f"{lake}/_backup/resolved/{current}/{digest(evidence)}.json"
        remote("copyto", evidence, target, "--immutable", "--checksum")
        if remote("cat", target) != evidence.read_bytes():
            raise ValueError("Reconciliation receipt mismatch")
        for relative in ready:
            print(relative.split("/")[0], archive(lake, root / BASE / relative, relative, pointer, receipt))


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        check(Path(temp), os.environ["LAKE"], os.environ.get("APPLY") == "true")
