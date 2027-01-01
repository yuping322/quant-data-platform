"""Retain later rechecks separately when the effective date of an amendment is unknown."""

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import shanghai_now
from scripts.fulla_coverage import _quarantine, keys_for


def record_observations(source, name, pairs, witness, stats):
    """Store only individually corroborated revisions. Do not advance any historical key."""
    if not pairs:
        return
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    before = pd.concat([old for old, _ in pairs], ignore_index=True)
    after = pd.concat([new for _, new in pairs], ignore_index=True)
    identities = keys_for(after, keys)
    if (
        identities.has_duplicates
        or after[keys].isna().any().any()
        or not keys_for(before, keys).equals(identities)
    ):
        raise ValueError("Ambiguous revision identity")
    fields = [f for f in contract.field_names if f not in (*keys, "_source")]
    prior = before.reindex(columns=fields).add_prefix("published_")
    current = after.reindex(columns=keys + fields)
    seen = shanghai_now()
    record = pd.concat([current, prior], axis=1).assign(observed_at=seen, verification_source=witness)
    evidence = _quarantine(source, name, "confirmed_observations", record)
    stats["confirmed_observations"] = {
        "rows": len(record),
        "observed_at": seen.isoformat(),
        "file": evidence,
    }
