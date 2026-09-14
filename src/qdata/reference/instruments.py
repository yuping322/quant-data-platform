"""Instrument master and deterministic provider-aware alias resolution."""
from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import Any

from qdata.api.models import AmbiguousInstrumentError

_NAMESPACE = uuid.UUID("4f9d3c8f-9f1b-5b17-9d13-0f1c4cbcb3c0")
LEGACY_DATE_SENTINEL = "0000-00-00"


def deterministic_instrument_id(mic: str, asset_type: str, initial_local_code: str, listing_date: date | str | None) -> str:
    listing = LEGACY_DATE_SENTINEL if listing_date is None else str(listing_date)
    return str(uuid.uuid5(_NAMESPACE, "|".join((mic, asset_type, initial_local_code, listing))))


class InstrumentMaster:
    def __init__(self, catalog: Any):
        self.catalog = catalog
        with catalog.write() as c:
            c.execute("CREATE TABLE IF NOT EXISTS instrument_master (instrument_id VARCHAR PRIMARY KEY, mic VARCHAR, asset_type VARCHAR, initial_local_code VARCHAR, listing_date DATE, identity_confidence VARCHAR, metadata_json JSON)")
            c.execute("CREATE TABLE IF NOT EXISTS instrument_alias (alias VARCHAR, instrument_id VARCHAR, provider VARCHAR, valid_from DATE, valid_to DATE, PRIMARY KEY(alias, provider, valid_from))")
            c.execute("CREATE TABLE IF NOT EXISTS universe_membership (universe VARCHAR, instrument_id VARCHAR, valid_from DATE, valid_to DATE, PRIMARY KEY(universe, instrument_id, valid_from))")
            c.execute("CREATE TABLE IF NOT EXISTS corporate_action (instrument_id VARCHAR, action_type VARCHAR, ex_date DATE, ratio DOUBLE, metadata_json JSON)")

    def upsert(self, *, mic: str, asset_type: str, initial_local_code: str, listing_date: date | str | None = None, identity_confidence: str | None = None, metadata: dict[str, Any] | None = None) -> str:
        iid = deterministic_instrument_id(mic, asset_type, initial_local_code, listing_date)
        confidence = identity_confidence or ("legacy_unknown" if listing_date is None else "verified")
        with self.catalog.write() as c:
            c.execute("INSERT OR REPLACE INTO instrument_master VALUES (?, ?, ?, ?, ?, ?, ?)", [iid, mic, asset_type, initial_local_code, listing_date, confidence, __import__('json').dumps(metadata or {}, default=str)])
        return iid

    def add_alias(self, alias: str, instrument_id: str, provider: str = "canonical", valid_from: date | None = None, valid_to: date | None = None) -> None:
        with self.catalog.write() as c:
            c.execute("INSERT OR REPLACE INTO instrument_alias VALUES (?, ?, ?, ?, ?)", [alias, instrument_id, provider, valid_from, valid_to])

    def resolve(self, alias: str, provider: str | None = None, at: date | None = None) -> str:
        sql = "SELECT instrument_id FROM instrument_alias WHERE alias=?"
        params: list[Any] = [alias]
        if provider:
            sql += " AND provider=?"; params.append(provider)
        if at:
            sql += " AND (valid_from IS NULL OR valid_from<=?) AND (valid_to IS NULL OR valid_to>=?)"; params.extend([at, at])
        with self.catalog._connect(read_only=True) as c:
            rows = c.execute(sql, params).fetchall()
        ids = sorted({r[0] for r in rows})
        if len(ids) != 1:
            raise AmbiguousInstrumentError(f"Alias {alias!r} resolves to {len(ids)} instruments")
        return ids[0]


__all__ = ["InstrumentMaster", "LEGACY_DATE_SENTINEL", "deterministic_instrument_id"]
