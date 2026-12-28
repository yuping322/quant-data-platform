"""Instrument master and deterministic provider-aware alias resolution.

A code string is not an identity.  ``600000.SH`` is an alias that belongs to a
provider and a validity window; the canonical ``instrument_id`` is derived from
facts that do not change when a ticker is reused after a delisting.
"""
from __future__ import annotations

import json
import uuid
from datetime import date
from typing import Any

from qdata.api.models import AmbiguousInstrumentError

_NAMESPACE = uuid.UUID("4f9d3c8f-9f1b-5b17-9d13-0f1c4cbcb3c0")
LEGACY_DATE_SENTINEL = "0000-00-00"

# valid_from is part of the alias primary key, so an "always valid" alias
# still needs a concrete lower bound rather than NULL.
ALIAS_EPOCH = date(1900, 1, 1)

REFERENCE_DDL = """
CREATE TABLE IF NOT EXISTS instrument_master (
    instrument_id VARCHAR PRIMARY KEY,
    mic VARCHAR,
    asset_type VARCHAR,
    initial_local_code VARCHAR,
    listing_date DATE,
    identity_confidence VARCHAR,
    metadata_json JSON
);

CREATE TABLE IF NOT EXISTS instrument_alias (
    alias VARCHAR,
    instrument_id VARCHAR,
    provider VARCHAR,
    valid_from DATE,
    valid_to DATE,
    PRIMARY KEY (alias, provider, valid_from)
);

CREATE TABLE IF NOT EXISTS universe_membership (
    universe VARCHAR,
    instrument_id VARCHAR,
    valid_from DATE,
    valid_to DATE,
    PRIMARY KEY (universe, instrument_id, valid_from)
);

CREATE TABLE IF NOT EXISTS corporate_action (
    instrument_id VARCHAR,
    action_type VARCHAR,
    ex_date DATE,
    ratio DOUBLE,
    metadata_json JSON
);
"""


def deterministic_instrument_id(
    mic: str, asset_type: str, initial_local_code: str, listing_date: date | str | None
) -> str:
    listing = LEGACY_DATE_SENTINEL if listing_date is None else str(listing_date)
    return str(uuid.uuid5(_NAMESPACE, "|".join((mic, asset_type, initial_local_code, listing))))


class InstrumentMaster:
    """Reference tables living beside the catalog.

    Use :meth:`create` from a writer and :meth:`attach` from a reader; attaching
    never creates tables, so a read-only client cannot mutate the catalog just by
    resolving a symbol.
    """

    def __init__(self, catalog: Any, *, ensure_schema: bool = True):
        self.catalog = catalog
        if ensure_schema:
            with catalog.write() as c:
                c.execute(REFERENCE_DDL)

    @classmethod
    def create(cls, catalog: Any) -> InstrumentMaster:
        return cls(catalog, ensure_schema=True)

    @classmethod
    def attach(cls, catalog: Any) -> InstrumentMaster:
        """Read-only view; raises when the reference tables were never created."""
        if not catalog.path.exists():
            raise FileNotFoundError(str(catalog.path))
        with catalog.connect() as c:
            names = {row[0] for row in c.execute("SHOW TABLES").fetchall()}
        if "instrument_alias" not in names:
            raise RuntimeError("instrument reference tables are not initialized")
        return cls(catalog, ensure_schema=False)

    def upsert(
        self, *, mic: str, asset_type: str, initial_local_code: str,
        listing_date: date | str | None = None, identity_confidence: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        iid = deterministic_instrument_id(mic, asset_type, initial_local_code, listing_date)
        confidence = identity_confidence or ("legacy_unknown" if listing_date is None else "verified")
        with self.catalog.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO instrument_master VALUES (?, ?, ?, ?, ?, ?, ?)",
                [iid, mic, asset_type, initial_local_code, listing_date, confidence,
                 json.dumps(metadata or {}, default=str, allow_nan=False)],
            )
        return iid

    def add_alias(
        self, alias: str, instrument_id: str, provider: str = "canonical",
        valid_from: date | None = None, valid_to: date | None = None,
    ) -> None:
        with self.catalog.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO instrument_alias VALUES (?, ?, ?, ?, ?)",
                [alias, instrument_id, provider, valid_from or ALIAS_EPOCH, valid_to],
            )

    def resolve(self, alias: str, provider: str | None = None, at: date | None = None) -> str:
        """Resolve one alias.

        Raises :class:`KeyError` when nothing matches and
        :class:`AmbiguousInstrumentError` when more than one instrument does --
        two very different failures that must not share a code path.
        """
        sql = "SELECT DISTINCT instrument_id FROM instrument_alias WHERE alias=?"
        params: list[Any] = [alias]
        if provider:
            sql += " AND provider=?"
            params.append(provider)
        if at:
            sql += " AND (valid_from IS NULL OR valid_from<=?) AND (valid_to IS NULL OR valid_to>=?)"
            params.extend([at, at])
        with self.catalog.connect() as c:
            rows = c.execute(sql, params).fetchall()
        ids = sorted({r[0] for r in rows})
        if not ids:
            raise KeyError(alias)
        if len(ids) > 1:
            raise AmbiguousInstrumentError(f"Alias {alias!r} resolves to {len(ids)} instruments: {ids}")
        return ids[0]

    def register_symbol(self, symbol: str, *, mic: str = "XSHG", asset_type: str = "equity") -> str:
        """Convenience used by ingestion to seed identity from a bare code."""
        iid = self.upsert(mic=mic, asset_type=asset_type, initial_local_code=symbol)
        self.add_alias(symbol, iid, provider="canonical")
        return iid

    def count(self) -> int:
        with self.catalog.connect() as c:
            return int(c.execute("SELECT count(*) FROM instrument_master").fetchone()[0])


__all__ = [
    "ALIAS_EPOCH",
    "LEGACY_DATE_SENTINEL",
    "REFERENCE_DDL",
    "InstrumentMaster",
    "deterministic_instrument_id",
]
