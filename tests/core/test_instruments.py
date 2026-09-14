"""Instrument identity."""
from __future__ import annotations

import pytest

from qdata.api import AmbiguousInstrumentError
from qdata.catalog import Catalog
from qdata.reference import InstrumentMaster, deterministic_instrument_id


def test_identity_is_deterministic_and_listing_aware():
    a = deterministic_instrument_id("XSHG", "equity", "600000", "1999-11-10")
    b = deterministic_instrument_id("XSHG", "equity", "600000", "1999-11-10")
    assert a == b
    # A reused ticker with a different listing date is a different instrument.
    assert a != deterministic_instrument_id("XSHG", "equity", "600000", "2020-01-01")


def test_resolution_distinguishes_unknown_from_ambiguous(tmp_path):
    master = InstrumentMaster.create(Catalog(tmp_path))
    first = master.upsert(mic="XSHG", asset_type="equity", initial_local_code="600000",
                          listing_date="1999-11-10")
    master.add_alias("600000.SH", first)
    assert master.resolve("600000.SH") == first

    with pytest.raises(KeyError):
        master.resolve("nope")

    second = master.upsert(mic="XSHG", asset_type="fund", initial_local_code="600000",
                           listing_date="2020-01-01")
    master.add_alias("600000.SH", second, provider="other")
    with pytest.raises(AmbiguousInstrumentError):
        master.resolve("600000.SH")
    # Naming the provider disambiguates rather than guessing.
    assert master.resolve("600000.SH", provider="other") == second


def test_attach_refuses_an_uninitialised_catalog(tmp_path):
    with pytest.raises((FileNotFoundError, RuntimeError)):
        InstrumentMaster.attach(Catalog(tmp_path, read_only=True))


def test_missing_listing_date_is_marked_not_invented(tmp_path):
    master = InstrumentMaster.create(Catalog(tmp_path))
    iid = master.upsert(mic="XSHG", asset_type="equity", initial_local_code="000001")
    with Catalog(tmp_path).connect() as conn:
        confidence = conn.execute(
            "SELECT identity_confidence FROM instrument_master WHERE instrument_id=?", [iid]
        ).fetchone()[0]
    assert confidence == "legacy_unknown"
