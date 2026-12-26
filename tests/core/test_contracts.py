"""Dataset contracts."""
from __future__ import annotations

import pytest

from qdata.contracts import DEFAULT_CONTRACTS, FIELD_METADATA, documented_field_ratio


def test_every_legacy_table_has_a_contract():
    assert len(DEFAULT_CONTRACTS) == 115
    assert all(c.primary_key and c.fields for c in DEFAULT_CONTRACTS.list())


def test_curated_price_fields_declare_unit_and_currency():
    """Without units a cross-source mismatch (shares vs lots) is undetectable."""
    daily = DEFAULT_CONTRACTS.get("stock_daily")
    assert daily.field("volume").unit == "shares"
    assert daily.field("amount").unit == "currency"
    assert daily.field("close").currency == "CNY"
    assert daily.field("change_pct").unit == "percent"
    for name in ("open", "high", "low", "close", "volume", "amount"):
        assert daily.field(name).description, f"{name} has no description"


def test_curated_datasets_are_fully_documented():
    for name in ("stock_daily", "stock_valuation", "adj_factor", "trading_calendar"):
        contract = DEFAULT_CONTRACTS.get(name)
        undocumented = [f.name for f in contract.fields if not f.description and f.name != "_source"]
        assert not undocumented, f"{name} has undocumented fields: {undocumented}"


def test_documented_ratio_is_tracked():
    assert 0.0 < documented_field_ratio(DEFAULT_CONTRACTS.list()) <= 1.0


def test_restatable_datasets_are_point_in_time():
    for name in ("financial_income", "financial_balance", "financial_cashflow"):
        semantics = DEFAULT_CONTRACTS.get(name).time_semantics
        assert semantics.pit_policy == "required"
        assert semantics.available_at_field


def test_a_business_time_field_is_never_reused_as_the_disclosure_time():
    """One column cannot be both when the period ended and when it became knowable."""
    for contract in DEFAULT_CONTRACTS.list():
        semantics = contract.time_semantics
        if semantics.available_at_field:
            assert semantics.available_at_field != semantics.business_time_field, contract.name


def test_adjustment_is_only_offered_where_a_factor_dataset_exists():
    for contract in DEFAULT_CONTRACTS.list():
        policy = contract.adjustment_policy
        if set(policy.supported) - {"none"}:
            assert policy.factor_dataset, f"{contract.name} offers adjustment with no factor dataset"
            assert DEFAULT_CONTRACTS.get_or_none(policy.factor_dataset) is not None
            assert policy.adjusted_fields


def test_partition_spec_is_always_a_real_field():
    for contract in DEFAULT_CONTRACTS.list():
        if contract.partition_spec:
            assert contract.partition_spec in contract.field_names, contract.name


def test_overlay_never_invents_a_field():
    for name, field_annotations in FIELD_METADATA.items():
        contract = DEFAULT_CONTRACTS.get_or_none(name)
        assert contract is not None, f"overlay describes unknown dataset {name}"
        unknown = set(field_annotations) - set(contract.field_names)
        assert not unknown, f"{name} overlay describes non-existent fields: {sorted(unknown)}"


def test_validate_columns_rejects_unknown_names():
    with pytest.raises(ValueError):
        DEFAULT_CONTRACTS.get("stock_daily").validate_columns(["close", "not_a_field"])
