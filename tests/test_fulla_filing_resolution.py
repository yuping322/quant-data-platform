"""Offline tests of contested disclosures, including historical enrichment and replays."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.providers import TushareProvider
from scripts import fulla_backfill as backfill
from scripts import fulla_cycle as cycle
from scripts.fulla_coverage import read
from scripts.fulla_panels import backfill_shareholder

DAY = date(2025, 4, 2)
CODE = "000001.SZ"
FILING = {
    "ts_code": CODE,
    "end_date": "20241231",
    "ann_date": "20250402",
    "report_type": "1",
    "update_flag": "0",
}


def _backfill(tmp_path, bulk, direct, name="financial_income"):
    def pages(api, **kwargs):
        if api.endswith("_vip"):
            return bulk if kwargs["period"] == "20241231" else pd.DataFrame()
        assert kwargs["ts_code"] == CODE and kwargs["period"] == "20241231"
        return direct

    return backfill.backfill_financial_balance(
        tmp_path / "market_data",
        SimpleNamespace(pages=pages),
        start_year=2024,
        end_year=2024,
        observed=DAY,
        name=name,
    )


@pytest.mark.parametrize("reverse", [True, False])
def test_unique_company_filing_confirms_one_whole_candidate(tmp_path, reverse):
    bulk = pd.DataFrame({**FILING, "revenue": [20.0, 30.0], "n_income": [1.0, 3.0]})
    result = _backfill(tmp_path, bulk.iloc[::-1] if reverse else bulk, bulk.iloc[-1:])
    assert result["filing_checks"]["confirmed_keys"] == result["added_rows"] == 1
    assert result["conflicting_rows_held"] == 0
    evidence = tmp_path / "disclosure_review/confirmed/financial_income" / result["confirmed_evidence"]
    assert len(pd.read_parquet(evidence)) == 2
    data = read(tmp_path / "market_data", "financial_income")
    assert data.operating_revenue.item() == 30 and data.net_profit.item() == 3
    assert _backfill(tmp_path, bulk, bulk.iloc[-1:])["added_rows"] == 0


@pytest.mark.parametrize(
    "changes",
    [
        {"f_ann_date": "20250401"},
        {"f_ann_date": "20250403"},
        {"f_ann_date": "invalid"},
        {"ts_code": "000002.SZ"},
        {"end_date": "20240930"},
        {"report_type": "2"},
        {"revenue": 25.0},
        {"n_income": 1.0},
        {"n_income": None},
        {"update_flag": "invalid"},
    ],
)
def test_inconclusive_filing_cannot_clear_quarantine(tmp_path, changes):
    bulk = pd.DataFrame({**FILING, "revenue": [20.0, 30.0], "n_income": [1.0, 3.0]})
    result = _backfill(tmp_path, bulk, bulk.iloc[-1:].assign(**changes))
    assert result["conflicting_rows_held"] == 2 and result["added_rows"] == 0
    assert result["filing_checks"]["confirmed_keys"] == 0


def test_confirmed_candidate_cannot_enrich_incompatible_archived_filing(tmp_path):
    bulk = pd.DataFrame({**FILING, "revenue": [20.0, 30.0], "n_income": [1.0, 3.0]})
    _backfill(tmp_path, bulk.iloc[:1].drop(columns="n_income"), pd.DataFrame())
    result = _backfill(tmp_path, bulk, bulk.iloc[-1:])
    assert result["existing_key_conflicts"] == 1 and result["accepted_rows"] == 0
    data = read(tmp_path / "market_data", "financial_income")
    assert data.operating_revenue.item() == 20 and data.net_profit.isna().all()


def test_weekly_sparse_cashflow_needs_complete_independent_row(tmp_path):
    name = "financial_cashflow"
    source = tmp_path / "market_data"
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "symbol": CODE,
                "report_date": "2024-09-30",
                "pub_date": "2024-10-25",
                "report_type": "1",
                "operating_cf": 5.0,
            }
        ]
    ).to_parquet(folder / "old.parquet")
    sparse = pd.DataFrame({**FILING, "n_cashflow_act": [3.0, None], "n_cashflow_inv_act": [None, 4.0]})
    pro = SimpleNamespace(cashflow_vip=lambda **kw: sparse, cashflow=lambda **kw: sparse)
    provider = TushareProvider(pro_api=pro, max_retries=1)
    report = cycle.weekly(source, DAY, 1, provider, datasets=[name])[name]
    assert report["conflicting_rows_held"] == 2 and report["appended"] == 0
    pro.cashflow = lambda **kw: sparse.iloc[:1].assign(n_cashflow_inv_act=4.0)
    report = cycle.weekly(source, DAY, 1, provider, datasets=[name])[name]
    assert report["appended"] == report["revisions_resolved"] == 1
    assert report["conflicting_rows_held"] == 0
    assert read(source, name).investing_cf.dropna().item() == 4.0


@pytest.mark.parametrize("name", ["shareholder", "top_shareholders", "top10_float_shareholders"])
def test_bad_holder_date_requires_exact_complete_group(tmp_path, name):
    raw = pd.DataFrame(
        {
            "ts_code": CODE,
            "end_date": "20241231",
            "ann_date": "20241230",
            "holder_name": ["A", "B"],
            "hold_amount": [50.0, 40.0],
        }
    )
    if name == "shareholder":
        raw = raw.iloc[:1].assign(holder_num=5)
    else:
        raw = raw.assign(end_date="20250402", ann_date="20250401")
    direct = raw.assign(ann_date="20250402")

    def pages(api, **kwargs):
        if "ts_code" in kwargs:
            return direct
        if name != "shareholder" and kwargs["ann_date"] != "20250401":
            return pd.DataFrame()
        return raw

    source = tmp_path / "market_data"
    client = SimpleNamespace(pages=pages)
    result = backfill_shareholder(source, client, date(2025, 4, 1), DAY, name=name)
    assert result["added_rows"] == len(raw)
    assert set(read(source, name).pub_date) == {DAY}
    assert list((tmp_path / "disclosure_review/original_holder_dates" / name).glob("*.parquet"))


@pytest.mark.parametrize(
    ("observed", "resolution", "pending"),
    [
        (20.0, "published", 0),
        (30.0, "incoming", 1),
        (25.0, "unconfirmed", 1),
    ],
)
def test_weekly_preserves_archive_and_proves_or_holds_existing_key(tmp_path, observed, resolution, pending):
    name = "financial_income"
    source = tmp_path / "market_data"
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    original = pd.DataFrame(
        [
            {
                "symbol": CODE,
                "report_date": date(2024, 12, 31),
                "pub_date": DAY,
                "report_type": "1",
                "operating_revenue": 20.0,
            }
        ]
    )
    original.to_parquet(folder / "old.parquet")
    incoming = pd.DataFrame([{**FILING, "revenue": 30.0}])
    api = SimpleNamespace(
        income_vip=lambda **kw: incoming, income=lambda **kw: incoming.assign(revenue=observed)
    )
    provider = TushareProvider(pro_api=api, max_retries=1)
    report = cycle.weekly(source, DAY, 1, provider, datasets=[name])[name]
    assert report["existing_filing_checks"][resolution] == 1
    assert report["existing_key_changes"] == pending and report["appended"] == 0
    assert pd.read_parquet(tmp_path / report["review_file"]).operating_revenue.item() == 30
    assert read(source, name).operating_revenue.item() == 20


@pytest.mark.parametrize("case", ["future", "two_dates", "different_count", "other_period", "unavailable"])
def test_holder_date_ambiguity_keeps_evidence_and_invalid_date(tmp_path, case):
    from scripts.fulla_filing_resolution import verify_holder_dates

    source = tmp_path / "market_data"
    bad = pd.DataFrame(
        [
            {
                "symbol": CODE,
                "report_date": "20241231",
                "pub_date": "20241230",
                "num_shareholders": 50.0,
            }
        ]
    )

    def lookup(*args, **kwargs):
        if case == "unavailable":
            raise RuntimeError("offline")
        return pd.DataFrame(
            {
                "ts_code": CODE,
                "ann_date": ["20250401", "20250402"]
                if case == "two_dates"
                else ["20250403" if case == "future" else "20250402"],
                "end_date": "20240930" if case == "other_period" else "20241231",
                "holder_num": 49.0 if case == "different_count" else 50.0,
            }
        )

    result = verify_holder_dates(
        source, "shareholder", "stk_holdernumber", bad, lookup, date(2025, 4, 1), DAY
    )
    assert result.pub_date.item() == "20241230"
    assert list((tmp_path / "disclosure_review/original_holder_dates/shareholder").glob("*.parquet"))


def test_split_requires_unambiguous_exchange_for_legacy_listing(tmp_path, monkeypatch):
    codes = [f"{i:06d}.SZ" for i in range(1, 4001)]
    directory = pd.DataFrame(
        {
            "symbol": [*codes, "000001"],
            "fetch_date": [DAY] * 4000 + [date(2025, 3, 1)],
            "_source": "stock_basic",
            "delist_date": [None] * 3999 + [DAY, None],
        }
    )
    prefix = pd.DataFrame({"symbol": codes[:1]})
    monkeypatch.setattr(cycle.fulla_coverage, "read", lambda *args: directory)
    monkeypatch.setattr(cycle, "_grouped_disclosure", lambda provider, name, day, symbols, prefix: symbols)
    assert cycle.split_disclosure(None, "financial_income", DAY, tmp_path, prefix) == codes
    directory.loc[3999, "symbol"] = "000001.SH"
    with pytest.raises(ValueError, match="ambiguous"):
        cycle.split_disclosure(None, "financial_income", DAY, tmp_path, prefix)
