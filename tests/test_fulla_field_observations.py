"""A confirmed correction may be queried as a cell but never as a merged filing."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.providers import TushareProvider
from scripts import fulla_confirmed_observations as versions
from scripts import fulla_cycle
from scripts.fulla_field_repair import METHODS

ANN = date(2025, 1, 2)
SEEN = pd.Timestamp("2025-01-08T15:01:13.123456+08:00")


def _trial(tmp_path, monkeypatch, name="financial_income", case=""):
    source = tmp_path / "market_data"
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    old = {"symbol": "000001.SZ", "report_date": date(2024, 12, 31), "pub_date": ANN}
    new = {"ts_code": "000001.SZ", "end_date": "20241231", "ann_date": "20250102", "update_flag": "1"}
    if name == "fina_indicator":
        old.update(
            ocf_to_or=1.0,
            roe=5.0,
            equity_to_asset=3.0,
            free_cash_flow=6.0,
            ap_turnover=5.0,
            _ap_turnover_source=METHODS["ap_turnover"],
            _ap_turnover_pub_date=ANN,
        )
        new.update(ocf_to_or=2.0, roe=5.00000000001)
        extra = [{"symbol": "000002.SZ", "report_date": old["report_date"], "pub_date": ANN, "roe": 4.0}]
        batch = [dict(new, ts_code="000002.SZ", ocf_to_or=None, roe=6.0)]
        api = "fina_indicator"
    else:
        old.update(
            report_type="1",
            _source="eastmoney.f10.financial_income",
            net_profit=1.0,
            adjusted_net_profit=2.0,
            interest_income=4.0,
            operate_net_income=6.0,
            interest_expense=5.0,
            operating_revenue=3.0,
            ann_date="20250102",
        )
        new.update(report_type="1", n_income=2.0, revenue=3.0)
        extra, batch = [], []
        api = "income"
    old.update(
        {
            "unknown": {"untrusted_header": 1.0},
            "late": {"ann_date": "20250103"},
            "origin": {"_net_profit_source": "untrusted"},
            "unknown_source": {"_source": "not-a-known-source"},
            "missing": {"eps": 4.0},
            "unverified": {"_interest_income_source": "untrusted"},
            "scope": {"comp_type": "1"},
        }.get(case, {})
    )
    path = folder / "old.parquet"
    pd.DataFrame([old, *extra]).to_parquet(path, index=False)
    prior = path.read_bytes()
    incoming = pd.DataFrame([new, *batch])

    def company(**kw):
        assert kw["period"] == "20241231"
        if api == "income":
            assert kw["report_type"] == "1"
        response = incoming.loc[incoming.ts_code.eq(kw["ts_code"])]
        if case == "partial" and kw["ts_code"] == "000002.SZ":
            return pd.DataFrame()
        return response.assign(
            **{
                "mismatch": {"revenue": 3.00000000001},
                "unmatched": {"n_income": 3.0},
                "old": {"n_income": 1.0},
                "extra": {"int_income": 4.0},
                "absent": {"revenue": None},
                "company": {"ts_code": "000002.SZ"},
                "report_type": {"report_type": "2"},
                "actual": {"f_ann_date": "20250103"},
                "period": {"end_date": "20240930"},
            }.get(case, {})
        )

    monkeypatch.setattr(
        versions, "shanghai_now", lambda: SEEN - pd.Timedelta(days=8) if case == "future" else SEEN
    )
    provider = TushareProvider(
        pro_api=SimpleNamespace(**{api + "_vip": lambda **kw: incoming, api: company}), max_retries=1
    )
    report = fulla_cycle.weekly(source, ANN, 1, provider, datasets=[name])[name]
    assert report["appended"] == 0 and path.read_bytes() == prior
    assert "observation_version" not in report
    return report


@pytest.mark.parametrize("name", ["financial_income", "fina_indicator"])
def test_verified_changes_only_no_merged_statement(tmp_path, monkeypatch, name):
    report = _trial(tmp_path, monkeypatch, name)
    assert report["existing_key_changes"] == 0, report
    version = report["field_observation_version"]
    source = tmp_path / "market_data"
    before = SEEN - pd.Timedelta(microseconds=1)
    assert versions.read_field_observation_version(source, name, version, as_of=before).empty
    visible = versions.read_field_observation_version(source, name, version, as_of=SEEN.tz_convert("UTC"))
    assert visible.observed_at.eq(SEEN).all()
    assert set(visible.columns).isdisjoint({"roe", "net_profit", "ocf_to_or", "adjusted_net_profit"})
    if name == "financial_income":
        assert visible.report_type.item() == "1" and visible.field.item() == "net_profit"
        assert visible.published_value.item() == 1 and visible.observed_value.item() == 2
        assert version["cells"] == 2
    else:
        assert version["cells"] == 3 and report["confirmed_observations"]["rows"] == 1
        assert dict(zip(visible.field, visible.observed_value, strict=True)) == {"roe": 6.0, "ocf_to_or": 2.0}
    with pytest.raises(ValueError):
        versions.read_observation_version(source, name, version, as_of=SEEN)
    with pytest.raises(ValueError):
        versions.read_field_observation_version(source, name, version, as_of=SEEN.tz_localize(None))
    with pytest.raises(ValueError):
        versions.read_field_observation_version(source, name, dict(version, changes={}), as_of=SEEN)


@pytest.mark.parametrize(
    "case",
    [
        "unknown",
        "late",
        "origin",
        "unknown_source",
        "missing",
        "unverified",
        "scope",
        "mismatch",
        "unmatched",
        "old",
        "extra",
        "absent",
        "company",
        "report_type",
        "actual",
        "period",
        "partial",
        "future",
    ],
)
def test_incomplete_or_ambiguous_evidence_stays_disputed(tmp_path, monkeypatch, case):
    name = "fina_indicator" if case == "partial" else "financial_income"
    report = _trial(tmp_path, monkeypatch, name, case)
    assert report["existing_key_changes"] and "field_observation_version" not in report
    if case == "unknown":
        assert "untrusted_header" not in str(report)
        assert report["existing_filing_checks"]["missing_company_fields"]["other_archive_column"] == 1
    if case == "scope":
        assert report["existing_filing_checks"]["missing_company_fields"]["comp_type"] == 1


@pytest.mark.parametrize("case", ["review_file", "file", "held", "warning", "changed_fields", "unconfirmed"])
def test_entire_batch_requires_intact_receipts(tmp_path, monkeypatch, case):
    accept = versions.accept_field_observation_version
    monkeypatch.setattr(versions, "accept_field_observation_version", lambda *args: None)
    report = _trial(tmp_path, monkeypatch)
    if case in ("review_file", "file"):
        path = tmp_path / report["confirmed_field_observations"][case]
        path.write_bytes(b"corrupted")
    elif case == "unconfirmed":
        report["existing_filing_checks"]["unconfirmed"] += 1
    elif case == "changed_fields":
        report["changed_fields"]["eps"] = 1
    else:
        report[case] = 1
    accept(tmp_path / "market_data", "financial_income", report)
    assert "field_observation_version" not in report and report["existing_key_changes"] == 1
