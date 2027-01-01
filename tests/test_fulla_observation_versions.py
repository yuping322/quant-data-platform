"""An independently rechecked amendment can be read only at its observed time."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.providers import TushareProvider
from scripts import fulla_confirmed_observations as versions
from scripts import fulla_coverage, fulla_cycle, fulla_supplement

DAY = date(2024, 12, 31)
ANN = date(2025, 1, 2)
SEEN = pd.Timestamp("2025-01-08T15:01:13.123456+08:00")


def _nav(source, name, monkeypatch):
    etf = name == "etf_nav_premium"
    field, code = ("etf_code", "510300.SH") if etf else ("fund_code", "110011.OF")
    nav, accum = ("unit_nav", "accum_nav") if etf else ("nav", "acc_nav")
    old = pd.DataFrame([{field: code, "date": DAY, "ann_date": ANN, nav: 1.0, accum: 1.2}])
    latest = old.assign(**{nav: 1.1, accum: 1.3})
    if etf:
        for frame in (old, latest):
            frame["close"] = 1.5
            frame["premium_rate"] = 1.5 / frame.unit_nav - 1
        fulla_coverage.append(source, "etf_hist", old[[field, "date", "close"]], "fund_daily")
    fulla_coverage.append(source, name, old, "fund_nav")
    monkeypatch.setattr(fulla_supplement.Refresh, "inputs", lambda self, table: (latest, "fund_nav"))

    def lookup(api, **params):
        assert api == "fund_nav" and params["ts_code"] == code
        return pd.DataFrame(
            [
                {
                    "ts_code": code,
                    "nav_date": DAY,
                    "ann_date": ANN,
                    "unit_nav": 1.1,
                    "accum_nav": 1.3,
                }
            ]
        )

    report = fulla_supplement.update(source, DAY, "weekly", ANN, call=lookup, datasets=[name])[name]
    return report, nav


def _filing(source):
    from scripts.fulla_field_repair import METHODS

    name = "fina_indicator"
    old = pd.DataFrame(
        [
            {
                "symbol": "000001.SZ",
                "report_date": DAY,
                "pub_date": ANN,
                "roe": 1.0,
                "ap_turnover": 0.75,
                "_ap_turnover_source": METHODS["ap_turnover"],
                "_ap_turnover_pub_date": ANN,
            }
        ]
    )
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    old.to_parquet(folder / "old.parquet", index=False)
    incoming = pd.DataFrame(
        [
            {
                "ts_code": "000001.SZ",
                "end_date": "20241231",
                "ann_date": "20250102",
                "roe": 1.1,
                "update_flag": "1",
            }
        ]
    )
    api = SimpleNamespace(fina_indicator_vip=lambda **kw: incoming, fina_indicator=lambda **kw: incoming)
    provider = TushareProvider(pro_api=api, max_retries=1)
    return fulla_cycle.weekly(source, ANN, 1, provider, datasets=[name])[name], "roe"


@pytest.mark.parametrize("name", ["fina_indicator", "fund_nav", "etf_nav_premium"])
def test_verified_version_is_available_from_recheck_only(tmp_path, monkeypatch, name):
    source = tmp_path / "market_data"
    monkeypatch.setattr(versions, "shanghai_now", lambda: SEEN)
    report, field = _filing(source) if name == "fina_indicator" else _nav(source, name, monkeypatch)
    assert report["versioned_key_changes"] == report["versioned_fields"][field] == 1
    assert report["existing_key_changes"] == 0
    assert fulla_coverage.read(source, name)[field].tolist() == [1.0]
    version = report["observation_version"]
    before = SEEN - pd.Timedelta(microseconds=1)
    assert versions.read_observation_version(source, name, version, as_of=before).empty
    visible = versions.read_observation_version(source, name, version, as_of=SEEN.tz_convert("UTC"))
    assert visible[field].tolist() == [1.1] and visible.observed_at.item() == SEEN
    if name == "fina_indicator":
        assert visible.ap_turnover.isna().all()
        assert fulla_coverage.read(source, name).ap_turnover.item() == 0.75
    if name == "etf_nav_premium":
        assert visible.premium_rate.item() == 1.5 / 1.1 - 1
    with pytest.raises(ValueError):
        versions.read_observation_version(source, name, version, as_of=SEEN.tz_localize(None))
    with pytest.raises(ValueError):
        versions.read_observation_version(source, name, dict(version, observed_at=str(before)), as_of=SEEN)
    (tmp_path / version["file"]).write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="checksum"):
        versions.read_observation_version(source, name, version, as_of=SEEN)


@pytest.mark.parametrize("case", ["held", "incomplete", "mixed", "review", "checksum", "warning"])
def test_unproven_change_cannot_become_an_observed_version(tmp_path, monkeypatch, case):
    name = "fund_nav"
    source = tmp_path / "market_data"
    accept = versions.accept_observation_version
    monkeypatch.setattr(versions, "accept_observation_version", lambda *args: None)
    report, _ = _nav(source, name, monkeypatch)
    if case == "held":
        report["held"] = 1
    elif case == "incomplete":
        report["nav_checks"]["unconfirmed"] = 1
    elif case == "mixed":
        report["nav_checks"]["published"] = 1
    elif case == "review":
        path = tmp_path / report["review_file"]
        pd.read_parquet(path).assign(nav=2.0).to_parquet(path)
    elif case == "checksum":
        report["confirmed_observations"]["sha256"] = "0" * 64
    else:
        report["warning"] = "unavailable"
    accept(source, name, report)
    assert report["state"] == "conflict" and report["existing_key_changes"] == 1
    assert "observation_version" not in report


@pytest.mark.parametrize(
    "case", ["valid", "mixed", "unmatched", "missing", "scope", "future", "unknown", "extra"]
)
def test_income_version_requires_a_complete_same_scope_issuer_response(tmp_path, monkeypatch, case):
    name = "financial_income"
    source = tmp_path / "market_data"
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    old = pd.DataFrame(
        [
            {
                "symbol": "000001.SZ",
                "report_date": DAY,
                "pub_date": ANN,
                "report_type": "1",
                "operating_revenue": 20.0,
                "net_profit": 3.0,
                "net_profit_parent": 2.0,
                "credit_impairment_loss": -1.0,
                "_credit_impairment_loss_source": "income_vip.credit_impa_loss",
                "total_shares": 5000.0,
                "_total_shares_source": "balancesheet_vip.total_share",
                "net_profit_cut": 1.0,
                "_net_profit_cut_source": "fina_indicator_vip.profit_dedt",
                "_net_profit_source": "income_vip.n_income",
                "_net_profit_pub_date": ANN,
            }
        ]
    )
    if case == "unknown":
        old["_total_shares_source"] = "unknown"
    path = folder / "initial.parquet"
    old.to_parquet(path, index=False)
    original = path.read_bytes()
    incoming = pd.DataFrame(
        [
            {
                "ts_code": "000001.SZ",
                "end_date": "20241231",
                "ann_date": "20250102",
                "report_type": "1",
                "update_flag": "1",
                "revenue": 20.0,
                "n_income": 4.0,
                "n_income_attr_p": 3.0,
                "credit_impa_loss": -1.0,
            }
        ]
    )

    def lookup(**params):
        assert params["report_type"] == "1" and params["period"] == "20241231"
        return {
            "mixed": incoming.assign(n_income_attr_p=2.0),
            "unmatched": incoming.assign(n_income=5.0),
            "missing": incoming.drop(columns="credit_impa_loss"),
            "scope": incoming.assign(report_type="2"),
            "extra": incoming.assign(operate_profit=9.0),
        }.get(case, incoming)

    seen = pd.Timestamp("2025-01-01T17:00:00+08:00") if case == "future" else SEEN
    monkeypatch.setattr(versions, "shanghai_now", lambda: seen)
    api = SimpleNamespace(income_vip=lambda **kw: incoming, income=lookup)
    provider = TushareProvider(pro_api=api, max_retries=1)
    result = fulla_cycle.weekly(source, ANN, 1, provider, datasets=[name])[name]
    checks = result["existing_filing_checks"]
    assert path.read_bytes() == original and result["appended"] == 0
    if case == "valid":
        assert result["existing_key_changes"] == 0 and result["versioned_key_changes"] == 1
        version = result["observation_version"]
        assert versions.read_observation_version(
            source, name, version, as_of=SEEN - pd.Timedelta(seconds=1)
        ).empty
        rows = versions.read_observation_version(source, name, version, as_of=SEEN)
        assert rows.net_profit.item() == 4 and rows.report_type.item() == "1"
        assert rows.verification_source.item() == "income"
        assert rows.total_shares.isna().all() and rows.net_profit_cut.isna().all()
        assert checks["separate_statement_fields"] == {"total_shares": 1, "net_profit_cut": 1}
    else:
        assert result["existing_key_changes"] == 1 and "observation_version" not in result
        if case == "mixed":
            assert checks["published_fields"] == {"net_profit_parent": 1}
            assert checks["incoming_fields"] == {"net_profit": 1}
        if case == "missing":
            assert checks["missing_company_fields"] == {"credit_impairment_loss": 1}
        if case == "unmatched":
            assert checks["unmatched_fields"] == {"net_profit": 1}
        if case == "extra":
            assert checks["unmatched_fields"] == {"operating_profit": 1}
        if case == "scope":
            assert checks["unresolved_identity"] == 1


@pytest.mark.parametrize("company", [1.0, 2.0, 3.0, None])
def test_operating_cash_ratio_must_match_despite_its_metadata(tmp_path, monkeypatch, company):
    from scripts.fulla_field_repair import METHODS

    name = "fina_indicator"
    source = tmp_path / "market_data"
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    old = pd.DataFrame(
        [
            {
                "symbol": "000001.SZ",
                "report_date": DAY,
                "pub_date": ANN,
                "ocf_to_or": 1.0,
                "_ocf_to_or_source": "fina_indicator_vip.ocf_to_or",
                "_ocf_to_or_pub_date": ANN,
                "ap_turnover": 3.0,
                "_ap_turnover_source": METHODS["ap_turnover"],
                "_ap_turnover_pub_date": ANN,
            }
        ]
    )
    old.to_parquet(folder / "orig.parquet", index=False)
    incoming = pd.DataFrame(
        [
            {
                "ts_code": "000001.SZ",
                "end_date": "20241231",
                "ann_date": "20250102",
                "update_flag": "1",
                "ocf_to_or": 2.0,
            }
        ]
    )
    monkeypatch.setattr(versions, "shanghai_now", lambda: SEEN)
    api = SimpleNamespace(
        fina_indicator_vip=lambda **kw: incoming,
        fina_indicator=lambda **kw: incoming.assign(ocf_to_or=company),
    )
    provider = TushareProvider(pro_api=api, max_retries=1)
    result = fulla_cycle.weekly(source, ANN, 1, provider, datasets=[name])[name]
    checks = result["existing_filing_checks"]
    assert checks["local_derivations"] == 1
    category = {
        1.0: "published_fields",
        2.0: "incoming_fields",
        3.0: "unmatched_fields",
        None: "missing_company_fields",
    }
    assert checks[category[company]] == {"ocf_to_or": 1}
    assert ("observation_version" in result) == (company == 2.0)
    assert result["existing_key_changes"] == int(company not in (1.0, 2.0))
    assert fulla_coverage.read(source, name).ocf_to_or.item() == 1.0
