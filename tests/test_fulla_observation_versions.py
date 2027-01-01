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
