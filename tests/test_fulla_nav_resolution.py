"""Independent NAV witnesses, exact announcement identities and immutable replays."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_coverage import append, files_for
from scripts.fulla_nav_resolution import verify_nav_changes

DAY = date(2026, 12, 30)
ANN = date(2026, 12, 31)


def _claim(name, value=1.0, code=None):
    if name == "fund_nav":
        return pd.DataFrame(
            {
                "fund_code": [code or "110011.OF"],
                "date": DAY,
                "ann_date": ANN,
                "nav": value,
                "acc_nav": value + 0.3,
                "daily_return": 0.01,
                "iopv": 1.01,
            }
        )
    return pd.DataFrame(
        {
            "etf_code": [code or "510300.SH"],
            "date": DAY,
            "ann_date": ANN,
            "unit_nav": value,
            "accum_nav": value + 0.3,
            "close": 1.5,
            "premium_rate": 1.5 / value - 1,
        }
    )


def _lookup(name, value=1.0, code=None):
    row = _claim(name, value, code).rename(
        columns={
            "etf_code": "ts_code",
            "fund_code": "ts_code",
            "nav": "unit_nav",
            "acc_nav": "accum_nav",
            "date": "nav_date",
        }
    )
    return row.drop(columns=["close", "premium_rate"], errors="ignore").assign(
        ann_date="20261231", nav_date="20261230", market="O" if name == "fund_nav" else "E"
    )


def _setup(tmp_path, name):
    source = tmp_path / "market_data"
    old = _claim(name)
    frame = _claim(name, 1.1)
    if name == "etf_nav_premium":
        append(source, "etf_hist", old[["etf_code", "date", "close"]], "fund_daily")
    append(source, name, old, "fund_nav")
    return source, frame, append(source, name, frame, "fund_nav")


def _check(source, name, frame, report, pages):
    fetch = SimpleNamespace(start=DAY, end=DAY, observed=ANN, pages=pages)
    return verify_nav_changes(fetch, source, name, frame, report)


@pytest.mark.parametrize("name", ["fund_nav", "etf_nav_premium"])
def test_confirmed_prior_keeps_claims_and_both_files(tmp_path, name):
    source, frame, report = _setup(tmp_path, name)
    files = [*files_for(source, name), tmp_path / report["review_file"]]
    before = [f.read_bytes() for f in files]

    def pages(api, **kwargs):
        assert api == "fund_nav" and kwargs == {
            "ts_code": "510300.SH" if name == "etf_nav_premium" else "110011.OF",
            "market": "E" if name == "etf_nav_premium" else "O",
            "start_date": "20261230",
            "end_date": "20261230",
        }
        return _lookup(name)

    result = _check(source, name, frame, report, pages)
    assert result["state"] == "ok" and result["verified_existing_keys"] == 1
    assert result["nav_checks"]["published"] == 1 and result["existing_key_changes"] == 0
    assert result["review_file"] == report["review_file"]
    assert report["state"] == "conflict" and report["changed_fields"] == result["verified_published_fields"]
    assert [f.read_bytes() for f in files] == before


@pytest.mark.parametrize(
    "change",
    [
        {"ts_code": "110012.OF"},
        {"nav_date": "20261229"},
        {"ann_date": "20261230"},
        {"ann_date": None},
        {"market": "E"},
        {"unit_nav": 1.1},
        {"accum_nav": None},
        {"unit_nav": 0},
        {"unit_nav": float("inf")},
        {"accum_nav": 1.4},
        {"daily_return": 0.0},
        {"iopv": None},
        "empty",
        "duplicate",
        "exception",
        "new",
    ],
)
def test_incomplete_or_newer_nav_never_clears_old_claim(tmp_path, change):
    name = "fund_nav"
    source, frame, report = _setup(tmp_path, name)

    def pages(api, **kwargs):
        row = _lookup(name)
        if change == "empty":
            return row.iloc[:0]
        if change == "duplicate":
            return pd.concat([row, row])
        if change == "exception":
            raise RuntimeError("private")
        if change == "new":
            return _lookup(name, 1.1)
        return row.assign(**change)

    result = _check(source, name, frame, report, pages)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 1
    assert "private" not in str(result)
    assert result["nav_checks"]["incoming"] == int(change == "new")


@pytest.mark.parametrize(
    "case",
    [
        "wrong_close",
        "duplicate_close",
        "duplicate_old",
        "missing_close",
        "bad_premium",
        "witness_price",
        "witness_premium",
        "wrong_frame",
    ],
)
def test_etf_needs_unique_matching_price_and_recomputed_premium(tmp_path, case):
    name = "etf_nav_premium"
    source, frame, report = _setup(tmp_path, name)
    price_path = files_for(source, "etf_hist")[0]
    price = pd.read_parquet(price_path)
    old_path = files_for(source, name)[0]
    if case == "wrong_close":
        price.assign(close=2.0).to_parquet(price_path)
    if case == "duplicate_close":
        pd.concat([price, price]).to_parquet(price_path)
    if case == "duplicate_old":
        old = pd.read_parquet(old_path)
        pd.concat([old, old]).to_parquet(old_path)
    if case == "missing_close":
        price.iloc[:0].to_parquet(price_path)
    if case == "bad_premium":
        pd.read_parquet(old_path).assign(premium_rate=1.0).to_parquet(old_path)
    if case == "wrong_frame":
        frame = frame.assign(accum_nav=2.0)

    def pages(api, **kwargs):
        row = _lookup(name)
        if case == "witness_price":
            return row.assign(close=2.0)
        if case == "witness_premium":
            return row.assign(premium_rate=0.0)
        return row

    result = _check(source, name, frame, report, pages)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 1


def test_mixed_witnesses_and_other_quarantine_stay_held(tmp_path):
    name = "fund_nav"
    codes = ["110011.OF", "110012.OF"]
    prior = pd.concat([_claim(name, 1.0, c) for c in codes], ignore_index=True)
    new = pd.concat([_claim(name, 1.1, c) for c in codes], ignore_index=True)
    root = tmp_path / "market_data"
    append(root, name, prior, "fund_nav")
    report = append(root, name, new, "fund_nav")
    calls = []

    def pages(api, **kw):
        calls.append(kw["ts_code"])
        return _lookup(name, 1.0 if kw["ts_code"] == codes[0] else 1.1, kw["ts_code"])

    result = _check(root, name, new, report, pages)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 2
    assert result["nav_checks"]["published"] == result["nav_checks"]["incoming"] == 1
    for bad in (
        dict(report, held=1),
        dict(report, existing_key_changes=9),
        dict(report, existing_key_changes=1),
    ):
        assert _check(root, name, new, bad, pages)["state"] == "conflict"
    assert len(calls) == 2


@pytest.mark.parametrize("name", ["fund_nav", "etf_nav_premium"])
def test_confirmed_change_separately_timed_and_never_substituted(tmp_path, name):
    source, frame, report = _setup(tmp_path, name)
    result = _check(source, name, frame, report, lambda *a, **kw: _lookup(name, 1.1))
    assert result["state"] == "conflict" and result["existing_key_changes"] == 1
    info = result["confirmed_observations"]
    data = pd.read_parquet(tmp_path / info["file"])
    assert len(data) == info["rows"] == 1
    assert data.observed_at.dt.tz is not None
    assert data.observed_at.item() == pd.Timestamp(info["observed_at"])
    assert data.verification_source.item() == "fund_nav"
    field = "nav" if name == "fund_nav" else "unit_nav"
    assert data[field].item() == 1.1 and data[f"published_{field}"].item() == 1.0
    assert pd.read_parquet(files_for(source, name)[0])[field].item() == 1.0
    assert data.ann_date.item() == ANN
