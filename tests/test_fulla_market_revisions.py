"""Whole-group evidence for amended chip distributions and pledge disclosures."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_confirmed_observations as versions
from scripts import fulla_coverage as lake
from scripts import fulla_market_revisions as revisions
from scripts.fulla_optional import normalize_pledge

DAY = date(2025, 1, 2)
SEEN = pd.Timestamp("2025-01-08T15:01:13.123456+08:00")
CHIP = "chip_distribution"
PLEDGES = ["equity_pledge", "stock_pledge_detail"]


def _chip():
    return pd.DataFrame(
        [
            {
                "ts_code": "600001.SH",
                "trade_date": "20250102",
                "his_low": 10.0,
                "his_high": 21.0,
                "weight_avg": 14.0,
                "cost_5pct": 10.5,
                "cost_15pct": 11.0,
                "cost_50pct": 13.0,
                "cost_85pct": 18.0,
                "cost_95pct": 20.0,
                "winner_rate": 12.0,
            }
        ]
    )


def _pledges():
    return pd.DataFrame(
        {
            "ts_code": "600001.SH",
            "ann_date": "20250102",
            "holder_name": "A",
            "pledgor": "B",
            "pledge_amount": [5.0, 10.0],
            "pledged_amount": 15.0,
            "holding_amount": 30.0,
            "h_total_ratio": 30.0,
            "p_total_ratio": [5.0, 10.0],
            "start_date": "20241220",
            "end_date": "20251231",
            "is_release": "N",
        }
    )


def _fixture(source, name, raw=None):
    if name == CHIP:
        raw = _chip() if raw is None else raw
        fresh = raw.rename(columns={"ts_code": "symbol", "trade_date": "date"})
        old = fresh.assign(winner_rate=9.0)
    else:
        raw = _pledges() if raw is None else raw
        fresh = normalize_pledge(raw)
        old = fresh.copy()
        old.loc[old.index[-1], "pledge_ratio"] = 0.08
    origin = revisions.MARKET_WITNESSES[name]
    lake.append(source, name, old, origin)
    report = lake.append(source, name, fresh, origin)
    assert report["existing_key_changes"] >= 1
    return raw, fresh, report


def _fetch(pages):
    return SimpleNamespace(pages=pages, days=["20250102"], start=DAY, end=DAY, observed=DAY)


@pytest.mark.parametrize("name", [CHIP, *PLEDGES])
def test_actual_issuer_day_and_unchanged_archive(tmp_path, monkeypatch, name):
    source = tmp_path / "market_data"
    raw, fresh, report = _fixture(source, name)
    (path,) = lake.files_for(source, name)
    original = path.read_bytes()
    monkeypatch.setattr(versions, "shanghai_now", lambda: SEEN)
    calls = []

    def pages(api, **params):
        calls.append((api, params))
        return raw.iloc[::-1]

    result = revisions.verify_market_changes(_fetch(pages), source, name, fresh, report)
    date_args = (
        {"trade_date": "20250102"} if name == CHIP else {"start_date": "20250102", "end_date": "20250102"}
    )
    assert calls == [(revisions.MARKET_WITNESSES[name], dict(date_args, ts_code="600001.SH"))]
    assert result["state"] == "conflict" and "confirmed_observations" not in report
    assert result["market_checks"] == {
        "requests": 1,
        "published": 0,
        "incoming": 1,
        "unconfirmed": 0,
        "errors": 0,
    }
    rows = pd.read_parquet(tmp_path / result["confirmed_observations"]["file"])
    assert rows.observed_at.item() == SEEN
    revisions.validate_market_observations(name, rows)
    if name == CHIP:
        assert rows.winner_rate.item() == 12.0 and rows.published_winner_rate.item() == 9.0
        invalid = rows.assign(published_cost_5pct=18)
    else:
        assert rows["rank"].item() == 2 and rows.pledgor.item() == "A" and rows.pledgee.item() == "B"
        assert rows.pledge_ratio.item() == 0.1 and rows.published_pledge_ratio.item() == 0.08
        invalid = rows.assign(published_pledgee="C")
    with pytest.raises(ValueError):
        revisions.validate_market_observations(name, invalid)
    assert path.read_bytes() == original


@pytest.mark.parametrize("name", [CHIP, *PLEDGES])
@pytest.mark.parametrize("case", ["old", "missing", "wrong_day", "wrong_issuer", "duplicate", "error"])
def test_witness_must_confirm_the_entire_batch(tmp_path, name, case):
    source = tmp_path / "market_data"
    raw, fresh, report = _fixture(source, name)

    def pages(api, **params):
        if case == "old":
            return raw.assign(winner_rate=9.0) if name == CHIP else raw.assign(p_total_ratio=[5.0, 8.0])
        if case == "missing":
            return raw.iloc[1:]
        if case == "wrong_day":
            return raw.assign(ann_date="20250103", trade_date="20250103")
        if case == "wrong_issuer":
            return raw.assign(ts_code="600002.SH")
        if case == "duplicate":
            return pd.concat([raw, raw]).reset_index(drop=True)
        raise RuntimeError("sensitive data")

    result = revisions.verify_market_changes(_fetch(pages), source, name, fresh, report)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 1
    assert "confirmed_observations" not in result and "sensitive data" not in str(result)
    if case == "old":
        assert result["market_checks"]["published"] == 1


@pytest.mark.parametrize(
    "overrides",
    [
        {"weight_avg": None},
        {"his_high": 13},
        {"cost_50pct": 10.0},
        {"winner_rate": 110.0},
        {"his_low": 0},
        {"weight_avg": float("inf")},
    ],
)
def test_reject_invalid_distribution_before_request(tmp_path, overrides):
    source = tmp_path / "market_data"
    raw, fresh, report = _fixture(source, CHIP, _chip().assign(**overrides))
    result = revisions.verify_market_changes(_fetch(lambda *a, **kw: raw), source, CHIP, fresh, report)
    assert result["market_checks"]["requests"] == 0 and "confirmed_observations" not in result


@pytest.mark.parametrize(
    "case", ["sibling", "shift", "inverted", "null_anchor", "ratio", "duplicate_archive"]
)
def test_pledge_identity_and_economic_constraints(tmp_path, case):
    source = tmp_path / "market_data"
    name = PLEDGES[0]
    data = _pledges()
    if case == "inverted":
        data["end_date"] = "20231231"
    elif case == "null_anchor":
        data["pledgor"] = None
    elif case == "ratio":
        data["p_total_ratio"] = [5, 110]
    raw, fresh, report = _fixture(source, name, data)
    if case == "sibling":
        raw.loc[0, "pledge_amount"] = 6.0
    elif case == "shift":
        fresh["rank"] = [2, 1]
    elif case == "duplicate_archive":
        (path,) = lake.files_for(source, name)
        path.with_name("another.parquet").write_bytes(path.read_bytes())
    result = revisions.verify_market_changes(_fetch(lambda *a, **kw: raw), source, name, fresh, report)
    assert result["state"] == "conflict" and "confirmed_observations" not in result


def test_incomplete_recheck_records_no_receipt(tmp_path):
    source = tmp_path / "market_data"
    data = pd.concat([_chip(), _chip().assign(ts_code="600002.SH")], ignore_index=True)
    raw, fresh, report = _fixture(source, CHIP, data)

    def pages(api, **params):
        part = raw[raw.ts_code.eq(params["ts_code"])]
        return part if params["ts_code"] == "600001.SH" else part.assign(cost_5pct=10.4)

    result = revisions.verify_market_changes(_fetch(pages), source, CHIP, fresh, report)
    assert result["existing_key_changes"] == 2
    assert result["market_checks"]["requests"] == 2 and "confirmed_observations" not in result
    assert not (tmp_path / "disclosure_review/confirmed_observations").exists()


@pytest.mark.parametrize("name", [CHIP, *PLEDGES])
def test_monthly_update_and_point_in_time_read(tmp_path, name, monkeypatch):
    from scripts import fulla_supplement

    source = tmp_path / "market_data"
    raw, _, _ = _fixture(source, name)
    lake.append(source, "trading_calendar", pd.DataFrame({"date": [DAY], "is_trading_day": [1]}), "test")
    (path,) = lake.files_for(source, name)
    original = path.read_bytes()
    monkeypatch.setattr(versions, "shanghai_now", lambda: SEEN)
    calls = []

    def query(api, **kwargs):
        calls.append((api, kwargs))
        return raw

    result = fulla_supplement.update(source, DAY, "monthly", DAY, call=query, datasets=[name])[name]
    assert len(calls) == 2 and "ts_code" not in calls[0][1] and calls[1][1]["ts_code"] == "600001.SH"
    assert result["state"] == "checked" and result["versioned_key_changes"] == 1
    assert result["existing_key_changes"] == 0
    receipt = result["observation_version"]
    assert versions.read_observation_version(
        source, name, receipt, as_of=SEEN - pd.Timedelta(microseconds=1)
    ).empty
    visible = versions.read_observation_version(source, name, receipt, as_of=SEEN)
    field = "winner_rate" if name == CHIP else "pledge_ratio"
    assert visible[field].item() == (12.0 if name == CHIP else 0.1)
    assert path.read_bytes() == original and (tmp_path / result["review_file"]).exists()


def test_trial_counts_cost_failures_without_exposing_quotes(tmp_path):
    source = tmp_path / "market_data"
    raw, fresh, report = _fixture(source, CHIP)
    (path,) = lake.files_for(source, CHIP)
    old = pd.read_parquet(path)
    old.assign(his_low=-5.432, cost_15pct=11.5, cost_50pct=11.1).to_parquet(path, index=False)
    result = revisions.verify_market_changes(_fetch(lambda *a, **kw: raw), source, CHIP, fresh, report)
    assert result["state"] == "conflict" and "confirmed_observations" not in result
    checks = result["market_checks"]
    assert checks["requests"] == 0 and checks["stage"] == "values"
    assert checks["published_invalid"] == {"low_nonpositive": 1, "inverted_quantiles": 1}
    assert "incoming_invalid" not in checks
    assert "600001.SH" not in str(checks) and "5.432" not in str(checks)


def test_mixed_archive_dates_and_physical_key_padding_match_conflict_scan(tmp_path):
    source = tmp_path / "market_data"
    raw, fresh, report = _fixture(source, CHIP)
    (path,) = lake.files_for(source, CHIP)
    old = pd.read_parquet(path)
    old.assign(symbol="600001.SH ", date="2025-01-02").to_parquet(path, index=False)
    old.assign(date=date(2024, 12, 31)).to_parquet(path.with_name("older.parquet"), index=False)
    result = revisions.verify_market_changes(_fetch(lambda *a, **kw: raw), source, CHIP, fresh, report)
    versions.accept_observation_version(source, CHIP, result)
    assert result["state"] == "checked" and result["market_checks"]["incoming"] == 1


def _batch(source, count, bad):
    raw = pd.concat([_chip()] * count, ignore_index=True)
    raw["ts_code"] = [f"{600000 + i:06d}.SH" for i in range(count)]
    fresh = raw.rename(columns={"ts_code": "symbol", "trade_date": "date"})
    old = fresh.assign(winner_rate=9.0)
    raw.loc[bad, "his_low"] = 0.0
    fresh.loc[bad, "his_low"] = 0.0
    lake.append(source, CHIP, old, "cyq_perf")
    return raw, fresh, lake.append(source, CHIP, fresh, "cyq_perf")


def test_mixed_chip_batch_quarantines_bad_lows_and_preserves_the_full_conflict(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    monkeypatch.setattr(versions, "shanghai_now", lambda: SEEN)
    raw, fresh, report = _batch(source, 206, list(range(0, 206, 24)))
    (path,) = lake.files_for(source, CHIP)
    original = path.read_bytes()
    dispute = (tmp_path / report["review_file"]).read_bytes()
    calls = []

    def pages(api, **params):
        assert api == "cyq_perf" and params["trade_date"] == "20250102"
        calls.append(params["ts_code"])
        return raw[raw.ts_code.eq(params["ts_code"])]

    result = revisions.verify_market_changes(_fetch(pages), source, CHIP, fresh, report)
    versions.accept_observation_version(source, CHIP, result)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 206
    assert result["changed_fields"] == report["changed_fields"] == {"winner_rate": 206, "his_low": 9}
    assert not {"confirmed_observations", "observation_version", "versioned_key_changes"} & result.keys()
    checks = result["market_checks"]
    assert checks["incoming_invalid"] == {"low_nonpositive": 9}
    assert checks["invalid_rows"] == checks["unconfirmed"] == 9
    assert checks["requests"] == checks["eligible"] == checks["incoming"] == 197
    assert checks["errors"] == checks["unattempted"] == 0
    held = pd.read_parquet(tmp_path / checks["invalid_file"])
    assert len(held) == 9 and held.incoming_invalid_low_nonpositive.all()
    assert held.his_low.eq(0).all() and held.published_his_low.eq(10.0).all()
    assert not set(held.symbol).intersection(calls)
    version = result["partial_observation_version"]
    assert versions.read_observation_version(
        source, CHIP, version, as_of=SEEN - pd.Timedelta(microseconds=1)
    ).empty
    read = versions.read_observation_version(source, CHIP, version, as_of=SEEN)
    assert read.symbol.tolist() == calls and read.winner_rate.eq(12.0).all()
    assert read.observed_at.eq(SEEN).all() and read.his_low.gt(0).all()
    assert original == path.read_bytes() and dispute == (tmp_path / result["review_file"]).read_bytes()
    (tmp_path / version["file"]).write_bytes(b"changed")
    with pytest.raises(ValueError, match="checksum"):
        versions.read_observation_version(source, CHIP, version, as_of=SEEN)


def test_partial_chip_evidence_excludes_provider_disputes_and_stops_on_errors(tmp_path):
    source = tmp_path / "market_data"
    raw, fresh, report = _batch(source, 6, [2])

    def pages(api, **params):
        row = raw[raw.ts_code.eq(params["ts_code"])]
        if row.index.item() == 1:
            return row.assign(winner_rate=9.0)
        if row.index.item() == 3:
            return row.assign(winner_rate=42.0)
        if row.index.item() == 4:
            raise RuntimeError("sensitive provider message")
        return row

    result = revisions.verify_market_changes(_fetch(pages), source, CHIP, fresh, report)
    versions.accept_observation_version(source, CHIP, result)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 6
    checks = result["market_checks"]
    assert checks["invalid_rows"] == checks["incoming"] == checks["published"] == 1
    assert checks["requests"] == checks["unconfirmed"] == 4
    assert checks["errors"] == checks["unattempted"] == 1
    assert "sensitive" not in str(result)
    receipt = result["partial_observation_version"]
    rows = versions.read_observation_version(source, CHIP, receipt, as_of=receipt["observed_at"])
    assert rows.symbol.tolist() == [raw.ts_code.iloc[0]]


@pytest.mark.parametrize("case", ["tamper", "damaged_receipt", "bad_counts"])
def test_partial_chip_receipt_requires_untouched_review_and_matching_measurements(
    tmp_path, monkeypatch, case
):
    source = tmp_path / "market_data"
    raw, fresh, report = _batch(source, 2, [1])
    if case == "bad_counts":
        report["changed_fields"]["winner_rate"] = 1
    if case == "damaged_receipt":

        def damaged(*args, **kwargs):
            raise ValueError("sensitive")

        monkeypatch.setattr(versions, "read_observation_version", damaged)

    def pages(api, **params):
        if case == "tamper":
            path = tmp_path / report["review_file"]
            pd.read_parquet(path).assign(weight_avg=14.5).to_parquet(path, index=False)
        return raw[raw.ts_code.eq(params["ts_code"])]

    result = revisions.verify_market_changes(_fetch(pages), source, CHIP, fresh, report)
    assert result["state"] == "conflict" and result["existing_key_changes"] == 2
    assert "partial_observation_version" not in result and "sensitive" not in str(result)
    assert result["market_checks"]["incoming"] == 0 and result["market_checks"]["unconfirmed"] == 2


def test_partial_chip_missing_single_response_does_not_block_later_keys(tmp_path):
    source = tmp_path / "market_data"
    raw, fresh, report = _batch(source, 3, [1])

    def pages(api, **params):
        match = raw[raw.ts_code.eq(params["ts_code"])]
        return match.iloc[:0] if match.index.item() == 0 else match

    result = revisions.verify_market_changes(_fetch(pages), source, CHIP, fresh, report)
    checks = result["market_checks"]
    assert checks["requests"] == checks["unconfirmed"] == 2 and checks["unmatched"] == 1
    assert checks["incoming"] == 1 and result["existing_key_changes"] == 3
    receipt = result["partial_observation_version"]
    visible = versions.read_observation_version(source, CHIP, receipt, as_of=receipt["observed_at"])
    assert visible.symbol.tolist() == [raw.ts_code.iloc[2]]
