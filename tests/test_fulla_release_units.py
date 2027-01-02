"""Only exact, independently re-produced unit errors in a disposable archive may change."""

from datetime import date, timedelta

import pandas as pd
import pytest

from scripts import fulla_release_units as units

DAY = date(2025, 1, 2)
CODE = "600000.SH"
RELEASE = "restricted_release"
FORECAST = "performance_forecast"


def _file(root, name, rows, part="original"):
    path = root / "event" / name / f"{part}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path, index=False)
    return path


def _forecast(**kw):
    return {
        "symbol": CODE,
        "announce_date": DAY,
        "period": "2024-12-31",
        "forecast_type": "预减",
        "net_profit_lower": -15.25,
        "net_profit_upper": -10.0,
        "change_ratio_lower": -30.0,
        "change_ratio_upper": -20.0,
        "_source": "forecast_vip",
        **kw,
    }


def _release(**kw):
    return {
        "symbol": CODE,
        "release_date": DAY,
        "release_shares": 1500000000.0,
        "release_ratio": 1.5,
        "_source": "share_float",
        **kw,
    }


class Client:
    def __init__(self):
        self.calls = []
        self.forecast = pd.DataFrame(
            [
                {
                    "ts_code": CODE,
                    "ann_date": "20250102",
                    "end_date": "20241231",
                    "type": "预减",
                    "net_profit_min": -15.25,
                    "net_profit_max": -10.0,
                    "p_change_min": -30.0,
                    "p_change_max": -20.0,
                }
            ]
        )
        self.release = pd.DataFrame(
            {
                "ts_code": CODE,
                "ann_date": "20241228",
                "float_date": "20250102",
                "float_share": [100000.0, 50000.0],
                "float_ratio": [1.0, 0.5],
                "holder_name": ["甲", "乙"],
                "share_type": "定增",
            }
        )
        self.capital = pd.DataFrame([{"ts_code": CODE, "trade_date": "20250102", "total_share": 1000.0}])
        self.direct = None

    def pages(self, api, **params):
        self.calls.append((api, params))
        if api == "daily_basic":
            return self.capital
        frame = self.release if api == "share_float" else self.forecast
        if "ts_code" in params:
            return frame.iloc[::-1] if self.direct is None else self.direct
        return frame


def test_corrects_only_proven_targets_with_reversible_scoped_evidence(tmp_path):
    source = tmp_path / "market_data"
    client = Client()
    a = _file(source, FORECAST, [_forecast(), _forecast(announce_date=DAY - timedelta(days=1))])
    b = _file(source, RELEASE, [_release(), _release(release_date=DAY + timedelta(days=1))])
    reports = units.run(source, DAY, DAY, client)
    assert all(r["converted_rows"] == 1 and r["unverified_unit_rows"] == 0 for r in reports)
    assert reports[1]["share_unit_checks"] == {"shares": 1}
    assert [api for api, _ in client.calls] == [
        "forecast_vip",
        "forecast",
        "share_float",
        "daily_basic",
        "share_float",
    ]
    assert client.calls[1][1] == {"ann_date": "20250102", "ts_code": CODE, "limit": 1000}
    assert client.calls[4][1] == {"float_date": "20250102", "ts_code": CODE, "limit": 1000}
    forecast = pd.read_parquet(a)
    release = pd.read_parquet(b)
    assert forecast.net_profit_lower.tolist() == [-152500.0, -15.25]
    assert forecast.net_profit_upper.tolist() == [-100000.0, -10.0]
    assert release.release_shares.tolist() == [150000.0, 1500000000.0]
    assert release.release_ratio.tolist() == [1.5, 1.5]
    assert forecast._source.eq("forecast_vip").all() and release._source.eq("share_float").all()
    assert units.original_values(FORECAST, forecast.iloc[0]) == {
        "net_profit_lower": -15.25,
        "net_profit_upper": -10.0,
    }
    assert units.original_values(RELEASE, release.iloc[0]) == {"release_shares": 1500000000.0}
    with pytest.raises(ValueError):
        units.original_values(RELEASE, release.assign(release_shares=15.0).iloc[0])
    before = a.read_bytes(), b.read_bytes()
    client.calls.clear()
    reports = units.run(source, DAY, DAY, client)
    assert not client.calls and before == (a.read_bytes(), b.read_bytes())
    assert all(not r["replaced_files"] and r["previously_converted"] == 1 for r in reports)


@pytest.mark.parametrize(
    "case",
    [
        "ratio",
        "missing",
        "reversed",
        "wrong_issuer",
        "wrong_day",
        "wrong_period",
        "ambiguous",
        "mixed",
        "wrong_type",
        "scale",
        "source",
        "aux",
        "zero",
        "current",
    ],
)
def test_forecast_refuses_ambiguous_or_partial_changes(tmp_path, case):
    client = Client()
    new = client.forecast
    client.direct = {
        "missing": new.drop(columns="net_profit_max"),
        "reversed": new.assign(net_profit_min=-10.0, net_profit_max=-15.25),
        "wrong_issuer": new.assign(ts_code="600001.SH"),
        "wrong_day": new.assign(ann_date="20250101"),
        "wrong_period": new.assign(end_date="20240930"),
        "ambiguous": pd.concat([new, new]),
    }.get(case)
    old = _forecast(
        **{
            "ratio": {"change_ratio_upper": -10.0},
            "mixed": {"net_profit_lower": -152500.0},
            "wrong_type": {"forecast_type": "预增"},
            "scale": {"net_profit_upper": 2.0},
            "source": {"_source": "unknown"},
            "aux": {"unverified_metric": 2.0},
            "current": {"net_profit_lower": -152500.0, "net_profit_upper": -100000.0},
        }.get(case, {})
    )
    if case == "zero":
        client.forecast = new.assign(net_profit_min=0.0, net_profit_max=0.0)
        old.update(net_profit_lower=0.0, net_profit_upper=0.0)
    path = _file(tmp_path, FORECAST, [old])
    original = path.read_bytes()
    result = units.run(tmp_path, DAY, DAY, client)[0]
    assert result["unverified_unit_rows"] == int(case != "current")
    assert path.read_bytes() == original and not result["replaced_files"]


@pytest.mark.parametrize(
    "case",
    [
        "native",
        "wrong_direction",
        "lots",
        "ratio",
        "ratio_absent",
        "market_value",
        "renamed",
        "composition",
        "incomplete",
        "identity",
        "different_type",
        "wrong_issuer",
        "wrong_day",
        "missing_holder",
        "multiple_ann",
        "repeat",
        "missing_total",
        "duplicate_total",
        "wrong_total",
        "wrong_session",
        "unknown_source",
    ],
)
def test_release_requires_full_company_and_capital_proof(tmp_path, case):
    client = Client()
    data = client.release
    client.direct = {
        "renamed": data.assign(holder_name=["甲", "丙"]),
        "composition": data.assign(float_share=[90000.0, 60000.0], float_ratio=[0.9, 0.6]),
        "incomplete": data.iloc[:1],
        "identity": data.assign(ann_date="20241229"),
        "different_type": data.assign(share_type="其他"),
        "wrong_issuer": data.assign(ts_code="600001.SH"),
        "wrong_day": data.assign(float_date="20250101"),
    }.get(case)
    client.release = {
        "missing_holder": data.drop(columns="holder_name"),
        "multiple_ann": data.assign(ann_date=["20241228", "20241229"]),
        "repeat": pd.concat([data, data]),
        "lots": data.assign(float_share=[10.0, 5.0]),
    }.get(case, data)
    client.capital = {
        "missing_total": pd.DataFrame(),
        "duplicate_total": pd.concat([client.capital, client.capital]),
        "wrong_total": client.capital.assign(total_share=4000.0),
        "wrong_session": client.capital.assign(trade_date="20250101"),
    }.get(case, client.capital)
    old = _release(
        **{
            "native": {"release_shares": 150000.0},
            "wrong_direction": {"release_shares": 15.0},
            "lots": {"release_shares": 150000.0},
            "ratio": {"release_ratio": 1.4},
            "ratio_absent": {"release_ratio": None},
            "market_value": {"release_market_value": 100.0},
            "unknown_source": {"_source": None},
        }.get(case, {})
    )
    path = _file(tmp_path, RELEASE, [old])
    before = path.read_bytes()
    report = units.run(tmp_path, DAY, DAY, client)[0]
    if case == "lots":
        assert report["share_unit_checks"] == {"ten_thousand_shares": 1}
    assert report["unverified_unit_rows"] == int(case != "native")
    if case == "native":
        assert report["current_rows"] == 1 and not report["company_requests"]
    assert before == path.read_bytes() and report["converted_rows"] == 0


def test_duplicate_across_shards_never_uses_first_or_last(tmp_path):
    source = tmp_path / "market_data"
    a = _file(source, FORECAST, [_forecast()])
    b = _file(source, FORECAST, [_forecast(period="20241231")], part="other")
    prior = a.read_bytes(), b.read_bytes()
    client = Client()
    report = units.run(source, DAY, DAY, client)[0]
    assert report["unit_unverified_reasons"] == {"duplicate_key": 2}
    assert len(pd.read_parquet(tmp_path / report["review_file"])) == 2
    assert not client.calls and prior == (a.read_bytes(), b.read_bytes())


def test_release_unit_sample_isolated_from_unrelated_shards(tmp_path):
    from scripts.fulla_backfill_sample import plan
    from scripts.fulla_maintenance import run_maintenance

    selected = [
        "base/trading_calendar.parquet",
        "event/performance_forecast.parquet",
        "event/restricted_release/2025.parquet",
    ]
    files = [*selected, "event/repurchase/2025.parquet", "eod/daily_basic.parquet"]
    assert plan(["release_units"], DAY, DAY, files) == {"release_units": selected}
    assert run_maintenance(tmp_path, "release_units", DAY, DAY) == []


def test_one_float_step_does_not_discard_whole_share_holders(tmp_path):
    import math

    client = Client()
    upper = math.nextafter(100000.0, math.inf)
    lower = math.nextafter(50000.0, 0.0)
    client.release["float_share"] = [upper, lower]
    _file(tmp_path, RELEASE, [_release()])
    result = units.run(tmp_path, DAY, DAY, client)[0]
    assert result["complete"] and result["converted_rows"] == 1
    outside = math.nextafter(upper, math.inf)
    assert units.share_count(outside) == outside
    assert units.share_count(1.5) == 1.5


def test_unrecognized_providers_dont_count_as_complete_or_print_source(tmp_path):
    _file(tmp_path, RELEASE, [_release(_source="private-source")])
    result = units.run(tmp_path, DAY, DAY, Client())[0]
    assert not result["complete"] and result["converted_rows"] == 0
    assert result["unmatched_source_counts"] == {"other": 1}
    assert "private-source" not in str(result)


@pytest.mark.parametrize("name,fixture", [(FORECAST, _forecast), (RELEASE, _release)])
@pytest.mark.parametrize("mismatch", [True, False])
def test_legacy_provider_label_still_requires_independent_evidence(tmp_path, name, fixture, mismatch):
    client = Client()
    old = fixture(_source="tushare")
    path = _file(tmp_path, name, [old])
    before = path.read_bytes()
    if mismatch:
        client.direct = pd.DataFrame()
    report = units.run(tmp_path, DAY, DAY, client)[0]
    assert report["company_requests"] == 1
    assert report["converted_rows"] == int(not mismatch)
    if mismatch:
        assert not report["complete"] and path.read_bytes() == before
    else:
        current = pd.read_parquet(path).iloc[0]
        assert current._source == "tushare"
        original = units.original_values(name, current)
        assert all(old[key] == value for key, value in original.items())


def test_legacy_timestamp_is_preserved_while_extra_measures_block_conversions(tmp_path):
    original = _release(_source="tushare", _fetched_at="2025-01-01T13:12:00+08:00")
    path = _file(tmp_path, RELEASE, [original])
    result = units.run(tmp_path, DAY, DAY, Client())[0]
    assert result["converted_rows"] == 1
    assert pd.read_parquet(path).iloc[0]["_fetched_at"] == original["_fetched_at"]
    _file(tmp_path, RELEASE, [{**original, "custom_measure": 200.0}])
    result = units.run(tmp_path, DAY, DAY, Client())[0]
    assert result["converted_rows"] == 0 and result["unmatched_field_counts"] == {"other": 1}


@pytest.mark.parametrize("native", [True, False])
def test_detailed_release_requires_exact_issuer_confirmation(tmp_path, native):
    client = Client()
    client.release = client.release.iloc[:1]
    record = _release(
        announce_date="20241228",
        holder_name="甲",
        share_type="定增",
        release_shares=100000.0 if native else 1000000000.0,
        release_ratio=1.0,
    )
    path = _file(tmp_path, RELEASE, [record])
    original = path.read_bytes()
    report = units.run(tmp_path, DAY, DAY, client)[0]
    assert report["complete"] and report["company_requests"] == 1
    assert report["current_rows"] == int(native)
    assert report["converted_rows"] == int(not native)
    current = pd.read_parquet(path).iloc[0]
    assert current.holder_name == "甲" and current.release_shares == 100000.0
    if native:
        assert path.read_bytes() == original
    else:
        assert units.original_values(RELEASE, current)["release_shares"] == record["release_shares"]
        current["holder_name"] = "乙"
        with pytest.raises(ValueError, match="Mismatched release"):
            units.original_values(RELEASE, current)


@pytest.mark.parametrize("case", ["multiple", "day", "type", "holder", "company", "extra", "alias"])
def test_legacy_holder_conflicts_never_change_archive(tmp_path, case):
    client = Client()
    if case != "multiple":
        client.release = client.release.iloc[:1]
    if case == "company":
        client.direct = client.release.assign(holder_name="丙")
    record = _release(announce_date="20241228", holder_name="甲", share_type="定增")
    if case != "multiple":
        record.update(release_shares=100000.0, release_ratio=1.0)
    record.update(
        {
            "day": {"announce_date": "20241227"},
            "type": {"share_type": "其他"},
            "holder": {"holder_name": "乙"},
            "extra": {"more": 1},
            "alias": {"holder": "甲"},
        }.get(case, {})
    )
    path = _file(tmp_path, RELEASE, [record])
    before = path.read_bytes()
    result = units.run(tmp_path, DAY, DAY, client)[0]
    assert result["unverified_unit_rows"] == 1 and not result["complete"]
    assert not result["converted_rows"] and before == path.read_bytes()


@pytest.mark.parametrize(
    "case", ["match", "direct", "version", "first", "prior", "summary", "reason", "partial", "extra"]
)
def test_forecast_with_archive_disclosures_verifies_both_provider_readings(tmp_path, case):
    metadata = {
        "first_ann_date": "20250101",
        "last_parent_net": 12.0,
        "update_flag": "1",
        "summary": "业绩预告",
        "change_reason": "收入减少",
    }
    client = Client()
    client.forecast = client.forecast.assign(**metadata)
    if case == "direct":
        client.direct = client.forecast.assign(update_flag="0")
    metadata.update(
        {
            "version": {"update_flag": "0"},
            "first": {"first_ann_date": "20241231"},
            "prior": {"last_parent_net": 120000},
            "summary": {"summary": "另一版本"},
            "reason": {"change_reason": None},
            "partial": {"update_flag": None},
            "extra": {"unknown_field": 1},
        }.get(case, {})
    )
    path = _file(tmp_path, FORECAST, [_forecast(**metadata)])
    before = path.read_bytes()
    result = units.run(tmp_path, DAY, DAY, client)[0]
    assert result["complete"] == (case == "match")
    if case != "match":
        assert before == path.read_bytes()
        return
    current = pd.read_parquet(path).iloc[0]
    assert current.net_profit_lower == -152500
    assert units.original_values(FORECAST, current)["net_profit_lower"] == -15.25
    current["summary"] = "更正"
    with pytest.raises(ValueError, match="revision"):
        units.original_values(FORECAST, current)


@pytest.mark.parametrize("case", ["native", "scaled", "count", "class", "announcement", "issuer", "repeat"])
def test_counted_release_requires_complete_homogeneous_group(tmp_path, case):
    client = Client()
    record = _release(announce_date="20241228", holder_count=2.0, share_type="定增")
    if case == "native":
        record["release_shares"] = 150000.0
    if case == "count":
        record["holder_count"] = 1
    if case == "class":
        client.release.loc[1, "share_type"] = "其他"
    if case == "announcement":
        record["announce_date"] = "20241227"
    if case == "issuer":
        client.direct = client.release.iloc[:1]
    if case == "repeat":
        client.release.loc[1, "holder_name"] = "甲"
    path = _file(tmp_path, RELEASE, [record])
    before = path.read_bytes()
    result = units.run(tmp_path, DAY, DAY, client)[0]
    assert result["current_rows"] == int(case == "native")
    assert result["complete"] == (case in ("native", "scaled"))
    if case != "scaled":
        assert path.read_bytes() == before
    else:
        current = pd.read_parquet(path).iloc[0]
        assert current.release_shares == 150000.0
        assert units.original_values(RELEASE, current)["release_shares"] == record["release_shares"]
        current["holder_count"] = 2.5
        with pytest.raises(ValueError):
            units.original_values(RELEASE, current)


@pytest.mark.parametrize("case", ["complete", "missing", "outside", "wrong_issuer", "error"])
def test_forecast_history_checks_every_day_in_one_company_request(tmp_path, case):
    from scripts.fulla_maintenance import run_maintenance

    client = Client()
    client.parallel_pages = True
    second = DAY + timedelta(days=31)
    history = pd.concat([client.forecast, client.forecast.assign(ann_date="20250202")])
    first = _file(tmp_path, FORECAST, [_forecast(), _forecast(announce_date=second)])
    release = _file(tmp_path, RELEASE, [_release()])
    original = release.read_bytes()

    def read(api, **params):
        client.calls.append((api, params))
        if api == "forecast_vip":
            return history.loc[history.ann_date.eq(params["start_date"])]
        assert api == "forecast"
        if case == "error":
            raise TimeoutError
        return {
            "missing": history.iloc[1:],
            "outside": history.assign(ann_date="20250302"),
            "wrong_issuer": history.assign(ts_code="600001.SH"),
        }.get(case, history)

    client.pages = read
    results = run_maintenance(tmp_path, "forecast_units", DAY, second, client)
    assert len(results) == 1 and results[0]["table"] == FORECAST
    assert results[0]["company_requests"] == 1 and results[0]["batch_requests"] == 2
    assert client.calls[-1][1] == {
        "limit": 1000,
        "ts_code": CODE,
        "start_date": "20250102",
        "end_date": "20250202",
    }
    assert results[0]["converted_rows"] == {"complete": 2, "missing": 1}.get(case, 0)
    assert results[0]["complete"] == (case == "complete")
    assert release.read_bytes() == original
    if case == "missing":
        assert pd.read_parquet(first).net_profit_lower.tolist() == [-15.25, -152500]


def test_forecasts_only_sample_skips_share_files():
    from scripts.fulla_backfill_sample import plan

    files = [
        "base/trading_calendar.parquet",
        "event/performance_forecast.parquet",
        "event/restricted_release.parquet",
    ]
    assert plan(["forecast_units"], DAY, DAY, files) == {"forecast_units": files[:2]}
