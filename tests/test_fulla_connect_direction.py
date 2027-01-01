"""Northbound routing, archive direction checks and refusal of ambiguous provider pages."""

import json
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_connect_direction import archive_counts, north_holdings, report_connect
from scripts.fulla_coverage import append, read

DAY = date(2026, 12, 29)
SYMBOLS = {"SH": "600000.SH", "SZ": "000001.SZ", "HK": "00700.HK"}


def record(market, **changes):
    return dict(
        {"trade_date": "20261229", "ts_code": SYMBOLS[market], "exchange": market, "vol": 1000, "ratio": 0.3},
        **changes,
    )


def fetcher(root, rows):
    def pages(api, **kwargs):
        assert api == "hk_hold"
        assert kwargs["trade_date"] == "20261229"
        assert kwargs["fields"] == "ts_code,trade_date,vol,ratio,exchange"
        return pd.DataFrame(rows.get(kwargs["exchange"], []))

    return SimpleNamespace(source=root, start=DAY, end=DAY, days=["20261229"], pages=pages)


def test_mixed_feed_uses_only_matching_northbound_routes_and_no_proxy_fields(tmp_path):
    rows = {
        "SH": [record("SH", exchange="沪股通", vol="1000.00"), record("HK", ratio=None)],
        "SZ": [record("SZ", exchange="深股通", ratio="0.10"), record("HK")],
    }
    data, api = north_holdings(fetcher(tmp_path, rows))
    assert set(data) == {"symbol", "date", "holding_shares", "holding_ratio"}
    assert data.symbol.tolist() == ["600000.SH", "000001.SZ"]
    assert data.holding_shares.tolist() == [1000, 1000] and data.holding_ratio.tolist() == [0.3, 0.1]
    assert data.date.tolist() == [DAY, DAY]
    report = report_connect(data, append(tmp_path, "north_holdings", data, api))
    assert report["state"] == "ok" and report["added"] == 2
    assert report["connect_checks"]["queries"]["SH"]["HK"] == 1
    assert "00700" not in json.dumps(report["connect_checks"])
    assert set(read(tmp_path, "north_holdings").symbol) == {"600000.SH", "000001.SZ"}


@pytest.mark.parametrize("rows", [{}, {"SH": [record("HK")], "SZ": [record("HK", exchange="港股通")]}])
def test_only_hong_kong_positions_remain_untouched_and_never_count_as_northbound(tmp_path, rows):
    archive = tmp_path / "daily" / "north_holdings" / "2026.parquet"
    archive.parent.mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["00700.HK"], "date": [DAY], "holding_shares": [100], "holding_ratio": [None]}
    ).to_parquet(archive, index=False)
    before = archive.read_bytes()
    data, api = north_holdings(fetcher(tmp_path, rows))
    assert data.empty
    report = report_connect(data, append(tmp_path, "north_holdings", data, api))
    assert report["state"] == "unverified" and report["error"] == "no_usable_northbound_records"
    assert report["connect_checks"]["archive"] == {
        "rows": 1,
        "SH": 0,
        "SZ": 0,
        "HK": 1,
        "other": 0,
        "valid_northbound": 0,
        "latest_northbound": None,
    }
    assert archive.read_bytes() == before and list(tmp_path.rglob("*.parquet")) == [archive]


@pytest.mark.parametrize(
    "fault",
    [
        {"exchange": "SZ"},
        {"exchange": "深股通"},
        {"exchange": None},
        {"exchange": "HK"},
        {"ts_code": "00700.HK"},
        {"ts_code": "000001.SH"},
        {"ts_code": "510300.SH"},
        {"ts_code": "600000.SZ"},
        {"ts_code": "\uff16\uff10\uff10\uff10\uff10\uff10.SH"},
        {"ts_code": None},
        {"trade_date": "20261228"},
        {"trade_date": "20261229 10:00"},
        {"trade_date": "2026-02-30"},
        {"trade_date": None},
        {"vol": -1},
        {"vol": 0.1},
        {"vol": 2**53},
        {"vol": None},
        {"vol": True},
        {"vol": "2_000"},
        {"vol": "200.000000000000001"},
        {"vol": 0, "ratio": 1},
        {"ratio": None},
        {"ratio": float("inf")},
        {"ratio": 100.01},
        {"ratio": "100.00000000000000001"},
        {"ratio": -1},
    ],
)
def test_malformed_response_rejects_entire_batch_without_leaking_values(tmp_path, fault):
    data, api = north_holdings(fetcher(tmp_path, {"SH": [record("SH", **fault)], "SZ": [record("SZ")]}))
    assert data.empty
    report = report_connect(data, append(tmp_path, "north_holdings", data, api))
    assert report["error"] == "invalid_northbound_response"
    assert report["connect_checks"]["invalid_rows"] == 1
    assert report["state"] == "unverified" and report["added"] == 0
    assert not list(tmp_path.rglob("*.parquet"))


@pytest.mark.parametrize("sh", [[record("SZ")], [record("SH"), record("SH")]])
def test_duplicate_or_ignored_exchange_filter_cannot_be_saved(tmp_path, sh):
    data, _ = north_holdings(fetcher(tmp_path, {"SH": sh, "SZ": [record("SZ")]}))
    assert data.empty and data.attrs["connect_checks"]["reason"] == "invalid_northbound_response"


def test_partial_markets_reported_without_overwriting_existing_conflict(tmp_path):
    data, _ = north_holdings(fetcher(tmp_path, {"SH": [record("SH", vol=0, ratio=0)]}))
    assert len(data) == 1
    assert report_connect(data, {"state": "ok"})["state"] == "partial"
    assert report_connect(data, {"state": "conflict"})["state"] == "conflict"


def test_archive_only_uses_unique_valid_records_within_cutoff(tmp_path):
    folder = tmp_path / "daily" / "north_holdings"
    folder.mkdir(parents=True)
    rows = pd.DataFrame(
        {
            "symbol": [
                "600000.SH",
                "000001.SZ",
                "000002.SZ",
                "00700.HK",
                "510300.SH",
                "600001.SH",
                "600002.SH",
            ],
            "date": ["20261227", "20261229", "20261230", "20261231", "20261229", "20261229", "20261229"],
            "exchange": ["沪股通", "深股通", "SZ", "HK", "SH", "SZ", "SH"],
            "holding_ratio": [1] * 6 + [101],
            "holding_shares": 12,
        }
    )
    rows.to_parquet(folder / "a.parquet", index=False)
    rows.iloc[[1]].assign(date="2026-12-29").to_parquet(folder / "b.parquet", index=False)
    assert archive_counts(tmp_path, DAY) == {
        "rows": 8,
        "SH": 3,
        "SZ": 3,
        "HK": 1,
        "other": 1,
        "valid_northbound": 1,
        "latest_northbound": "2026-12-27",
    }
    assert archive_counts(tmp_path)["latest_northbound"] == "2026-12-30"


def test_provider_failure_cannot_be_reported_as_an_empty_market(tmp_path):
    fetch = fetcher(tmp_path, {})

    def fail(*args, **kwargs):
        raise TimeoutError

    fetch.pages = fail
    with pytest.raises(TimeoutError):
        north_holdings(fetch)


def test_hk_shard_cannot_satisfy_a_cached_or_live_northbound_check(tmp_path):
    from scripts.fulla_coverage import coverage
    from scripts.fulla_supplement import update

    name = "north_holdings"
    old = pd.DataFrame({"symbol": ["00700.HK"], "date": DAY, "holding_shares": 222, "holding_ratio": 1})
    append(tmp_path, name, old, "hk_hold")
    feed = {"through": str(DAY)}
    report = coverage(tmp_path, feed, {}, {}, {name: 1})[name]
    assert report["latest"] is None and report["state"] == "unverified"
    assert report["archive_markets"]["HK"] == 1 and report["archive_markets"]["valid_northbound"] == 0
    append(tmp_path, "trading_calendar", pd.DataFrame({"date": [DAY], "is_trading_day": [1]}), "fixture")

    def only_hk(api, **kwargs):
        assert api == "hk_hold" and kwargs["exchange"] in ("SH", "SZ")
        return pd.DataFrame([record("HK")])

    fresh = update(tmp_path, DAY, "weekly", DAY, only_hk, datasets=[name])[name]
    assert fresh["state"] == "unverified" and fresh["error"] == "no_usable_northbound_records"
    assert fresh["added"] == 0 and len(read(tmp_path, name)) == 1
