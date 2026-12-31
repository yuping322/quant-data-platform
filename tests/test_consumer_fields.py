"""Provider rows through FullA's append-only store to the public read API, offline."""

from datetime import date

import pandas as pd
import pytest

from qdata.api import DataQuery, InvalidQueryError, open_client
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare import _normalize_money_flow
from scripts import fulla_coverage as cache
from scripts import fulla_sessions, fulla_snapshot
from scripts.fulla_supplement import Refresh


def test_net_volume_converted_once_and_saved_even_with_an_old_schema(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    folder = source / "daily/money_flow"
    folder.mkdir(parents=True)
    old = folder / "old.parquet"
    pd.DataFrame({"symbol": ["000001.SZ"], "date": [date(2026, 11, 2)], "net_inflow": [123.0]}).to_parquet(
        old, index=False
    )
    raw = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "600000.SH", "920001.BJ"],
            "trade_date": "20261103",
            "net_mf_amount": [1.25, -2, None],
            "net_mf_vol": [3, -5, None],
            **{
                f"{side}_{bucket}_amount": 1
                for side in ("buy", "sell")
                for bucket in ("sm", "md", "lg", "elg")
            },
        }
    )
    frame = fulla_sessions.transform("money_flow", raw, "2026-11-03", None)
    column = "net_mf_volume_shares"
    assert DEFAULT_CONTRACTS.get("money_flow").field(column).unit == "shares"
    for result in (frame, _normalize_money_flow(raw)):
        assert result[column].iloc[:2].tolist() == [300, -500]
        assert result.net_inflow.iloc[:2].tolist() == [12500, -20000]
        assert pd.isna(result[column].iloc[2])
    assert column not in _normalize_money_flow(raw.drop(columns="net_mf_vol"))

    monkeypatch.setitem(fulla_sessions.MIN_ROWS, "money_flow", 3)
    fulla_sessions.write_shard(folder, old, "2026-11-03", frame)
    assert column not in pd.read_parquet(old)
    sid = fulla_snapshot.build(tmp_path, source, minimum=1)
    data = (
        open_client(tmp_path, snapshot=sid)
        .query(DataQuery("money_flow", columns=("date", "symbol", column)))
        .data
    )
    assert len(data) == 4 and data[column].isna().sum() == 2
    assert sorted(data[column].dropna()) == [-500, 300]


def _refresh(source, raw):
    (source / "meta").mkdir(parents=True)
    day = date(2026, 12, 25)
    pd.DataFrame({"date": [day], "is_trading_day": [True]}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    def request(api, **params):
        if api in {"top10_holders", "top10_floatholders"}:
            return raw.loc[raw.ann_date.eq(params["ann_date"])].copy()
        return raw

    return Refresh(source, day, day, 10, request)


@pytest.mark.parametrize("name", ["shareholder", "top_shareholders", "top10_float_shareholders"])
def test_disclosed_revisions_can_coexist_with_undated_legacy_rows(tmp_path, name):
    source = tmp_path / "market_data"
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "end_date": "20260930",
            "ann_date": ["20261218", "20261221"],
            "holder_num": [300, 500],
            "holder_name": "sample",
            "hold_amount": [300, 500],
        }
    )
    frame, origin = _refresh(source, raw).inputs(name)
    value = "num_shareholders" if name == "shareholder" else "holding_shares"
    if name != "shareholder":
        assert frame["rank"].tolist() == [1, 1]
    old = source / "quarterly" / name / "old.parquet"
    old.parent.mkdir(parents=True)
    keys = list(DEFAULT_CONTRACTS.get(name).business_key)
    legacy = frame.iloc[:1][[*keys, value]].assign(report_date=date(2026, 9, 30))
    legacy.to_parquet(old, index=False)
    first = fulla_snapshot.build(tmp_path, source, minimum=2)

    with pytest.raises(ValueError, match="null key"):
        cache.append(source, name, frame.assign(pub_date=None), origin)
    with pytest.raises(ValueError, match="predates"):
        cache.append(source, name, frame.assign(pub_date="20260601"), origin)
    assert cache.append(source, name, frame, origin)["added"] == 2
    assert cache.append(source, name, frame, origin)["added"] == 0
    last = fulla_snapshot.build(tmp_path, source, minimum=2)
    assert first != last
    client = open_client(tmp_path, snapshot=last)
    with pytest.raises(InvalidQueryError, match="pub_date"):
        open_client(tmp_path, snapshot=first).query(DataQuery(name, knowledge_time="2026-12-24"))
    assert client.query(DataQuery(name, all_revisions=True)).data.pub_date.isna().sum() == 1
    for day, expected in [("2026-12-17", []), ("2026-12-19", [300]), ("2026-12-22", [500])]:
        got = client.query(DataQuery(name, columns=(value,), knowledge_time=day))
        assert got.data[value].tolist() == expected


def test_exchange_delisting_and_forecast_year_are_queryable(tmp_path):
    source = tmp_path / "market_data"
    raw = pd.DataFrame(
        {
            "ts_code": ["510000.SH", "510001.SH"],
            "list_date": "20200101",
            "delist_date": ["20261102", None],
            "due_date": "20261001",
        }
    )
    frame, origin = _refresh(source, raw).inputs("etf_list")
    assert cache.append(source, "etf_list", frame, origin)["added"] == 2
    estimate = pd.DataFrame(
        {"symbol": ["000001.SZ"], "report_date": ["20261225"], "forecast_year": [2026], "eps_mean": [1.5]}
    )
    assert cache.append(source, "analyst_forecast", estimate, "test")["added"] == 1
    sid = fulla_snapshot.build(tmp_path, source, minimum=3)
    client = open_client(tmp_path, snapshot=sid)
    etfs = client.query(DataQuery("etf_list", columns=("etf_code", "delist_date"))).data
    dates = etfs.set_index("etf_code").delist_date
    assert str(dates["510000.SH"])[:10] == "2026-11-02" and pd.isna(dates["510001.SH"])
    got = client.query(DataQuery("analyst_forecast", columns=("forecast_year",)))
    assert got.data.forecast_year.item() == 2026


def test_shareholder_bad_dates_held_without_losing_valid_disclosures(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "quarterly/shareholder"
    folder.mkdir(parents=True)
    frame = pd.DataFrame(
        {
            "symbol": ["A", "B", "C", "D"],
            "report_date": date(2026, 12, 20),
            "pub_date": ["20261218", "20261221", None, "invalid"],
            "num_shareholders": [10, 20, 30, 40],
        }
    )
    # The original archive has string dates, including unknown and misordered values.
    frame.iloc[[0, 2, 3]].to_parquet(folder / "legacy.parquet", index=False)
    expected = {
        "state": "conflict",
        "added": 1,
        "held": 3,
        "held_disclosure_dates": {"undated": 2, "before_report": 1},
    }
    assert cache.append(source, "shareholder", frame, "fixture") == expected
    assert cache.append(source, "shareholder", frame, "fixture") == {**expected, "added": 0}
    sid = fulla_snapshot.build(tmp_path, source, minimum=1)
    client = open_client(tmp_path, snapshot=sid)
    query = DataQuery("shareholder", all_revisions=True)
    assert len(client.query(query).data) == 4
    for all_revisions in (False, True):
        result = client.query(
            DataQuery(
                "shareholder", knowledge_time="2026-12-24", columns=("symbol",), all_revisions=all_revisions
            )
        )
        assert result.data.symbol.tolist() == ["B"]
