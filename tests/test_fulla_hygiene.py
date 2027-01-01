"""FullA hygiene maintenance must preserve source rows and every canonical version."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from qdata.api import DataQuery, open_client
from scripts import fulla_hygiene as hygiene
from scripts import fulla_snapshot as snapshots
from scripts.repair_fulla_hygiene import repair_lake

START = date(2024, 1, 1)
END = date(2024, 6, 30)
PERIOD = date(2024, 3, 31)
EARLY = date(2024, 3, 20)
PUB = date(2024, 4, 19)
CODE = "000001.SZ"


def _write(source, name, data, stem="2024", layer="daily"):
    path = source / layer / name / f"{stem}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    data.to_parquet(path, index=False)
    return path


def _holders():
    return pd.DataFrame(
        {
            "symbol": [CODE, CODE, "000002.SZ", "000003.SZ"],
            "report_date": PERIOD,
            "pub_date": [PUB, date(2024, 4, 25), EARLY, EARLY],
            "num_shareholders": [100.0, 105.0, 110.0, 120.0],
            "vendor_field": [1, 2, 3, 4],
        }
    )


def _lookup(api, **params):
    if api == "stk_holdernumber":
        return pd.DataFrame(
            [
                {
                    "ts_code": params["ts_code"],
                    "end_date": "20240331",
                    "ann_date": "20240419",
                    "holder_num": 110.0,
                }
            ]
        )
    assert api == "dividend"
    return pd.DataFrame(
        [
            {
                "ts_code": params["ts_code"],
                "end_date": "20240331",
                "ex_date": "20240510",
                "ann_date": "20240419",
                "cash_div_tax": 1.0,
                "cash_div": 1.0,
            }
        ]
    )


def test_holder_latest_isolation_and_snapshot_immutability(tmp_path):
    source = tmp_path / "market_data"
    path = _write(source, "shareholder", _holders(), layer="quarterly")
    first = snapshots.build(tmp_path, source, minimum=1)
    original = {p: p.read_bytes() for p in (tmp_path / "canonical").rglob("*") if p.is_file()}
    [info] = hygiene.run(source, START, END, SimpleNamespace(pages=_lookup))
    assert info["maintenance"] == "hygiene" and info["rows_after"] == info["rows_before"] == 4
    assert info["totals"]["pit_corrected"] == 1 and info["conflicting_rows_held"] == 1
    assert pd.read_parquet(path).pub_date.tolist() == [PUB, date(2024, 4, 25), PUB, EARLY]
    assert pd.read_parquet(path).vendor_field.tolist() == [1, 2, 3, 4]
    evidence = pd.read_parquet(tmp_path / info["review_files"][0])
    assert evidence.pub_date.tolist() == [EARLY, EARLY]
    second = snapshots.build(tmp_path, source, minimum=1, allow_replace={"shareholder"})
    assert first != second and snapshots.verify(tmp_path, source, minimum=1)["by_table"]["shareholder"] == 4
    assert all(p.read_bytes() == content for p, content in original.items())
    client = open_client(tmp_path, snapshot=second)
    before = client.query(DataQuery("shareholder", knowledge_time="2024-04-18", all_revisions=True))
    assert before.data.empty
    now = client.query(DataQuery("shareholder", knowledge_time="2024-06-30", all_revisions=True))
    assert sorted(now.data.num_shareholders) == [100.0, 105.0, 110.0]
    prior = open_client(tmp_path, snapshot=first)
    assert sorted(
        prior.query(DataQuery("shareholder", knowledge_time=END, all_revisions=True)).data.num_shareholders
    ) == [100.0, 105.0]
    assert hygiene.run(source, START, END, SimpleNamespace(pages=_lookup))[0]["files_changed"] == 0


def test_cli_compatibility_quote_evidence_and_no_trade_predicate(tmp_path):
    source = tmp_path / "market_data"
    frame = pd.DataFrame(
        {
            "symbol": ["A", "B", "C", "D", "E", "F"],
            "date": [PUB] * 5 + [date(2023, 12, 31)],
            "open": [0, 0, -1, 0, 0, 0],
            "high": [0, 10, 10, 0, 0, 0],
            "low": [0, 0, 0, 0, 0, 0],
            "close": [8.0, 8.0, 8.0, 0.0, 8.0, 8.0],
            "volume": [0.0, 10.0, 0.0, 0.0, None, 0.0],
            "amount": [0, 10, 0, 0, 0, 0],
            "vendor_field": ["x"] * 6,
        }
    )
    bond = _write(source, "convert_bond_hist", frame)
    future = _write(source, "commodity_futures_daily", frame)
    kwargs = {"start": START, "stop": END}
    assert repair_lake(tmp_path, **kwargs)["datasets"]["convert_bond_hist"]["totals"]["ohl_nullified"] == 3
    assert not (tmp_path / "disclosure_review").exists()
    result = repair_lake(tmp_path, apply=True, **kwargs)["datasets"]
    assert result["convert_bond_hist"]["conflicting_rows_held"] == 4
    assert result["commodity_futures_daily"]["totals"]["ohl_nullified"] == 10
    assert pd.read_parquet(bond).open.isna().tolist() == [True, False, False, False, False, False]
    assert pd.read_parquet(future).open.isna().tolist() == [True, True, True, False, True, False]
    for path in (bond, future):
        saved = pd.read_parquet(path)
        assert saved.close.equals(frame.close) and saved.vendor_field.equals(frame.vendor_field)
        assert saved.high.iloc[1] == 10 and len(saved) == len(frame)
    raw = pd.read_parquet(tmp_path / result["convert_bond_hist"]["review_files"][0])
    pd.testing.assert_frame_equal(raw, frame.iloc[:5])
    previous = bond.read_bytes(), future.read_bytes()
    assert all(i["files_changed"] == 0 for i in hygiene.run(source, START, END))
    assert (bond.read_bytes(), future.read_bytes()) == previous


@pytest.mark.parametrize("name", ["dividend", "dividend_detail"])
def test_dividend_repair_needs_matching_amount_and_announcement(tmp_path, name):
    source = tmp_path / "market_data"
    field = "cash_dividend" if name == "dividend" else "cash_div"
    data = pd.DataFrame(
        {
            "symbol": [CODE, "000002.SZ"],
            "announce_date": EARLY,
            "report_date": PERIOD,
            "ex_date": date(2024, 5, 10),
            field: [1.0, 2.0],
        }
    )
    path = _write(source, name, data, layer="event")
    original = path.read_bytes()
    assert hygiene.run(source, START, END)[0]["conflicting_rows_held"] == 2
    assert path.read_bytes() == original
    [info] = hygiene.run(source, START, END, SimpleNamespace(pages=_lookup))
    assert info["totals"]["pit_corrected"] == info["conflicting_rows_held"] == 1
    assert pd.read_parquet(path).announce_date.tolist() == [PUB, EARLY]


def test_cross_shard_collision_blocks_correction_and_preserves_revisions(tmp_path):
    source = tmp_path / "market_data"
    holders = _holders().iloc[2:3]
    early = _write(source, "shareholder", holders, layer="quarterly")
    later = _write(source, "shareholder", holders.assign(pub_date=PUB), "later", "quarterly")
    values = pd.DataFrame({"symbol": [CODE, "000002.SZ"], "date": PUB, "pub_date": [None, None]})
    path = _write(source, "stock_valuation", values)
    _write(source, "stock_valuation", values.iloc[:1].assign(pub_date=PUB), "other")
    expected = early.read_bytes(), later.read_bytes()
    result = {item["table"]: item for item in hygiene.run(source, START, END, SimpleNamespace(pages=_lookup))}
    assert result["shareholder"]["conflicting_rows_held"] == 1
    assert (early.read_bytes(), later.read_bytes()) == expected
    assert result["stock_valuation"]["totals"]["pub_date_backfilled"] == 1
    assert pd.isna(pd.read_parquet(path).pub_date.iloc[0]) and pd.read_parquet(path).pub_date.iloc[1] == PUB


def test_reject_symlink_into_canonical_and_do_not_partially_install(tmp_path):
    source = tmp_path / "market_data"
    original = _write(source, "stock_valuation", pd.DataFrame([{"symbol": CODE, "date": PUB}]))
    target = _write(tmp_path / "canonical", "commodity_futures_daily", pd.DataFrame([{"date": PUB}]))
    link = source / "daily/commodity_futures_daily.parquet"
    link.symlink_to(target)
    raw = original.read_bytes(), target.read_bytes()
    with pytest.raises(ValueError, match="Unsafe"):
        hygiene.run(source, START, END)
    assert (original.read_bytes(), target.read_bytes()) == raw
    assert pq.read_metadata(original).num_rows == 1


@pytest.mark.parametrize("name", ["top_shareholders", "top10_float_shareholders"])
def test_ranked_holder_filing_requires_whole_identical_group(tmp_path, name):
    source = tmp_path / "market_data"
    data = pd.DataFrame(
        {
            "symbol": CODE,
            "report_date": PERIOD,
            "pub_date": EARLY,
            "rank": [1, 2],
            "shareholder_name": ["A", "B"],
            "holding_shares": [30.0, 20.0],
        }
    )
    direct = pd.DataFrame(
        {
            "ts_code": CODE,
            "end_date": "20240331",
            "ann_date": "20240419",
            "holder_name": ["B", "A"],
            "hold_amount": [20.0, 30.0],
        }
    )
    path = _write(source, name, data, layer="quarterly")
    client = SimpleNamespace(pages=lambda *args, **kwargs: direct.iloc[:1])
    assert hygiene.run(source, START, END, client)[0]["conflicting_rows_held"] == 2
    assert pd.read_parquet(path).pub_date.eq(EARLY).all()
    client.pages = lambda *args, **kwargs: direct
    assert hygiene.run(source, START, END, client)[0]["totals"]["pit_corrected"] == 2
    assert pd.read_parquet(path).pub_date.eq(PUB).all()


@pytest.mark.parametrize("case", ["outage", "ambiguous", "future", "different_company"])
def test_inconclusive_company_data_keeps_original_date_and_proof(tmp_path, case):
    source = tmp_path / "market_data"
    path = _write(source, "shareholder", _holders().iloc[2:3], layer="quarterly")
    original = path.read_bytes()

    def lookup(api, **params):
        if case == "outage":
            raise RuntimeError("upstream error")
        direct = _lookup(api, **params)
        if case == "ambiguous":
            return pd.concat([direct, direct.assign(ann_date="20240420")], ignore_index=True)
        if case == "future":
            return direct.assign(ann_date="20240701")
        return direct.assign(ts_code=CODE)

    [report] = hygiene.run(source, START, END, SimpleNamespace(pages=lookup))
    assert report["files_changed"] == 0 and report["conflicting_rows_held"] == 1
    assert original == path.read_bytes()
    assert pd.read_parquet(tmp_path / report["review_files"][0]).pub_date.item() == EARLY


def test_detect_concurrent_replacement_before_install(tmp_path):
    source = tmp_path / "market_data"
    path = _write(source, "shareholder", _holders().iloc[2:3], layer="quarterly")
    concurrent = _holders().iloc[3:].copy()

    def lookup(api, **params):
        other = tmp_path / "other.parquet"
        concurrent.to_parquet(other, index=False)
        other.replace(path)
        return _lookup(api, **params)

    with pytest.raises(ValueError, match="changed"):
        hygiene.run(source, START, END, SimpleNamespace(pages=lookup))
    assert pd.read_parquet(path).symbol.item() == "000003.SZ"


def test_one_company_response_is_reused_across_periods_and_shards(tmp_path):
    source = tmp_path / "market_data"
    dates = [(date(2024, 3, 31), date(2024, 4, 20)), (date(2024, 5, 31), date(2024, 6, 10))]
    calls = []
    for period, _ in dates:
        _write(
            source,
            "shareholder",
            pd.DataFrame(
                {"symbol": [CODE], "report_date": period, "pub_date": EARLY, "num_shareholders": 90}
            ),
            str(period),
            "quarterly",
        )

    def pages(api, **kwargs):
        calls.append((api, kwargs))
        return pd.DataFrame(
            [
                {"ts_code": CODE, "end_date": str(period), "ann_date": str(pub), "holder_num": 90}
                for period, pub in dates
            ]
        )

    [info] = hygiene.run(source, START, END, SimpleNamespace(pages=pages, parallel_pages=True))
    assert calls == [("stk_holdernumber", {"ts_code": CODE, "limit": 1000})]
    assert info["totals"]["pit_corrected"] == 2
    for period, pub in dates:
        assert pd.read_parquet(source / f"quarterly/shareholder/{period}.parquet").pub_date.item() == pub


def test_witness_errors_are_not_reinterpreted_as_dates(tmp_path):
    source = tmp_path / "market_data"
    frame = pd.concat([_holders().iloc[2:3].assign(symbol=f"{i:06d}.SZ") for i in range(1, 12)])
    _write(source, "shareholder", frame, "2024", "quarterly")
    calls = []

    def pages(api, **kwargs):
        calls.append(kwargs)
        raise RuntimeError("outage")

    [info] = hygiene.run(source, START, END, SimpleNamespace(pages=pages))
    assert len(calls) == 3
    assert info["files_changed"] == 0 and info["conflicting_rows_held"] == 11
