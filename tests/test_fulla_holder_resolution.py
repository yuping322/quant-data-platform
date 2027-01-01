"""Routine announcement groups must be complete, even when replaying ties."""

from datetime import date

import pandas as pd
import pytest

from scripts.fulla_coverage import append, files_for
from scripts.fulla_holder_resolution import prepare_holder_batch

RANKED = ["top_shareholders", "top10_float_shareholders"]
PUB = date(2026, 10, 30)
PERIOD = date(2026, 9, 30)


def _rows(symbol="600000.SH", tied=False):
    return pd.DataFrame(
        {
            "symbol": symbol,
            "report_date": PERIOD,
            "pub_date": PUB,
            "shareholder_name": ["A", "B", "C"],
            "holding_shares": [30.0, 20.0, 20.0 if tied else 10.0],
            "rank": [1.0, 2.0, 2.0 if tied else 3.0],
            "holding_ratio": [0.3, 0.2, 0.2 if tied else 0.1],
            "shareholder_type": "institution",
            "change": [None, 1.0, 2.0],
        }
    )


@pytest.mark.parametrize("name", RANKED)
@pytest.mark.parametrize("reverse", [False, True])
def test_same_exact_filing_replays_published_ranks_only(tmp_path, name, reverse):
    source = tmp_path / "market_data"
    original = _rows(tied=True).assign(rank=[1, 3, 2])
    assert append(source, name, original, "fixture")["added"] == 3
    files = {p: p.read_bytes() for p in files_for(source, name)}
    fresh = _rows(tied=True)
    rows, checks = prepare_holder_batch(source, name, fresh.iloc[::-1] if reverse else fresh)
    assert checks == {"verified_rank_replays": 1}
    assert rows.set_index("shareholder_name")["rank"].to_dict() == {"A": 1, "B": 3, "C": 2}
    assert append(source, name, rows, "fresh") == {"added": 0, "held": 0, "state": "ok"}
    assert files == {p: p.read_bytes() for p in files_for(source, name)}
    assert fresh["rank"].tolist() == [1, 2, 2]


@pytest.mark.parametrize("name", RANKED)
@pytest.mark.parametrize(
    "case",
    [
        "no_archive",
        "name",
        "shares",
        "missing",
        "duplicate",
        "rank_order",
        "non_contiguous",
        "optional",
        "date",
    ],
)
def test_no_tie_breaking_on_changed_incomplete_or_unrelated_archive(tmp_path, name, case):
    source = tmp_path / "market_data"
    folder = source / "quarterly" / name
    folder.mkdir(parents=True)
    old = _rows(tied=True).assign(rank=[1, 3, 2])
    if case == "name":
        old.loc[2, "shareholder_name"] = "D"
    if case == "shares":
        old.loc[0, "holding_shares"] = 31.0
    if case == "missing":
        old = old.iloc[1:]
    if case == "duplicate":
        old.to_parquet(folder / "second.parquet")
    if case == "rank_order":
        old["rank"] = [2, 3, 1]
    if case == "non_contiguous":
        old["rank"] = [1, 3, 4]
    if case == "optional":
        old.loc[1, "change"] = None
    if case == "date":
        old["pub_date"] = date(2026, 11, 1)
    if case != "no_archive":
        old.to_parquet(folder / "original.parquet")
    raw = pd.concat([_rows(tied=True), _rows("600001.SH")])
    rows, report = prepare_holder_batch(source, name, raw)
    assert len(rows) == 3 and set(rows.symbol) == {"600001.SH"}
    assert report["holder_held_rows"] == 3 and report["holder_held_filings"] == 1
    held = pd.read_parquet(tmp_path / report["holder_review_file"])
    assert set(held.shareholder_name) == {"A", "B", "C"} and set(held.symbol) == {"600000.SH"}


@pytest.mark.parametrize("case", ["undated", "early", "late_report", "price", "missing", "duplicate_name"])
def test_partial_holdings_never_augment_or_shift_a_published_group(tmp_path, case):
    source = tmp_path / "market_data"
    name = RANKED[0]
    old = _rows()
    raw = _rows()
    if case == "undated":
        raw.loc[2, "pub_date"] = None
    if case == "early":
        raw.loc[2, "pub_date"] = date(2026, 9, 29)
    if case == "late_report":
        raw.loc[2, "report_date"] = date(2026, 12, 31)
    if case == "price":
        old = old.iloc[:2]
        raw.loc[1, "holding_shares"] = 16.0
    if case == "missing":
        raw = raw.iloc[:2]
    if case == "duplicate_name":
        raw.loc[2, "shareholder_name"] = "A"
    if case in ("price", "missing"):
        append(source, name, old, "fixture")
    rows, report = prepare_holder_batch(source, name, raw)
    assert rows.empty
    assert report["holder_held_rows"] == len(raw)
    assert len(pd.read_parquet(tmp_path / report["holder_review_file"])) == len(raw)


def test_account_counts_held_on_date_or_disputed_quantity(tmp_path):
    source = tmp_path / "market_data"
    raw = pd.DataFrame(
        {
            "symbol": ["A", "B", "B", "C", "D", "E"],
            "num_shareholders": [12.0, 10.0, 13.0, 9.0, None, 8.0],
            "report_date": PERIOD,
            "pub_date": [PUB, PUB, PUB, date(2026, 9, 1), PUB, PUB],
        }
    )
    append(source, "shareholder", raw.iloc[:1].assign(num_shareholders=11.0), "fixture")
    rows, report = prepare_holder_batch(source, "shareholder", raw)
    assert rows.symbol.tolist() == ["E"]
    assert "num_shareholders_change" not in rows.columns
    assert report["holder_reasons"] == {
        "existing_key_conflict": 1,
        "ambiguous_key": 2,
        "before_report": 1,
        "invalid_count": 1,
    }


@pytest.mark.parametrize("name", RANKED)
@pytest.mark.parametrize("issue", ["duplicate_holder", "ambiguous_key", "verified"])
def test_routine_never_publishes_partial_rankings(tmp_path, name, issue):
    from scripts.fulla_coverage import read
    from scripts.fulla_supplement import update

    source = tmp_path / "market_data"
    if issue == "verified":
        append(source, name, _rows(tied=True).assign(rank=[1, 3, 2]), "archive")
    group = _rows(tied=True)
    if issue == "duplicate_holder":
        group.loc[1, "shareholder_name"] = "A"
    payload = (
        pd.concat([group, _rows("600001.SH")], ignore_index=True)
        .drop(columns=["rank"])
        .rename(
            columns={
                "symbol": "ts_code",
                "report_date": "end_date",
                "pub_date": "ann_date",
                "shareholder_name": "holder_name",
                "holding_shares": "hold_amount",
                "holding_ratio": "hold_ratio",
                "shareholder_type": "holder_type",
                "change": "hold_change",
            }
        )
        .assign(ann_date="20261030", end_date="20260930")
    )

    def query(api, *, ann_date, limit, offset):
        assert api == ("top10_holders" if name == "top_shareholders" else "top10_floatholders")
        assert limit == 1000 and offset == 0
        return payload if ann_date == "20261030" else pd.DataFrame()

    checked = update(source, PUB, "weekly", PUB, query, datasets=[name])[name]
    assert checked["added"] == 3
    stored = read(source, name)
    if issue == "verified":
        assert checked["state"] == "ok" and checked["verified_rank_replays"] == 1
        assert len(stored) == 6
    else:
        assert checked["state"] == "conflict" and checked["held"] == 3
        assert checked["holder_reasons"] == {issue: 3}
        assert set(stored.symbol) == {"600001.SH"}


@pytest.mark.parametrize("case", ["valid", "wrong_day", "disagree", "duplicate", "invalid", "failed"])
def test_zero_holder_count_requires_complete_company_and_session_agreement(tmp_path, case):
    from types import SimpleNamespace

    from scripts.fulla_holder_resolution import verify_holder_counts

    claim = pd.DataFrame(
        {"symbol": ["600000.SH"], "report_date": PERIOD, "pub_date": PUB, "num_shareholders": 0}
    )
    direct = pd.DataFrame(
        {"ts_code": ["600000.SH"], "end_date": "20260930", "ann_date": "20261030", "holder_num": 2400}
    )

    def pages(api, **params):
        if "ts_code" in params:
            return direct
        if case == "failed":
            raise ValueError("unavailable")
        return {
            "wrong_day": direct.assign(ann_date="20261029"),
            "disagree": direct.assign(holder_num=2401),
            "duplicate": pd.concat([direct, direct]),
            "invalid": direct.assign(holder_num=0),
        }.get(case, direct)

    fetch = SimpleNamespace(source=tmp_path / "market_data", pages=pages, start=PERIOD, end=PUB)
    result = verify_holder_counts(fetch, claim)
    assert claim.num_shareholders.item() == 0
    assert result.num_shareholders.item() == (2400 if case == "valid" else 0)
    checks = result.attrs["holder_count_checks"]
    assert checks["recovered"] == int(case == "valid")
    if case == "valid":
        evidence = pd.read_parquet(tmp_path / checks["evidence"])
        assert evidence.num_shareholders.item() == 0 and evidence.verified_holder_num.item() == 2400


def test_unreadable_holder_date_is_retained_without_attempting_repair(tmp_path):
    from types import SimpleNamespace

    from scripts.fulla_holder_resolution import verify_holder_counts

    fetch = SimpleNamespace(source=tmp_path, start=PERIOD, end=PUB)
    frame = pd.DataFrame(
        {"symbol": ["600000.SH"], "report_date": "unknown", "pub_date": PUB, "num_shareholders": 0}
    )
    result = verify_holder_counts(fetch, frame)
    assert result.attrs["holder_count_checks"]["checked"] == 0
    assert result.report_date.item() == "unknown"
