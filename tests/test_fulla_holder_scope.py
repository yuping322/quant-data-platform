"""Opt-in holder backfill publishes only whole, verified announcements."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_coverage import files_for, read
from scripts.fulla_panels import backfill_shareholder

FIRST = date(2025, 12, 22)
LAST = date(2025, 12, 26)
RANKED = ("top_shareholders", "top10_float_shareholders")


def _rows(code="000001.SZ", pub="20251223", **changes):
    frame = pd.DataFrame(
        {
            "ts_code": code,
            "ann_date": pub,
            "end_date": "20250930",
            "holder_name": ["A", "B", "C"],
            "hold_amount": [60.0, 30.0, 10.0],
            "hold_ratio": [0.6, 0.3, 0.1],
        }
    )
    return frame.assign(**changes)


def _run(source, name, raw, *, confirmed=True):
    def pages(api, **params):
        if name not in RANKED or raw.empty:
            return raw.copy()
        # The announcement endpoint can return an undated holder inside a dated response.
        day = params["ann_date"]
        return raw.loc[raw.ann_date.fillna("20251223").eq(day)].copy()

    client = SimpleNamespace(pages=pages)
    return backfill_shareholder(source, client, FIRST, LAST, name=name, confirmed_only=confirmed)


@pytest.mark.parametrize("name", RANKED)
@pytest.mark.parametrize(
    ("bad", "reason"),
    [
        ({"hold_amount": [60.0, 10.0, 10.0]}, "ambiguous_key"),
        ({"holder_name": ["A", "B", "A"]}, "duplicate_holder"),
        ({"holder_name": ["A", None, "C"]}, "missing_holder"),
        ({"hold_amount": [60.0, 0.0, 10.0]}, "invalid_holding"),
        ({"hold_ratio": [0.6, float("inf"), 0.1]}, "invalid_measurement"),
        ({"end_date": "20251231"}, "before_report"),
        ({"ann_date": None}, "undated"),
        ({"rank": [1, 1, 3]}, "inconsistent_rank"),
    ],
)
def test_invalid_row_reserves_entire_filing_without_renumbering(tmp_path, name, bad, reason):
    source = tmp_path / "market_data"
    rows = pd.concat([_rows(), _rows("000002.SZ").assign(**bad)], ignore_index=True)
    report = _run(source, name, rows)
    assert report["status"] == "ok" and report["added_rows"] == 3
    assert report["scope"] == "confirmed_holder_filings" and report["complete"] is False
    assert report["holder_held_rows"] == 3 and report["holder_held_filings"] == 1
    assert report["holder_reasons"] == {reason: 3}
    saved = read(source, name)
    assert sorted(saved["rank"]) == [1, 2, 3] and set(saved.symbol) == {"000001.SZ"}
    held = pd.read_parquet(tmp_path / report["holder_review_file"])
    assert len(held) == 3 and set(held.ts_code) == {"000002.SZ"}
    replay = _run(source, name, rows.iloc[::-1])
    assert replay["added_rows"] == 0 and replay["status"] == "ok" and replay["holder_held_rows"] == 3


def test_count_partial_window_distinguishes_dates_and_same_day_contradictions(tmp_path):
    source = tmp_path / "market_data"
    frame = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "end_date": "20250930",
            "ann_date": ["20251222", "20251222", "20251223", "20251224", "20251224", None, "20251227"],
            "holder_num": [100.0, 100.0, 105.0, 108.0, 109.0, 110.0, 120.0],
        }
    )
    report = _run(source, "shareholder", frame)
    assert report["added_rows"] == 2 and report["holder_held_rows"] == 3
    assert report["holder_held_filings"] == 2 and report["holder_reasons"] == {
        "ambiguous_key": 2,
        "undated": 1,
    }
    assert sorted(read(source, "shareholder").num_shareholders) == [100.0, 105.0]
    assert len(pd.read_parquet(tmp_path / report["holder_review_file"])) == 3


def test_complete_ranked_revisions_and_exact_repeated_input(tmp_path):
    name = RANKED[0]
    source = tmp_path / "market_data"
    corrected = _rows(pub="20251226", hold_amount=[70.0, 20.0, 10.0])
    frame = pd.concat([_rows(), _rows().iloc[:1], corrected], ignore_index=True)
    result = _run(source, name, frame)
    assert result["complete"] is True and not result["holder_reasons"]
    assert result["holder_held_rows"] == result["holder_held_filings"] == 0
    assert read(source, name).groupby("pub_date")["rank"].apply(list).tolist() == [[1, 2, 3], [1, 2, 3]]


@pytest.mark.parametrize("case", ["value", "rank_set", "missing_rank", "different_holder"])
def test_existing_key_change_blocks_whole_atomic_append(tmp_path, case):
    source = tmp_path / "market_data"
    name = RANKED[0]
    original = _rows()
    assert _run(source, name, original)["added_rows"] == 3
    before = {path: path.read_bytes() for path in files_for(source, name)}
    if case == "value":
        original.loc[1, "hold_amount"] = 25.0
    elif case == "rank_set":
        original = pd.concat([original, original.iloc[:1].assign(holder_name="D", hold_amount=5.0)])
    elif case == "missing_rank":
        original = original.iloc[:2]
    else:
        original.loc[1, "holder_name"] = "new"
    frame = pd.concat([original, _rows("000002.SZ")], ignore_index=True)
    report = _run(source, name, frame)
    assert report["status"] == "conflict" and report["added_rows"] == 0 and not report["complete"]
    assert report["holder_reasons"] == {"existing_key_conflict": len(original)}
    assert len(pd.read_parquet(tmp_path / report["holder_review_file"])) == len(original)
    assert {path: path.read_bytes() for path in files_for(source, name)} == before


def test_all_bad_and_empty_ranges_are_not_successful_confirmed_scopes(tmp_path):
    source = tmp_path / "market_data"
    name = RANKED[0]
    tied = _rows(hold_amount=[60.0, 10.0, 10.0])
    report = _run(source, name, tied)
    assert report["status"] == "conflict" and report["holder_held_rows"] == 3
    assert _run(source, name, pd.DataFrame())["status"] == "empty"
    assert not files_for(source, name)
    with pytest.raises(ValueError, match="ambiguous shareholder ranks"):
        _run(source, name, _rows(holder_name=["A", "B", "A"]), confirmed=False)


@pytest.mark.parametrize("field", ["ann_date", "end_date"])
def test_missing_one_date_cannot_reorder_other_members(tmp_path, field):
    source = tmp_path / "market_data"
    partial = _rows()
    partial.loc[1, field] = None
    original = _rows("000002.SZ")
    raw = pd.concat([partial, original], ignore_index=True)
    report = _run(source, RANKED[0], raw)
    assert report["status"] == "ok" and report["holder_reasons"] == {"undated": 3}
    assert set(read(source, RANKED[0]).symbol) == {"000002.SZ"}


def test_confirmed_scope_survives_backfill_snapshot_and_manifest(tmp_path):
    import json

    from scripts.fulla_backfill import run_backfill
    from scripts.fulla_snapshot import build, verify

    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"date": [FIRST], "is_trading_day": True}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    base = build(tmp_path, source, minimum=1)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"routine": {"snapshot": base, "coverage": {}}}))
    frame = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "000002.SZ"],
            "ann_date": "20251224",
            "end_date": ["20250930", "20251231"],
            "holder_num": [100.0, 200.0],
        }
    )
    result = run_backfill(
        tmp_path,
        SimpleNamespace(pages=lambda *args, **kwargs: frame.copy()),
        tables=["shareholder"],
        start_year=2025,
        end_year=2025,
        observed=LAST,
        start_date=FIRST,
        end_date=LAST,
        confirmed_only=True,
        minimum_tables=1,
    )
    assert result["publishable"] and result["confirmed_only"]
    assert verify(tmp_path, source, minimum=1)["by_table"]["shareholder"] == 1
    scope = json.loads(manifest.read_text())["routine"]["historical_scopes"]["shareholder"][f"{FIRST}/{LAST}"]
    assert scope["scope"] == "confirmed_holder_filings" and scope["complete"] is False
    assert scope["holder_held_rows"] == scope["holder_held_filings"] == 1
    assert scope["holder_reasons"] == {"before_report": 1}


@pytest.mark.parametrize("name", RANKED)
def test_routine_uses_announcement_days_including_weekends(tmp_path, name):
    from scripts.fulla_supplement import Refresh

    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [LAST], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    calls = []

    def call(api, *, ann_date, offset, limit):
        calls.append((ann_date, offset, limit))
        return _rows(pub=ann_date) if ann_date == "20251227" else pd.DataFrame()

    refresh = Refresh(tmp_path, date(2025, 12, 28), date(2025, 12, 28), 2, call)
    result, _ = refresh.inputs(name)
    assert calls == [(day, 0, 1000) for day in ["20251226", "20251227", "20251228"]]
    assert result.pub_date.unique().tolist() == ["20251227"]
    assert result.report_date.unique().tolist() == ["20250930"]
    assert result["rank"].tolist() == [1, 2, 3]


def test_wrong_announcement_day_blocks_routine():
    from scripts.fulla_optional import optional

    refresh = SimpleNamespace(
        window={"start_date": "20251222", "end_date": "20251226"}, pages=lambda *a, **kw: _rows()
    )
    with pytest.raises(ValueError, match="ignored date"):
        optional(refresh, RANKED[0])
