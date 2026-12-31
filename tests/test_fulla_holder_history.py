"""Whole-filing and publication gates over multiple years of paged shareholder data."""

from datetime import date, timedelta
from threading import Lock
from time import sleep
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_panels as panels
from scripts.fulla_backfill import TushareBackfillClient
from scripts.fulla_coverage import files_for, read

NAME = "top_shareholders"
FIRST = date(2023, 12, 28)
LAST = date(2024, 1, 10)


def _filing(day, symbol="000001.SZ"):
    return pd.DataFrame(
        {
            "ts_code": symbol,
            "ann_date": day,
            "end_date": "20230930",
            "holder_name": ["A", "B"],
            "hold_amount": [20.0, 10.0],
        }
    )


def _run(source, pages, first=FIRST, last=LAST, *, name=NAME, parallel=False):
    return panels.backfill_shareholder(
        source,
        SimpleNamespace(pages=pages, parallel_pages=parallel),
        first,
        last,
        name=name,
        confirmed_only=True,
    )


def test_full_history_windows_bounded_and_shared(tmp_path):
    """Exercise the requested 2015 through November 2026 range with a tiny mock page."""
    first, last = date(2015, 1, 1), date(2026, 11, 30)
    source = tmp_path / "lake" / "market_data"
    running = peak = 0
    windows = []
    lock = Lock()
    name = "top10_float_shareholders"

    def fetch(api, start_date, end_date, limit):
        nonlocal running, peak
        assert api == "top10_floatholders" and limit == 1000
        with lock:
            windows.append((pd.Timestamp(start_date).date(), pd.Timestamp(end_date).date()))
            running += 1
            peak = max(peak, running)
        sleep(0.002)
        with lock:
            running -= 1
        report = str(int(start_date[:4]) - 1) + "1231"
        return _filing(start_date).assign(end_date=report)

    result = _run(source, fetch, first, last, name=name, parallel=True)
    assert 1 < peak <= 3 and running == 0
    assert len(result["holder_years"]) == 12 and result["holder_window_count"] == len(windows)
    assert result["complete"] and not result["holder_empty_windows"] and not result["holder_held_rows"]
    cursor = first
    for start, end in sorted(windows):
        assert start == cursor and start.year == end.year and (end - start).days < 30
        cursor = end + timedelta(days=1)
    assert cursor == last + timedelta(days=1)
    assert len(files_for(source, name)) == 12
    assert len(read(source, name)) == result["added_rows"] == len(windows) * 2
    assert not list(source.parent.glob(".holder-history-*"))


def test_annual_evidence_with_late_undated_member_blocks_earlier_filing(tmp_path):
    source = tmp_path / "lake" / "market_data"

    def fetch(api, start_date, **kw):
        rows = _filing(start_date, "000002.SZ")
        if start_date.startswith("2023"):
            return pd.concat([rows, _filing(start_date)], ignore_index=True)
        return pd.concat([rows, _filing(None).iloc[:1]], ignore_index=True)

    result = _run(source, fetch)
    assert result["status"] == "ok" and not result["complete"]
    assert result["holder_reasons"] == {"undated": 3} and result["holder_held_filings"] == 2
    assert len(result["holder_review_files"]) == 2 and not (tmp_path / "disclosure_review").exists()
    assert all((source.parent / p).is_file() for p in result["holder_review_files"])
    assert set(read(source, NAME).symbol) == {"000002.SZ"}
    before = {p: p.read_bytes() for p in files_for(source, NAME)}
    replay = _run(source, fetch)
    assert replay["added_rows"] == 0 and replay["holder_review_files"] == result["holder_review_files"]
    assert before == {p: p.read_bytes() for p in files_for(source, NAME)}


def test_one_empty_window_is_not_a_full_coverage_claim(tmp_path):
    def fetch(api, start_date, **kw):
        if start_date == "20240101":
            return _filing(start_date).assign(hold_change=["--", "-"], hold_ratio=["", None])
        return pd.DataFrame()

    source = tmp_path / "market_data"
    result = _run(source, fetch, date(2024, 1, 1), date(2024, 1, 31))
    assert result["status"] == "ok" and result["added_rows"] == 2 and not result["complete"]
    assert 0 < result["holder_empty_windows"] < result["holder_window_count"]
    assert read(source, NAME)[["change", "holding_ratio"]].isna().all().all()


def test_empty_annual_source_aborts_the_other_year(tmp_path):
    source = tmp_path / "market_data"

    def fetch(api, start_date, **kw):
        return _filing(start_date) if start_date.startswith("2023") else pd.DataFrame()

    report = _run(source, fetch)
    assert report["status"] == "empty" and not report["complete"] and report["added_rows"] == 0
    assert report["holder_years"]["2024"]["source_rows"] == 0
    assert not files_for(source, NAME)


@pytest.mark.parametrize("cause", ["mixed", "ignored", "outage"])
def test_mis_scoped_or_missing_pages_do_not_publish_an_earlier_year(tmp_path, cause):
    source = tmp_path / "market_data"

    def fetch(api, start_date, **kw):
        if start_date.startswith("2023"):
            return _filing(start_date)
        if cause == "outage":
            raise RuntimeError("offline")
        if cause == "mixed":
            return pd.concat([_filing(start_date), _filing("20231231")], ignore_index=True)
        return _filing("20231231")

    with pytest.raises((RuntimeError, ValueError), match=r"offline|outside requested window"):
        _run(source, fetch)
    assert not files_for(source, NAME)


def test_legacy_conflict_in_final_year_rejects_every_staged_addition(tmp_path):
    source = tmp_path / "market_data"
    _run(source, lambda *a, **kw: _filing("20240101"), date(2024, 1, 1), LAST)
    before = {p: p.read_bytes() for p in files_for(source, NAME)}

    def fetch(api, start_date, **kw):
        return _filing(start_date).assign(hold_amount=[21.0, 10.0])

    report = _run(source, fetch)
    assert report["status"] == "conflict" and not report["added_rows"] and not report["complete"]
    assert report["holder_reasons"] == {"existing_key_conflict": 2}
    assert (tmp_path / report["holder_review_file"]).exists()
    assert before == {p: p.read_bytes() for p in files_for(source, NAME)}


def test_one_disclosure_straddling_two_real_client_pages_is_ranked_together(tmp_path):
    frame = pd.DataFrame(
        {
            "ts_code": [f"{i:06d}.SZ" for i in range(334) for _ in range(3)],
            "ann_date": "20240102",
            "end_date": "20231231",
            "holder_name": ["B", "A", "C"] * 334,
            "hold_amount": [10.0, 50.0, 5.0] * 334,
        }
    )
    offsets = []

    def top10_holders(*, limit, offset, **kwargs):
        offsets.append(offset)
        return frame.iloc[offset : offset + limit]

    client = TushareBackfillClient(pro=SimpleNamespace(top10_holders=top10_holders), min_interval_sec=0)
    result = panels.backfill_shareholder(
        tmp_path, client, date(2024, 1, 1), LAST, name=NAME, confirmed_only=True
    )
    assert result["complete"] and offsets == [0, 1000] and result["added_rows"] == 1002
    data = read(tmp_path, NAME)
    last = data.loc[data.symbol == "000333.SZ"].set_index("shareholder_name")
    assert last["rank"].to_dict() == {"A": 1, "B": 2, "C": 3}


def test_installation_failure_undoes_only_this_batches_new_links(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    link = panels.os.link
    attempts = 0

    def interrupted(src, dest):
        nonlocal attempts
        if dest.is_relative_to(source):
            attempts += 1
            if attempts == 2:
                raise OSError("interrupted")
        return link(src, dest)

    monkeypatch.setattr(panels.os, "link", interrupted)
    with pytest.raises(OSError, match="interrupted"):
        _run(source, lambda api, start_date, **kw: _filing(start_date))
    assert not files_for(source, NAME)
