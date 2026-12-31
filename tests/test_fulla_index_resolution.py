import json
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_backfill_sample as sample
from scripts import fulla_snapshot
from scripts import fulla_supplement as extra
from scripts.fulla_coverage import read
from scripts.fulla_index_resolution import BenchmarkError
from scripts.fulla_supplement_history import backfill_supplements

START = date(2026, 12, 1)
END = date(2026, 12, 31)
PRIOR = date(2026, 11, 30)
NAMES = ["index_weight", "index_components"]


def seed(source, *, tail=False):
    folder = source / "daily" / "index_weight"
    folder.mkdir(parents=True)
    pd.DataFrame({"index_code": ["I", "J"], "date": PRIOR, "symbol": "hidden", "weight": 100.0}).to_parquet(
        folder / "old.parquet"
    )
    meta = source / "meta"
    meta.mkdir()
    pd.DataFrame({"date": [date(2026, 12, 30), END], "is_trading_day": [True, not tail]}).to_parquet(
        meta / "trading_calendar.parquet"
    )


def rows(code, day):
    return pd.DataFrame(
        {"trade_date": [day.strftime("%Y%m%d")], "index_code": code, "con_code": "hidden", "weight": 100.0}
    )


@pytest.mark.parametrize("missing", [True, False])
def test_month_boundary_rechecks_only_stale_benchmark_and_preserves_dates(tmp_path, missing):
    seed(tmp_path)
    calls = []

    def query(api, **kwargs):
        code = kwargs["index_code"]
        calls.append((code, kwargs["start_date"], kwargs["end_date"]))
        if code == "I":
            return rows(code, date(2026, 12, 23))
        if kwargs["start_date"] != "20261201":
            return rows(code, PRIOR)
        return pd.DataFrame() if missing else rows(code, END)

    result = extra.update(tmp_path, END, "weekly", END, query, datasets=NAMES)
    index = result["index_weight"]
    assert [code for code, _, _ in calls] == ["I", "J", "J"]
    assert calls[-1] == ("J", "20261201", "20261231")
    assert index["benchmarks"]["J"]["rechecked_months"] == ["2026-12"]
    if missing:
        assert index["state"] == "ok"
        assert index["benchmark_lag"] == ["J"]
        assert "missing_codes" not in index
        assert index["benchmarks"]["J"]["last_observation"] == str(PRIOR)
        assert index["benchmarks"]["J"]["missing_months"] == ["2026-12"]
        assert result["index_components"]["state"] == "ok"
        assert result["index_components"]["benchmark_lag"] == ["J"]
        assert len(read(tmp_path, "index_weight")) == 3
        assert read(tmp_path, "index_components").groupby("index_code").date.max().to_dict() == {
            "I": date(2026, 12, 23),
            "J": PRIOR,
        }
    else:
        assert index["state"] == result["index_components"]["state"] == "ok"
        assert result["index_components"]["benchmarks"] == index["benchmarks"]
        assert read(tmp_path, "index_components").groupby("index_code").date.max().to_dict() == {
            "I": date(2026, 12, 23),
            "J": END,
        }


@pytest.mark.parametrize("tail", [False, True])
def test_calendar_confirms_last_session(tmp_path, tail):
    seed(tmp_path, tail=tail)

    def query(api, **kw):
        return rows(kw["index_code"], PRIOR) if kw["start_date"] < "20261201" else pd.DataFrame()

    result = extra.update(tmp_path, date(2026, 12, 30), "weekly", END, query, datasets=NAMES)
    expected = "2026-12" if tail else "2026-11"
    assert result["index_weight"]["benchmarks"]["I"]["required_months"] == [expected]
    assert result["index_weight"]["state"] == "ok"
    assert result["index_weight"]["benchmark_lag"] == (["I", "J"] if tail else [])


@pytest.mark.parametrize(
    "fault", ["wrong_code", "negative", "unbalanced", "duplicate", "null", "outside", "error"]
)
def test_invalid_weight_cannot_release_any_benchmark(tmp_path, fault):
    seed(tmp_path)

    def query(api, **kw):
        code = kw["index_code"]
        if code == "I":
            return rows(code, END)
        frame = rows(code, END)
        if fault == "error":
            raise RuntimeError("private source credentials")
        return {
            "wrong_code": frame.assign(index_code="C"),
            "negative": pd.concat([frame.assign(weight=-1), frame.assign(con_code="other", weight=101)]),
            "unbalanced": frame.assign(weight=90),
            "duplicate": pd.concat([frame, frame]).assign(weight=50),
            "null": frame.assign(con_code=None),
            "outside": rows(code, PRIOR),
        }[fault]

    with pytest.raises(BenchmarkError) as error:
        backfill_supplements(tmp_path, SimpleNamespace(call=query), START, END, END, NAMES)
    detail = error.value.benchmarks
    assert detail["I"]["state"] == "observed"
    assert detail["J"]["state"] == ("unavailable" if fault == "error" else "invalid")
    assert "private" not in str(detail) and "hidden" not in str(detail)
    assert len(read(tmp_path, "index_weight")) == 2


def test_sample_missing_benchmark_is_aggregated_and_never_writes_input(tmp_path):
    source = tmp_path / "market_data"
    seed(source)
    files = fulla_snapshot.inventory(source)[1]
    doc = {"snapshot_id": "fixed", "metadata": {"fulla_files": files}}
    groups = sample.plan(NAMES, START, END, files)

    def query(api, **kw):
        return rows("I", END) if kw["index_code"] == "I" else pd.DataFrame()

    report = sample.replay(tmp_path, doc, groups, START, END, END, SimpleNamespace(call=query))
    assert not report["publishable"] and "hidden" not in json.dumps(report, allow_nan=False)
    for name in NAMES:
        item = report["groups"][name]
        assert not item["complete"]
        assert item["benchmarks"]["I"]["state"] == "observed"
        missing = item["benchmarks"]["J"]
        assert missing["state"] == "missing" and missing["sessions"] == 0
        assert missing["archive_last"] == str(PRIOR) and missing["last_observation"] is None
    assert fulla_snapshot.inventory(source)[1] == files


def test_history_does_not_accept_a_missing_full_month(tmp_path):
    seed(tmp_path)

    def query(api, **kwargs):
        code = kwargs["index_code"]
        if kwargs["start_date"] == "20261101":
            return rows(code, PRIOR)
        return rows(code, END) if code == "I" else pd.DataFrame()

    with pytest.raises(BenchmarkError) as error:
        backfill_supplements(tmp_path, SimpleNamespace(call=query), date(2026, 11, 1), END, END, NAMES)
    assert error.value.benchmarks["J"]["missing_months"] == ["2026-12"]


@pytest.mark.parametrize(
    "case", ["valid", "age_limit", "expired", "incomplete", "duplicate", "future", "error"]
)
def test_empty_month_needs_a_recent_verified_snapshot(tmp_path, case):
    from datetime import timedelta

    from scripts.fulla_status import classify

    seed(tmp_path)
    target = tmp_path / "daily" / "index_weight" / "old.parquet"
    data = pd.read_parquet(target)
    if case in {"age_limit", "expired"}:
        data["date"] = END - timedelta(days=55 if case == "age_limit" else 56)
    if case == "future":
        data["date"] = END + timedelta(days=1)
    if case == "incomplete":
        data["weight"] = 95.0
    if case == "duplicate":
        data = pd.concat([data, data], ignore_index=True).assign(weight=50.0)
    data.to_parquet(target)

    def query(*args, **kwargs):
        if case == "error":
            raise RuntimeError("private credential error")
        return pd.DataFrame()

    result = extra.update(tmp_path, END, "weekly", END, query, datasets=NAMES)
    item = result["index_weight"]
    assert "credential" not in str(result)
    if case in {"valid", "age_limit"}:
        assert item["state"] == "cached" and item["source"] == "archive"
        assert item["benchmark_lag"] == ["I", "J"]
        assert result["index_components"]["state"] == "ok"
        assert set(read(tmp_path, "index_components").date) == set(data.date)
        check = classify({k: {**v, "rows": len(read(tmp_path, k))} for k, v in result.items()})
        assert check["retry"] == check["missing"] == []
    else:
        assert item["state"] == "failed"
        assert item["missing_codes"] == ["I", "J"]
        assert result["index_components"]["state"] == "blocked"


@pytest.mark.parametrize("table", NAMES)
def test_membership_change_holds_whole_batch_but_new_date_can_rebalance(tmp_path, table):
    from scripts.fulla_coverage import append

    root = tmp_path / "market_data"
    old = pd.DataFrame({"index_code": ["I"], "date": PRIOR, "symbol": "A", "weight": 100.0})
    new = old.assign(date=END, symbol="B")
    assert append(root, table, old, "test")["added"] == 1
    result = append(root, table, pd.concat([old.assign(symbol="B"), new]), "test")
    assert result["state"] == "conflict" and result["added"] == 0 and result["held"] == 2
    assert result["membership_differences"] == {
        "sessions": 1,
        "archive_only_members": 1,
        "source_only_members": 1,
        "duplicate_member_rows": 0,
    }
    assert pd.read_parquet(tmp_path / result["review_file"]).date.tolist() == [PRIOR]
    assert read(root, table).symbol.tolist() == ["A"]
    assert append(root, table, new, "test")["added"] == 1


@pytest.mark.parametrize("changed", NAMES)
def test_review_existing_sets_before_appending_either_index_table(tmp_path, changed):
    root = tmp_path / "market_data"
    seed(root)
    if changed == "index_components":
        folder = root / "snapshot" / "index_components"
        folder.mkdir(parents=True)
        pd.DataFrame({"index_code": ["I"], "date": PRIOR, "symbol": "stale"}).to_parquet(
            folder / "prior.parquet"
        )

    def query(api, **kw):
        code = kw["index_code"]
        previous = rows(code, PRIOR)
        if changed == "index_weight" and code == "I":
            previous = previous.assign(con_code="replacement")
        return pd.concat([previous, rows(code, END)], ignore_index=True)

    result = extra.update(root, END, "weekly", END, query, datasets=NAMES)
    item = result["index_weight"]["benchmarks"]["I"]
    assert item["state"] == "membership_conflict"
    assert item["membership_differences"][changed]["archive_only_members"] == 1
    assert result["index_weight"]["missing_codes"] == ["I"]
    assert result["index_components"]["state"] == "blocked"
    assert len(read(root, "index_weight")) == 2
    assert (tmp_path / item["review_file"]).exists()
