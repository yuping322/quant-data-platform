import io
import json
from datetime import date, timedelta

import pandas as pd
import pytest
import requests

from scripts import fulla_official_indices as official
from scripts.fulla_coverage import files_for, read

CSI = "000016.SH"
CNI = "399303.SZ"
DAY = date(2026, 12, 31)
EARLIER = date(2026, 11, 30)


def archive(source, name, frame):
    folder = source / ("meta" if name in ("stock_info", "trading_calendar") else "daily") / name
    folder.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(folder / "original.parquet", index=False)


@pytest.fixture
def root(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    monkeypatch.setattr(official, "SIZES", {CSI: 2, CNI: 2})
    archive(source, "trading_calendar", pd.DataFrame({"date": [DAY, EARLIER], "is_trading_day": True}))
    archive(source, "stock_daily", pd.DataFrame({"date": [DAY, EARLIER], "symbol": "600001.SH"}))
    archive(source, "stock_info", pd.DataFrame({"fetch_date": [DAY, EARLIER], "symbol": "000001.SZ"}))
    return source


def sheet(code, table, day=DAY, *, bare="600001"):
    if code == CSI:
        name = f"000016{'cons' if table == official.MEMBERS else 'closeweight'}.xls"
        data = pd.DataFrame(
            {
                "日期Date": day.strftime("%Y%m%d"),
                "指数代码 Index Code": code[:6],
                "指数名称 Index Name": "上证50",
                "成份券代码Constituent Code": [bare, "600002"],
                "成份券名称Constituent Name": ["A", "B"],
                "交易所Exchange": "上海证券交易所",
            }
        )
        if table == official.WEIGHTS:
            data["权重(%)weight"] = [59.0, 41.0]
    else:
        name = "399303_cons" + (f"_{day}" if table == official.MEMBERS else "")
        data = pd.DataFrame(
            {
                "日期": str(day),
                "样本代码": [bare, "000001"],
                "样本简称": ["A", "B"],
                "权重\uff08%\uff09": [0.1, "--"] if table == official.MEMBERS else [40.0, 60.0],
            }
        )
    return name, data


def file(name, data):
    buffer = io.BytesIO()
    with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
        data.to_excel(writer, sheet_name=name, index=False)
    return buffer.getvalue()


def feed(weights_day=EARLIER):
    return {
        official._url(code, table): file(
            *sheet(code, table, DAY if table == official.MEMBERS else weights_day)
        )
        for code in (CSI, CNI)
        for table in official.TABLES
    }


def test_real_workbook_layout_read_only_repeat_and_independent_dates(root):
    files = feed()
    before = set(root.rglob("*.parquet"))
    preview = official.run(root, EARLIER, DAY, fetch=files.__getitem__, apply=False)
    assert all(info["observed_rows"] == 4 and info["added_rows"] == 0 for info in preview)
    assert set(root.rglob("*.parquet")) == before
    members, weights = official.run(root, EARLIER, DAY, fetch=files.__getitem__)
    assert members["added_rows"] == weights["added_rows"] == 4
    assert members["benchmark_lag"] == [] and weights["benchmark_lag"] == [CSI, CNI]
    assert members["benchmarks"][CSI]["index_name"] == "上证50"
    assert len(weights["benchmarks"][CNI]["sha256"]) == 64
    assert weights["benchmarks"][CNI]["weight_total_pct"] == 100.0
    assert set(read(root, official.MEMBERS).date) == {DAY}
    assert set(read(root, official.WEIGHTS).date) == {EARLIER}
    assert "weight" not in read(root, official.MEMBERS)
    assert set(read(root, official.WEIGHTS).symbol) == {"600001.SH", "600002.SH", "000001.SZ"}
    replay = official.run(root, EARLIER, DAY, fetch=files.__getitem__)
    assert all(info["added_rows"] == 0 and info["rows_after"] == 4 for info in replay)
    assert all(i["state"] == "published" for info in replay for i in info["benchmarks"].values())
    json.dumps(replay, allow_nan=False)


def test_publication_cutoff_and_market_reference_are_both_required(root):
    files = feed()
    members, weights = official.run(root, EARLIER, DAY - timedelta(days=1), fetch=files.__getitem__)
    assert members["benchmark_gaps"] == dict.fromkeys((CSI, CNI), "after_cutoff")
    assert weights["added_rows"] == 4
    assert not files_for(root, official.MEMBERS)
    archive(root, "stock_daily", pd.DataFrame({"date": [EARLIER], "symbol": "600001.SH"}))
    members, weights = official.run(root, DAY, DAY, fetch=files.__getitem__)
    assert members["benchmark_gaps"] == dict.fromkeys((CSI, CNI), "unconfirmed_session")
    assert weights["benchmark_gaps"] == dict.fromkeys((CSI, CNI), "before_window")


@pytest.mark.parametrize("error", ["market", "timeout", "wrong_book", "truncated", "invalid_weight"])
def test_one_unconfirmed_index_cannot_block_valid_sibling(root, error):
    files = feed()
    if error == "market":
        archive(
            root, "stock_info", pd.DataFrame({"fetch_date": [DAY, DAY], "symbol": ["000001.SH", "000001.SZ"]})
        )
    elif error == "wrong_book":
        files[official._url(CNI, official.MEMBERS)] = files[official._url(CSI, official.MEMBERS)]
    elif error == "truncated":
        name, df = sheet(CNI, official.MEMBERS)
        files[official._url(CNI, official.MEMBERS)] = file(name, df.iloc[:1])
    elif error == "invalid_weight":
        name, df = sheet(CNI, official.WEIGHTS, EARLIER)
        df["权重\uff08%\uff09"] = [10, "--"]
        files[official._url(CNI, official.WEIGHTS)] = file(name, df)

    def fetch(url):
        if error == "timeout" and url == official._url(CNI, official.MEMBERS):
            raise requests.Timeout("private response")
        return files[url]

    results = official.run(root, EARLIER, DAY, fetch=fetch)
    affected = results[1 if error == "invalid_weight" else 0]
    assert affected["accepted_benchmarks"] == [CSI]
    assert affected["added_rows"] == 2 and CNI in affected["benchmark_gaps"]
    assert "private response" not in str(results)


@pytest.mark.parametrize(
    "issue", ["sheet", "date", "index", "exchange", "name", "duplicate", "negative", "total", "null"]
)
def test_untrustworthy_official_file_rejected_in_full(root, issue):
    sheet_name, raw = sheet(CSI, official.WEIGHTS)
    if issue == "sheet":
        sheet_name = "000300closeweight.xls"
    elif issue == "date":
        raw.loc[0, "日期Date"] = "20261130"
    elif issue == "index":
        raw.loc[0, "指数代码 Index Code"] = "000300"
    elif issue == "exchange":
        raw.loc[0, "交易所Exchange"] = "深圳证券交易所"
    elif issue == "name":
        raw.loc[0, "成份券名称Constituent Name"] = "--"
    elif issue == "duplicate":
        raw.loc[0, "成份券代码Constituent Code"] = "600002"
    else:
        raw["权重(%)weight"] = {"negative": [-1, 101], "total": [10, 20], "null": [None, 100]}[issue]
    with pytest.raises(ValueError):
        official._parse(CSI, official.WEIGHTS, sheet_name, raw)


def test_same_day_official_products_cannot_disagree(root):
    files = feed(DAY)
    files[official._url(CSI, official.WEIGHTS)] = file(*sheet(CSI, official.WEIGHTS, bare="600003"))
    results = official.run(root, EARLIER, DAY, codes=[CSI], fetch=files.__getitem__)
    for info in results:
        assert info["benchmark_gaps"] == {CSI: "source_membership_conflict"}
        assert info["added_rows"] == 0
        assert (root.parent / info["benchmarks"][CSI]["review_file"]).exists()


@pytest.mark.parametrize("conflict", ["membership", "weight"])
def test_same_day_archive_never_overwritten_or_unioned(root, conflict):
    files = feed(DAY)
    old = pd.DataFrame(
        {"index_code": CSI, "symbol": ["600001.SH", "600002.SH"], "date": DAY, "weight": [50.0, 50.0]}
    )
    if conflict == "membership":
        old.loc[0, "symbol"] = "600003.SH"
    archive(root, official.WEIGHTS, old)
    path = files_for(root, official.WEIGHTS)[0]
    before = path.read_bytes()
    members, weights = official.run(root, EARLIER, DAY, codes=[CSI], fetch=files.__getitem__)
    assert weights["benchmark_gaps"] == {CSI: conflict + "_conflict"}
    assert weights["added_rows"] == 0
    assert members["added_rows"] == (0 if conflict == "membership" else 2)
    assert path.read_bytes() == before
    assert (root.parent / weights["benchmarks"][CSI]["review_file"]).exists()


@pytest.mark.parametrize("ready", [False, True])
def test_routine_provenance_only_records_actual_additions(root, monkeypatch, ready):
    files = feed(DAY if ready else EARLIER)
    monkeypatch.setattr(official, "_download", files.__getitem__)
    primary = {c: {"required_months": ["2026-12"], "state": "lagging"} for c in official.SIZES}

    def supplement():
        return {
            key: {"benchmarks": primary, "benchmark_lag": list(primary), "state": "cached", "added": 0}
            for key in official.TABLES
        }

    updates = supplement()
    reports = official.refresh_lagging(root, DAY, updates)
    assert updates[official.MEMBERS]["added"] == 4
    assert updates[official.MEMBERS]["benchmark_lag"] == []
    weights = updates[official.WEIGHTS]
    assert weights["added"] == (4 if ready else 0)
    assert weights["benchmark_lag"] == ([] if ready else [CSI, CNI])
    assert weights["benchmarks"][CSI]["state"] == "lagging"
    assert reports[1]["complete"] is ready
    state = {"historical_scopes": {"other": {"preserved": True}}}
    official.record(state, reports, "first")
    official.record(state, official.refresh_lagging(root, DAY, supplement()), "second")
    scope = state["historical_scopes"]["official_indices"]
    assert scope[official.MEMBERS][str(DAY)][CSI]["snapshot"] == "first"
    assert (official.WEIGHTS in scope) is ready
    assert state["historical_scopes"]["other"]["preserved"]
    assert official.refresh_lagging(root, DAY, {}) == []
    json.dumps(state, allow_nan=False)


def test_suspended_member_uses_its_dated_halt_and_requires_market_session(root):
    from scripts.fulla_status import classify, describe

    files = feed()
    archive(root, "stock_info", pd.DataFrame({"fetch_date": [EARLIER], "symbol": ["000001.SZ"]}))
    reports = official.run(root, DAY, DAY, codes=[CNI], fetch=files.__getitem__, apply=False)
    assert reports[0]["benchmark_gaps"] == {CNI: "unverified_market"}
    archive(
        root, "stock_suspend", pd.DataFrame({"date": [DAY], "symbol": ["000001.SZ"], "suspend_type": ["S"]})
    )
    reports = official.run(root, DAY, DAY, codes=[CNI], fetch=files.__getitem__)
    assert reports[0]["added_rows"] == 2 and reports[1]["added_rows"] == 0
    coverage = {official.WEIGHTS: {"state": "cached", "rows": 2, "benchmark_lag": [CNI]}}
    health = classify(coverage)
    assert health["review"] == [official.WEIGHTS] and health["retry"] == []
    assert CNI in describe({"coverage": coverage, "daily": {"through": str(DAY)}, "snapshot": "example"})
