from datetime import date, timedelta

import pandas as pd
import pytest

from scripts import fulla_coverage as cov
from scripts import fulla_supplement as extra

END = date(2026, 12, 29)
NOW = END + timedelta(days=1)


@pytest.mark.parametrize("offset", [-1, -121, 1])
def test_financial_freshness_uses_latest_visible_disclosure(tmp_path, offset):
    parent = "financial_balance"
    folder = tmp_path / "quarterly" / parent
    folder.mkdir(parents=True)
    pd.DataFrame({
        "symbol": ["a", "b"], "report_date": date(2025, 12, 31),
        "pub_date": [END + timedelta(days=offset), NOW], "report_type": "1",
        "total_assets": [123, 999], "goodwill": [4, 99],
    }).to_parquet(folder / "2025.parquet")
    result = extra.update(tmp_path, END, "weekly", NOW, datasets=["goodwill", "balance_detailed"])
    assert cov.max_day(tmp_path, parent, "pub_date") == NOW
    for view in ("balance_detailed", "goodwill"):
        if offset == -1:
            assert result[view]["state"] == "ok"
            assert cov.read(tmp_path, view).symbol.tolist() == ["a"]
        else:
            assert result[view]["state"] == "blocked"
    feed = {"through": str(END)}
    report = cov.coverage(tmp_path, feed, {}, {}, {parent: 2})
    assert report[parent]["freshness"] == {-1: "within_limit", -121: "stale", 1: "unknown"}[offset]


@pytest.mark.parametrize(("change", "state"), [("name", "ok"), ("list_date", "blocked")])
def test_audit_only_tolerates_cosmetic_stock_conflicts(tmp_path, change, state):
    prior = pd.DataFrame({
        "symbol": ["600000"], "fetch_date": NOW, "list_date": date(2000, 1, 1), "name": "old",
    })
    cov.append(tmp_path, "stock_info", prior, "test")

    def call(api, **params):
        if api == "stock_basic":
            if params["list_status"] != "L":
                return pd.DataFrame()
            return pd.DataFrame({
                "ts_code": [f"{600000+i}.SH" for i in range(4000)],
                "symbol": [str(600000+i) for i in range(4000)],
                "name": "new" if change == "name" else "old",
                "list_date": "20010101" if change == "list_date" else "20000101",
            })
        assert api == "fina_audit"
        assert params["ts_code"].endswith(".SH")
        return pd.DataFrame({
            "ts_code": [params["ts_code"]], "ann_date": ["20260420"], "end_date": ["20251231"],
            "audit_result": ["standard"],
        })

    result = extra.update(tmp_path, END, "weekly", NOW, call, datasets=["audit_opinion"])
    assert result["stock_info"]["state"] == "conflict"
    assert result["audit_opinion"]["state"] == state
    if state == "ok":
        assert result["audit_opinion"]["added"] == 40


def test_dates_of_capture_are_distinct_from_event_dates(tmp_path):
    for name, key in [("broker_recommend", "date"), ("analyst_forecast", "report_date")]:
        data = pd.DataFrame({key: [NOW, NOW + timedelta(days=1)]})
        assert extra.through_session(name, data, END, observed=NOW)[key].tolist() == [NOW]
        assert extra.through_session("stock_daily", data, END, observed=NOW).empty
    row = pd.DataFrame({"month": ["202612"], "broker": "B", "symbol": "a", "name": "X", "date": END})
    assert cov.append(tmp_path, "broker_recommend", row, "test")["added"] == 1
    replay = cov.append(tmp_path, "broker_recommend", row.assign(date=NOW), "test")
    assert replay["added"] == 0 and replay["state"] == "ok"
    assert cov.read(tmp_path, "broker_recommend").date.item() == END
    assert cov.append(tmp_path, "broker_recommend", row.assign(name="Y"), "test")["state"] == "conflict"
