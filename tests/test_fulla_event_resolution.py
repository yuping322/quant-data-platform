from datetime import date, timedelta

import pandas as pd
import pytest

from scripts import fulla_coverage as lake
from scripts import fulla_supplement as extra
from scripts.fulla_event_resolution import qualified_listings
from scripts.fulla_review import reconciled

DAY = date(2026, 12, 29)


def listings(api, **args):
    if api == "stock_basic":
        status = args["list_status"]
        assert "delist_date" in args["fields"]
        if status == "P":
            return pd.DataFrame()
        codes = [str(600000 + i) for i in range(4000)] if status == "L" else ["699999"]
        return pd.DataFrame(
            {
                "ts_code": [s + ".SH" for s in codes],
                "symbol": codes,
                "list_status": status,
                "name": "new",
                "industry": "one",
                "list_date": "20120101",
                "delist_date": None if status == "L" else "20250101",
            }
        )
    assert api == "fina_audit" and args["ts_code"] != "699999.SH"
    return pd.DataFrame(
        {"ts_code": [args["ts_code"]], "end_date": "20251231", "ann_date": "20260301", "audit_result": "A"}
    )


def test_retry_uses_validated_active_codes_across_windows(tmp_path):
    root = tmp_path / "market_data"
    prior = pd.DataFrame({"symbol": ["600000"], "name": "old", "fetch_date": DAY})
    lake.append(root, "stock_info", prior, "stock_basic")
    windows = {"stock_info": str(DAY - timedelta(days=20)), "audit_opinion": str(DAY - timedelta(days=5))}
    for _ in range(2):
        result = extra.update(root, DAY, "daily", DAY, listings, retry_windows=windows, retry_only=True)
        assert result["stock_info"]["changed_fields"] == {"name": 1}
        assert result["audit_opinion"]["state"] == "ok"
        assert result["audit_opinion"]["sample"]["eligible"] == 4000
        directory = lake.read(root, "stock_info")
        assert len(directory) == 4001 and not directory.symbol.eq("600000.SH").any()
        assert directory.symbol.str.endswith(".SH").sum() == 4000
        assert len(lake.read(root, "audit_opinion")) == 40


@pytest.mark.parametrize("issue", ["symbol", "list_status", "duplicate"])
def test_ignored_or_mismatched_listings_block_audit(tmp_path, issue):
    def invalid(api, **args):
        frame = listings(api, **args)
        if args["list_status"] == "D":
            if issue == "duplicate":
                return frame.assign(symbol="600000", ts_code="600000.SH")
            frame[issue] = "wrong"
        return frame

    result = extra.update(tmp_path, DAY, "weekly", DAY, invalid, datasets=["audit_opinion"])
    assert result["audit_opinion"]["state"] == "blocked"
    assert not lake.files_for(tmp_path, "stock_info")


def test_alias_requires_unique_exchange_and_payload():
    data = pd.DataFrame({"symbol": ["600000"], "name": "A", "fetch_date": DAY})
    codes = data.assign(symbol="600000.SH")
    ambiguous = pd.concat([codes, data.assign(symbol="600000.SZ")])
    assert reconciled("stock_info", data, codes)
    assert not reconciled("stock_info", codes, data)
    assert not reconciled("stock_info", data.assign(name="B"), codes)
    assert not reconciled("stock_info", data, ambiguous)
    assert not reconciled("stock_info", data, pd.concat([data, codes]))
    with pytest.raises(ValueError, match="ambiguous"):
        qualified_listings(data, ambiguous)


@pytest.mark.parametrize(
    ("name", "fields", "metric"),
    [
        ("analyst_report", {"title": "A", "broker": "B", "pub_date": DAY}, "rating"),
        (
            "repurchase",
            {"announce_date": DAY, "status": "done", "repurchase_shares": 10},
            "repurchase_amount",
        ),
    ],
)
def test_sparse_duplicates_need_a_real_complete_row(tmp_path, name, fields, metric):
    frame = pd.DataFrame({"symbol": ["A", "A"], **fields, metric: [None, "20"]})
    for i in range(2):
        result = lake.append(tmp_path, name, frame.iloc[::-1] if i else frame, "test")
        assert result == {"state": "ok", "held": 0, "added": 1 - i}
        assert lake.read(tmp_path, name)[metric].notna().all()
    changed = frame.assign(**{metric: ["10", "20"]})
    assert lake.append(tmp_path, name, changed, "test")["state"] == "conflict"
    assert lake.append(tmp_path / "new", name, changed, "test")["held"] == 2


def test_dont_synthesize_a_report_from_complementary_claims(tmp_path):
    frame = pd.DataFrame(
        {
            "symbol": "A",
            "title": "T",
            "broker": "B",
            "pub_date": DAY,
            "rating": ["up", None],
            "url": [None, "URL"],
        }
    )
    assert lake.append(tmp_path, "analyst_report", frame, "test")["held"] == 2


@pytest.mark.parametrize(
    ("name", "fields", "legacy_missing", "metric"),
    [
        (
            "dragon_tiger_detail",
            {
                "date": DAY,
                "broker": "B",
                "type": "buy",
                "reason": "R",
                "buy_amount": 10,
                "sell_amount": 1,
                "net_amount": 9,
            },
            "reason",
            "net_amount",
        ),
        (
            "repurchase",
            {
                "announce_date": DAY,
                "status": "done",
                "end_date": DAY,
                "repurchase_amount": 123,
                "repurchase_shares": 12,
            },
            "end_date",
            "repurchase_shares",
        ),
        (
            "shareholder_changes",
            {
                "announce_date": DAY,
                "shareholder": "A",
                "change_shares": -3,
                "after_shares": 121,
                "direction": "DE",
            },
            "direction",
            "change_shares",
        ),
    ],
)
def test_legacy_replay_requires_unique_exact_evidence(tmp_path, name, fields, legacy_missing, metric):
    root = tmp_path / "market_data"
    folder = root / "event" / name
    folder.mkdir(parents=True)
    path = folder / "old.parquet"
    fresh = pd.DataFrame({"symbol": ["600000.SH"], **fields})
    old = fresh.drop(columns=legacy_missing)
    old.to_parquet(path)
    original = path.read_bytes()
    replay = lake.append(root, name, fresh, "test")
    assert replay["state"] == "ok" and replay["added"] == 0 and replay["verified_legacy_replays"] == 1
    assert pd.read_parquet(tmp_path / replay["verified_replay_file"])[legacy_missing].notna().all()
    assert path.read_bytes() == original and lake.files_for(root, name) == [path]
    for bad in (fresh.assign(**{metric: 55}), fresh.drop(columns=metric)):
        assert lake.append(root, name, bad, "test")["state"] == "conflict"
    fresh.to_parquet(folder / "other.parquet")
    assert lake.append(root, name, fresh, "test")["state"] == "conflict"
    old.to_parquet(folder / "other.parquet")
    assert lake.append(root, name, fresh, "test")["state"] == "conflict"


def test_buyback_same_volume_and_amount_cannot_choose_between_two_periods(tmp_path):
    folder = tmp_path / "event" / "repurchase"
    folder.mkdir(parents=True)
    old = pd.DataFrame(
        {
            "symbol": ["600000.SH"],
            "announce_date": DAY,
            "status": "done",
            "repurchase_shares": 10,
            "repurchase_amount": 20,
        }
    )
    old.to_parquet(folder / "old.parquet")
    frame = pd.concat([old.assign(end_date=DAY), old.assign(end_date=DAY - timedelta(days=1))])
    result = lake.append(tmp_path, "repurchase", frame, "test")
    assert result["changed_fields"] == {"legacy_identity": 2}
    assert result["added"] == 0


@pytest.mark.parametrize(
    ("name", "keys", "values"),
    [
        ("repurchase", {"announce_date": DAY, "status": "done"}, {"repurchase_amount": [10, 20]}),
        ("analyst_report", {"broker": "B", "title": "one", "pub_date": DAY}, {"rating": ["up", "down"]}),
    ],
)
def test_archived_null_does_not_hide_new_contradictions(tmp_path, name, keys, values):
    root = tmp_path / "market_data"
    old = pd.DataFrame({"symbol": ["A"], **keys})
    lake.append(root, name, old, "test")
    new = pd.DataFrame({"symbol": "A", **keys, **values})
    report = lake.append(root, name, new, "test")
    assert report["state"] == "conflict" and report["added"] == 0 and report["held"] == 2
    assert len(pd.read_parquet(tmp_path / report["ambiguous_review_file"])) == 2
    assert len(lake.read(root, name)) == 1
