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


@pytest.mark.parametrize("case", ["exact", "extra", "missing", "changed", "duplicate"])
def test_multiple_legacy_events_need_a_complete_unique_pairing(tmp_path, case):
    folder = tmp_path / "event" / "dragon_tiger_detail"
    folder.mkdir(parents=True)
    old = pd.DataFrame(
        {
            "symbol": "600000.SH",
            "date": DAY,
            "broker": "seat",
            "type": "buy",
            "buy_amount": [101.0, 203.0],
            "sell_amount": [20.0, 30.0],
            "net_amount": [81.0, 173.0],
        }
    )
    fresh = old.assign(reason=["one", "two"]).iloc[::-1]
    if case == "extra":
        old = pd.concat([old, old.iloc[:1].assign(buy_amount=50.0)])
    if case == "missing":
        old = old.iloc[:1]
    if case == "duplicate":
        old = pd.concat([old, old.iloc[:1]])
    if case == "changed":
        old.loc[0, "net_amount"] += 1
    old.to_parquet(folder / "old.parquet", index=False)
    result = lake.append(tmp_path, "dragon_tiger_detail", fresh, "test")
    assert result["added"] == 0
    if case == "exact":
        assert result["verified_legacy_replays"] == 2 and result["state"] == "ok"
    else:
        assert result["changed_fields"] == {"legacy_identity": 2} and result["state"] == "conflict"


@pytest.mark.parametrize("case", ["matched", "duplicate", "opposite", "positions", "relation", "missing"])
def test_insider_daily_total_only_for_disjoint_executions(tmp_path, case):
    frame = pd.DataFrame(
        {
            "symbol": "600000.SH",
            "trade_date": DAY,
            "trader_name": "A",
            "relation": "本人",
            "change_shares": [-200.0, -100.0],
            "change_price": [10.0, 13.0],
            "hold_shares_after": 100.0,
            "change_type": ["竞价交易", "大宗交易"],
        }
    )
    changes = {
        "duplicate": ("change_type", "竞价交易"),
        "opposite": ("change_shares", 100.0),
        "positions": ("hold_shares_after", 200.0),
        "relation": ("relation", "受控法人"),
        "missing": ("change_price", None),
    }
    if case in changes:
        column, value = changes[case]
        frame.loc[1, column] = value
    root = tmp_path / "market_data"
    origin = "eastmoney.RPT_EXECUTIVE_HOLD_DETAILS"
    result = lake.append(root, "insider_trade", frame, origin)
    if case == "matched":
        assert result["state"] == "ok" and result["execution_rows"] == 2
        assert len(pd.read_parquet(tmp_path / result["execution_file"])) == 2
        row = lake.read(root, "insider_trade").iloc[0]
        assert row.change_price == 11 and row.change_shares == -300 and row.hold_shares_after == 100
        replay = lake.append(root, "insider_trade", frame.iloc[::-1], origin)
        assert replay["added"] == 0 and replay["state"] == "ok"
    else:
        assert result["state"] == "conflict" and result["held"] == 2


def test_announcement_category_order_is_not_a_new_classification(tmp_path):
    frame = pd.DataFrame(
        {"symbol": ["600000.SH"], "announce_date": DAY, "title": "A", "url": "one", "category": "A,B"}
    )
    assert lake.append(tmp_path, "stock_announcement", frame, "test")["added"] == 1
    for tags, state in [("B, A", "ok"), ("A,C", "conflict")]:
        result = lake.append(tmp_path, "stock_announcement", frame.assign(category=tags), "test")
        assert result["state"] == state and result["added"] == 0


def test_trial_review_measures_units_without_disclosing_records(tmp_path):
    from scripts.fulla_trial import review_counts

    source = tmp_path / "market_data"
    name = "restricted_release"
    old = pd.DataFrame(
        {"symbol": ["600000.SH"], "release_date": DAY, "release_shares": 15.0, "release_ratio": 1.0}
    )
    lake.append(source, name, old, "fixture")
    report = lake.append(source, name, old.assign(release_shares=150000.0), "fixture")
    summary = review_counts(tmp_path, source, name, report)
    assert summary["unique_pairs"] == 1 and summary["metrics"]["release_shares"]["10000"] == 1
    assert "600000.SH" not in str(summary) and report["state"] == "conflict"


def test_retired_nonstandard_listing_is_archived_and_never_used_for_active_audit(tmp_path):
    def fetch(api, **kwargs):
        rows = listings(api, **kwargs)
        if kwargs.get("list_status") == "D":
            return pd.concat([rows, rows.assign(ts_code="T00001.SH", symbol="T00001")], ignore_index=True)
        return rows

    root = tmp_path / "market_data"
    result = extra.update(root, DAY, "weekly", DAY, fetch, datasets=["audit_opinion"])
    assert result["stock_info"]["state"] == "unverified"
    evidence = result["stock_info"]["directory_exceptions"]
    assert evidence["delisted_outside_contract"] == 1
    assert pd.read_parquet(tmp_path / evidence["evidence"]).ts_code.tolist() == ["T00001.SH"]
    assert len(lake.read(root, "stock_info")) == 4001
    assert result["audit_opinion"]["state"] == "ok"
    assert result["audit_opinion"]["sample"]["eligible"] == 4000


@pytest.mark.parametrize("status,code", [("L", "T00001.SH"), ("D", None), ("D", ""), ("D", "X")])
def test_active_or_unidentified_directory_response_fails_closed(tmp_path, status, code):
    def fetch(api, **kwargs):
        rows = listings(api, **kwargs)
        return rows.assign(ts_code=code) if kwargs.get("list_status") == status else rows

    result = extra.update(tmp_path, DAY, "weekly", DAY, fetch, datasets=["audit_opinion"])
    assert result["stock_info"]["state"] == "failed" and result["audit_opinion"]["state"] == "blocked"
    assert not lake.files_for(tmp_path, "stock_info")


@pytest.mark.parametrize("case", ["ok", "date", "code", "missing", "future", "disagree", "request"])
def test_retired_exclusion_requires_exact_single_code_reply(tmp_path, case):
    def fetch(api, **kwargs):
        rows = listings(api, **kwargs)
        if kwargs.get("list_status") != "D":
            return rows
        outside = rows.assign(ts_code="T00001.SH", symbol="T00001")
        if case == "future":
            outside["delist_date"] = "20990101"
        if not kwargs.get("ts_code"):
            return pd.concat([rows, outside], ignore_index=True)
        assert kwargs["ts_code"] == "T00001.SH"
        if case == "date":
            return outside.assign(delist_date="20250102")
        if case == "code":
            return rows
        if case == "missing":
            return outside.drop(columns="list_date")
        if case == "disagree":
            return outside.assign(name="another")
        if case == "request":
            raise TimeoutError
        return outside

    root = tmp_path / "market_data"
    result = extra.update(root, DAY, "weekly", DAY, fetch, datasets=["stock_info"])["stock_info"]
    assert result["state"] == ("ok" if case == "ok" else "unverified")
    assert result["directory_exceptions"]["confirmed_retired"] == int(case == "ok")
    assert len(lake.read(root, "stock_info")) == 4001


def test_share_float_uses_shares_not_daily_basic_units(tmp_path):
    raw = pd.DataFrame(
        {
            "ts_code": ["000998.SZ", "000998.SZ"],
            "ann_date": "20181220",
            "float_date": "20211221",
            "holder_name": ["A", "B"],
            "float_share": ["25076106", "11265340"],
            "float_ratio": [1.9041, 0.8554],
        }
    )

    def run(frame):
        job = extra.Refresh(tmp_path, date(2021, 12, 21), DAY, 1, lambda *a, **k: frame)
        return job.inputs("restricted_release")[0]

    result = run(raw)
    assert result.release_shares.tolist() == [36341446]
    assert result.release_ratio.tolist() == pytest.approx([2.7595])
    assert run(raw.assign(float_ratio=[None, 0.8554])).release_ratio.isna().all()
    for value in [None, -10, 0.1, float("inf")]:
        bad = raw.assign(float_share=[value, 11265340])
        valid = raw.assign(ts_code="600000.SH")
        mixed = run(pd.concat([valid, bad], ignore_index=True))
        assert mixed.symbol.tolist() == ["600000.SH"]
        assert mixed.attrs["release_checks"]["held_rows"] == 2
    duplicate = run(pd.concat([raw, raw]))
    assert duplicate.empty and duplicate.attrs["release_checks"]["held_groups"] == 1


def test_invalid_release_preserves_the_whole_group_and_counts_conflict(tmp_path):
    def fetch(*args, **kwargs):
        return pd.DataFrame({
            "ts_code": ["000998.SZ", "000998.SZ", "600000.SH"],
            "float_date": "20261228",
            "holder_name": ["A", "B", "C"],
            "float_share": [101.25, 10, 50],
            "float_ratio": [1.0, 0.5, 0.2],
        })

    root = tmp_path / "market_data"
    result = extra.update(root, DAY, "weekly", DAY, fetch, datasets=["restricted_release"])
    info = result["restricted_release"]
    assert info["state"] == "conflict" and info["held"] == 2 and info["added"] == 1
    assert info["release_checks"]["rejected_components"]["fractional_shares"] == 1
    assert pd.read_parquet(tmp_path / info["release_checks"]["file"]).holder_name.tolist() == ["A", "B"]
    assert lake.read(root, "restricted_release").release_shares.tolist() == [50]
