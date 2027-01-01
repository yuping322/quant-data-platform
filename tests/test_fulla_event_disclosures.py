"""Second lookups may resolve a legacy projection but never select a competing identity."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_coverage import append
from scripts.fulla_event_disclosures import verify_event_disclosures
from scripts.fulla_seats import NAME

DAY = date(2026, 12, 28)
CODE = "600000.SH"


def _verify(root, name, fresh, old, pages, duplicate=False):
    source = root / "market_data"
    folder = source / "event" / name
    folder.mkdir(parents=True)
    old.to_parquet(folder / "original.parquet", index=False)
    if duplicate:
        old.to_parquet(folder / "duplicate.parquet", index=False)
    files = {path: path.read_bytes() for path in folder.glob("*.parquet")}
    report = append(source, name, fresh, "test")
    assert report["state"] == "conflict"
    fetch = SimpleNamespace(source=source, pages=pages, start=DAY, end=DAY)
    result = verify_event_disclosures(fetch, name, fresh, report)
    assert files == {path: path.read_bytes() for path in folder.glob("*.parquet")}
    return result


@pytest.mark.parametrize(
    "case",
    [
        "exact",
        "mixed",
        "dated",
        "issuer",
        "day",
        "missing",
        "amount",
        "price",
        "executed",
        "duplicate",
        "two",
        "failed",
    ],
)
def test_unexecuted_proposal_needs_two_complete_additional_witnesses(tmp_path, case):
    old = pd.DataFrame(
        {
            "symbol": [CODE],
            "announce_date": DAY,
            "status": "预案",
            "repurchase_shares": None,
            "repurchase_amount": 20000.0,
            "price_low": None,
            "price_high": 10.0,
        }
    )
    if case == "executed":
        old["status"] = "完成"
    if case == "price":
        old["price_high"] = None
    rows = old.assign(end_date=None)
    if case in ("mixed", "dated"):
        # Real batches include completed reports alongside undated proposals.
        # In the per-issuer query all end dates can be missing.
        done = old.assign(symbol="600001.SH", status="完成", repurchase_shares=2000.0)
        old = pd.DataFrame([old.iloc[0].to_dict(), done.iloc[0].to_dict()])
        rows = old.assign(end_date=[None, DAY])
    if case == "amount":
        rows["repurchase_amount"] = 30000.0
    order = []

    def pages(api, **params):
        order.append(params)
        assert api == "repurchase"
        if case == "failed":
            raise TimeoutError
        raw = pd.DataFrame(
            {
                "ts_code": [CODE],
                "ann_date": "20261228",
                "proc": "预案",
                "vol": None,
                "amount": 20000.0,
                "low_limit": None,
                "high_limit": 10.0,
                "end_date": None,
            }
        )
        if case == "day" and "ann_date" in params:
            return raw.assign(ann_date="20261227")
        if case in ("mixed", "dated") and "ann_date" in params:
            done = raw.assign(ts_code="600001.SH", proc="完成", vol=2000.0, end_date="20261228")
            return pd.DataFrame([raw.iloc[0].to_dict(), done.iloc[0].to_dict()])
        if "ts_code" in params:
            if case == "dated":
                return raw.assign(end_date="20261130")
            if case == "issuer":
                return raw.assign(high_limit=9.0)
            if case == "missing":
                return raw.drop(columns="vol")
            if case == "two":
                return pd.concat([raw, raw.assign(end_date="20261130")])
        return raw

    report = _verify(tmp_path, "repurchase", rows, old, pages, case == "duplicate")
    if case in ("exact", "mixed"):
        assert report["state"] == "ok" and report["added"] == 0
        assert report["disclosure_checks"]["verified_rows"] == 1
        assert order == [
            {"ann_date": "20261228"},
            {"ts_code": CODE, "start_date": "20261228", "end_date": "20261228"},
        ]
    else:
        assert report["state"] == "conflict" and report["existing_key_changes"] == 1


@pytest.mark.parametrize(
    "case",
    ["exact", "partial", "incomplete", "disagree", "missing", "different", "duplicate", "extra", "bad_net"],
)
def test_same_seats_under_all_independent_listing_reasons(tmp_path, case):
    seats = pd.DataFrame(
        {
            "symbol": CODE,
            "date": DAY,
            "broker": [f"B{i}" for i in range(10)],
            "type": ["0"] * 5 + ["1"] * 5,
            "buy_amount": [100.0] * 5 + [10.0] * 5,
            "sell_amount": [30.0] * 5 + [90.0] * 5,
            "net_amount": [70.0] * 5 + [-80.0] * 5,
        }
    )
    raw = pd.concat([seats.assign(reason="first"), seats.assign(reason="second")], ignore_index=True)
    if case == "different":
        raw.loc[12, ["buy_amount", "net_amount"]] = [101.0, 71.0]
    if case == "incomplete":
        raw = raw.iloc[:-1]
    if case == "bad_net":
        raw.loc[[2, 12], "net_amount"] = 70.10
    if case == "partial":
        seats.loc[5, "net_amount"] = -88.0

    def pages(api, **params):
        assert api == "top_list" and params == {"trade_date": "20261228"}
        table = pd.DataFrame(
            {
                "ts_code": CODE,
                "trade_date": "20261228",
                "reason": ["first", "second"],
                "l_buy": 550.0,
                "l_sell": 600.0,
                "net_amount": -50.0,
            }
        )
        if case == "disagree":
            table.loc[0, "l_sell"] = 590.0
        if case == "missing":
            return table.iloc[:1]
        if case == "extra":
            return pd.concat([table, table.iloc[:1].assign(reason="third")])
        return table

    report = _verify(tmp_path, NAME, raw.iloc[::-1], seats, pages, case == "duplicate")
    if case == "exact":
        assert report["state"] == "ok" and report["added"] == 0
        assert report["disclosure_checks"]["verified_rows"] == 20
        proof = pd.read_parquet(tmp_path / report["disclosure_checks"]["evidence"])
        assert set(proof.reason) == {"first", "second"}
    elif case == "partial":
        assert report["state"] == "conflict" and report["existing_key_changes"] == 2
        assert set(pd.read_parquet(tmp_path / report["review_file"]).broker) == {"B5"}
    else:
        assert report["state"] == "conflict"
        assert not report["disclosure_checks"].get("verified_rows")
        if case == "disagree":
            assert report["disclosure_checks"]["rejected_panels"] == {"summary_amounts": 1}
        if case == "different":
            assert report["disclosure_checks"]["rejected_panels"] == {"different_seats": 1}
