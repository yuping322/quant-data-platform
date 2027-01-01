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


@pytest.mark.parametrize(
    "case",
    [
        "both_sides",
        "different",
        "different_with_overlap",
        "changed_total",
        "bad_net",
        "no_witness",
        "wrong_day",
        "wrong_stock",
        "missing",
        "repeated",
        "changed",
        "anonymous",
        "ambiguous",
        "channel",
        "unnamed",
        "different_overlap",
        "gross_summary",
        "duplicate_archive",
    ],
)
def test_named_branch_requires_each_summary_and_full_issuer_multiset(tmp_path, case):
    dual = case != "different"
    changed = case in ("different", "different_with_overlap", "changed_total", "bad_net")
    names = [f"示例证券股份有限公司上海第{i}证券营业部" for i in range(10)]
    if dual:
        names[0] = names[5] = {
            "anonymous": "机构专用",
            "ambiguous": "某某证券上海证券营业部",
            "channel": "沪股通专用",
            "unnamed": "示例证券股份有限公司营业部",
        }.get(case, names[0])
    prior = pd.DataFrame(
        {
            "symbol": CODE,
            "date": DAY,
            "broker": names,
            "type": ["0"] * 5 + ["1"] * 5,
            "buy_amount": 100.0,
            "sell_amount": 50.0,
            "net_amount": 50.0,
        }
    )
    if case == "different_overlap":
        prior.loc[5, ["buy_amount", "net_amount"]] = [101.0, 51.0]
    second = prior.assign(reason="second")
    if changed:
        second.loc[6, ["buy_amount", "net_amount"]] = [101.0, 51.0]
    if case == "bad_net":
        second.loc[6, "net_amount"] = 52.0
    fresh = pd.concat([prior.assign(reason="first"), second], ignore_index=True)
    # Include a repeated pandas index and reverse the input independently of the issuer.
    fresh.index = [0] * len(fresh)
    seen = []

    def pages(api, **params):
        seen.append((api, params))
        if api == "top_list":
            size = 9 if dual and case != "gross_summary" else 10
            return pd.DataFrame(
                {
                    "trade_date": "20261228",
                    "ts_code": CODE,
                    "reason": ["first", "second"],
                    "l_buy": [100.0 * size, 100.0 * size + int(changed)],
                    "l_sell": 50.0 * size,
                    "net_amount": [
                        50.0 * size,
                        50.0 * size + int(changed) + (0.01 if case == "changed_total" else 0.0),
                    ],
                }
            )
        if case == "no_witness":
            raise TimeoutError
        witness = fresh.rename(
            columns={
                "symbol": "ts_code",
                "date": "trade_date",
                "broker": "exalter",
                "type": "side",
                "buy_amount": "buy",
                "sell_amount": "sell",
                "net_amount": "net_buy",
            }
        ).reset_index(drop=True)
        if case == "wrong_day":
            witness.loc[4, "trade_date"] = date(2026, 12, 27)
        if case == "wrong_stock":
            witness.loc[4, "ts_code"] = "600001.SH"
        if case == "missing":
            return witness.iloc[:-1]
        if case == "repeated":
            witness.loc[4] = witness.loc[3]
        if case == "changed":
            witness.loc[4, ["buy", "net_buy"]] = [101.0, 51.0]
        return witness

    result = _verify(tmp_path, NAME, fresh.iloc[::-1], prior, pages, case == "duplicate_archive")
    checks = result["disclosure_checks"]
    assert seen[0] == ("top_list", {"trade_date": "20261228"})
    assert len(seen) <= 2
    if len(seen) == 2:
        assert seen[1] == ("top_inst", {"trade_date": "20261228", "ts_code": CODE})
    if case == "gross_summary":
        assert len(seen) == 1 and checks["verified_rows"] == 20
        assert checks["witness"] == "top_list" and not checks.get("dual_side_panels")
        assert result["state"] == "ok" and result["added"] == 0
    elif case in ("both_sides", "different", "different_with_overlap"):
        assert len(seen) == 2 and checks["issuer_requests"] == 1
        assert checks["verified_rows"] == (18 if changed else 20)
        assert checks.get("dual_side_panels", 0) == int(dual)
        assert checks.get("common_branch_panels", 0) == int(changed)
        proof = pd.read_parquet(tmp_path / checks["evidence"])
        if dual:
            overlap = proof.loc[proof.broker.eq(names[0])]
            assert len(overlap) == 4 and set(overlap.type) == {"0", "1"}
        if changed:
            assert result["state"] == "conflict" and result["existing_key_changes"] == 2
            assert set(pd.read_parquet(tmp_path / result["review_file"]).broker) == {names[6]}
        else:
            assert result["state"] == "ok" and result["added"] == 0
    else:
        assert result["state"] == "conflict" and not checks.get("verified_rows")
        if case in (
            "anonymous",
            "ambiguous",
            "channel",
            "bad_net",
            "changed_total",
            "unnamed",
            "different_overlap",
        ):
            assert len(seen) == 1


@pytest.mark.parametrize("exhausted", [{"issuer_errors": 3}, {"issuer_requests": 50}])
def test_issuer_budget_is_independent_of_the_daily_summary(exhausted):
    from scripts.fulla_event_disclosures import _confirm_issuer

    checks = {"requests": 7, **exhausted}
    fetch = SimpleNamespace(pages=lambda *a, **kw: pytest.fail("issuer budget exhausted"))
    assert not _confirm_issuer(fetch, pd.DataFrame({"symbol": [CODE], "date": [DAY]}), checks)
    assert checks == {"requests": 7, **exhausted}
