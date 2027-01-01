"""A complete second publication can verify a named seat, never an omnibus account."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_seat_witness as public
from scripts.fulla_coverage import append
from scripts.fulla_event_disclosures import verify_event_disclosures
from scripts.fulla_seats import NAME

DAY = date(2026, 12, 28)
CODE = "600000.SH"
BRANCH = "示例证券股份有限公司上海第一证券营业部"


def _panels():
    old = pd.DataFrame(
        {
            "date": DAY,
            "symbol": CODE,
            "broker": ["机构专用", BRANCH, "B2", "B3", "B4", "机构专用", "B6", "B7", "B8", "B9"],
            "type": ["0"] * 5 + ["1"] * 5,
            "buy_amount": 100.0,
            "sell_amount": 50.0,
            "net_amount": 50.0,
        }
    )
    fresh = pd.concat([old.assign(reason="first"), old.assign(reason="second")], ignore_index=True)
    summary = pd.DataFrame(
        {
            "date": DAY,
            "symbol": CODE,
            "reason": ["first", "second"],
            "buy_amount": 900.0,
            "sell_amount": 450.0,
            "net_amount": 450.0,
        }
    )
    return old, fresh, summary


@pytest.mark.parametrize(
    "case",
    [
        "verified",
        "disabled",
        "missing",
        "other_security",
        "other_date",
        "side",
        "seat",
        "amount",
        "different_reason",
        "summary",
        "extra_page",
        "issuer",
        "old",
        "rate_limit",
        "null_mask",
        "impossible_total",
    ],
)
def test_independent_seats_and_totals_require_complete_agreement(tmp_path, monkeypatch, case):
    old, fresh, summary = _panels()
    if case == "old":
        old.loc[1, "buy_amount"] += 0.01
    if case == "impossible_total":
        summary.loc[0, ["buy_amount", "net_amount"]] += 0.01
    if case == "null_mask":
        fresh.loc[[2, 12], ["sell_amount", "net_amount"]] = [None, 100.0]
        summary["sell_amount"] -= 50.0
        summary["net_amount"] += 50.0
    source = tmp_path / "market_data"
    folder = source / "daily" / NAME
    folder.mkdir(parents=True)
    saved = folder / "old.parquet"
    old.to_parquet(saved, index=False)
    before = saved.read_bytes()
    calls = []

    def pages(api, **kwargs):
        if api == "top_list":
            return summary.rename(
                columns={
                    "date": "trade_date",
                    "symbol": "ts_code",
                    "buy_amount": "l_buy",
                    "sell_amount": "l_sell",
                }
            )
        assert api == "top_inst"
        rows = fresh.rename(
            columns={
                "date": "trade_date",
                "symbol": "ts_code",
                "broker": "exalter",
                "type": "side",
                "buy_amount": "buy",
                "sell_amount": "sell",
                "net_amount": "net_buy",
            }
        )
        return rows.iloc[1:] if case == "issuer" else rows

    def get(url, *, params, **kwargs):
        calls.append(params["reportName"])
        assert url == public.REPORT_URL and kwargs["allow_redirects"] is False
        assert 'SECURITY_CODE="600000"' in params["filter"] and str(DAY) in params["filter"]
        if case == "rate_limit":
            return SimpleNamespace(status_code=429)
        is_summary = calls[-1] == "RPT_DAILYBILLBOARD_DETAILSNEW"
        if is_summary:
            rows = summary.rename(
                columns={
                    "buy_amount": "BILLBOARD_BUY_AMT",
                    "sell_amount": "BILLBOARD_SELL_AMT",
                    "net_amount": "BILLBOARD_NET_AMT",
                }
            )
            if case == "summary":
                rows.loc[1, ["BILLBOARD_SELL_AMT", "BILLBOARD_BUY_AMT"]] += 1
        else:
            side = "0" if calls[-1].endswith("BUY") else "1"
            if case == "side":
                side = "1" if side == "0" else "0"
            rows = fresh.loc[fresh.type == side].rename(
                columns={
                    "broker": "OPERATEDEPT_NAME",
                    "buy_amount": "BUY",
                    "sell_amount": "SELL",
                    "net_amount": "NET",
                }
            )
            if case == "seat":
                rows.loc[rows.index[-1], "OPERATEDEPT_NAME"] = "wrong"
            if case == "amount":
                rows.loc[rows.index[0], ["BUY", "NET"]] += 0.01
            if case == "null_mask":
                rows["SELL"] = rows.SELL.fillna(0)
        rows = rows.rename(columns={"reason": "EXPLANATION"}).assign(
            SECURITY_CODE="600001" if case == "other_security" else "600000",
            TRADE_DATE="2026-12-27" if case == "other_date" else str(DAY),
        )
        if case == "different_reason":
            rows["EXPLANATION"] = "third"
        if case == "missing":
            rows = rows.iloc[1:]
        result = {
            "pages": 2 if case == "extra_page" else 1,
            "count": len(rows),
            "data": rows.iloc[::-1].to_dict("records"),
        }
        return SimpleNamespace(
            status_code=200,
            headers={},
            content=b"test",
            json=lambda **kw: {"code": 0, "success": True, "result": result},
        )

    monkeypatch.setattr(public.requests, "get", get)
    monkeypatch.setattr(public.time, "sleep", lambda _: None)
    fetch = SimpleNamespace(
        source=source, start=DAY, end=DAY, pages=pages, trial_seat_witness=case != "disabled"
    )
    report = append(source, NAME, fresh, "top_inst")
    result = verify_event_disclosures(fetch, NAME, fresh, report)
    assert result["state"] == "conflict" and result["added"] == 0
    assert saved.read_bytes() == before
    if case == "verified":
        checks = result["disclosure_checks"]
        assert checks["verified_rows"] == 2 and len(calls) == 3
        assert result["existing_key_changes"] == 18
        evidence = pd.read_parquet(tmp_path / checks["evidence"])
        assert set(evidence.broker) == {BRANCH} and set(evidence.reason) == {"first", "second"}
        assert len(pd.read_parquet(tmp_path / checks["public_seats"]["files"][0])) == 20
    else:
        assert result["existing_key_changes"] == 20
    if case == "disabled":
        assert not calls
    if case == "rate_limit":
        assert len(calls) == 1 and result["disclosure_checks"]["public_seats"]["stopped"]


def test_witness_budget_and_stopped_session_make_no_further_requests(tmp_path, monkeypatch):
    _, group, summary = _panels()
    monkeypatch.setattr(public.requests, "get", lambda *a, **kw: pytest.fail("unexpected request"))
    for state in [{"requests": 46}, {"requests": 1, "stopped": True}]:
        witness = public.PublicSeats(tmp_path, {"public_seats": state})
        assert not witness.confirm(group, summary)
