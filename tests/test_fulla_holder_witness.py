"""Public shareholder witnesses cannot supply a guessed date, name or rank."""

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_holder_witness as proof
from scripts.fulla_coverage import append
from scripts.fulla_holder_resolution import prepare_holder_batch

PUB = date(2026, 12, 28)
PERIOD = date(2026, 12, 20)
CODE = "600000.SH"


def _response(frame):
    return {
        "success": True,
        "code": 0,
        "result": {"pages": 1, "count": len(frame), "data": frame.to_dict("records")},
    }


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "missing",
        "partial",
        "wrong_day",
        "rank",
        "shares",
        "change",
        "issuer",
        "archived",
        "offline",
        "order",
    ],
)
def test_only_a_matching_issuer_and_public_complete_ranked_filing_can_break_ties(tmp_path, monkeypatch, case):
    source = tmp_path / "market_data"
    fresh = pd.DataFrame(
        {
            "symbol": CODE,
            "pub_date": PUB,
            "report_date": PERIOD,
            "shareholder_name": ["A", "B", "C"],
            "holding_shares": [1100.0, 500.0, 500.0],
            "rank": [1, 2, 2],
            "change": [10.0, 25.0, 50.0],
        }
    )
    if case == "archived":
        append(source, "top_shareholders", fresh.assign(rank=[1, 2, 3], change=30.0), "archive")

    def pages(api, **params):
        assert api == "top10_holders" and params == {"ts_code": CODE, "period": "20261220"}
        frame = pd.DataFrame(
            {
                "ts_code": CODE,
                "ann_date": "20261228",
                "end_date": "20261220",
                "holder_name": ["A", "B", "C"],
                "hold_amount": [1100.0, 500.0, 500.0],
                "hold_change": [10.0, 25.0, 50.0],
            }
        )
        return frame if case != "issuer" else frame.iloc[1:]

    def get(session, url, params, deadline):
        assert params["reportName"] == "RPT_DMSK_HOLDERS"
        assert "600000" in params["filter"] and "2026-12-20" in params["filter"]
        frame = pd.DataFrame(
            {
                "SECURITY_CODE": "600000",
                "END_DATE": "2026-12-20",
                "NOTICE_DATE": "2026-12-28",
                "HOLDER_NAME": ["A", "B", "C"],
                "HOLD_NUM": [1100.0, 500.0, 500.0],
                "RANK": [1, 3, 2],
                "HOLD_NUM_CHANGE": [10.0, 25.0, 50.0],
            }
        )
        if case == "missing":
            frame = frame.iloc[:2]
        if case == "partial":
            return {"success": True, "code": 0, "result": {**_response(frame)["result"], "pages": 2}}
        if case == "offline":
            raise TimeoutError()
        if case == "wrong_day":
            frame["NOTICE_DATE"] = "2026-12-26"
        if case == "rank":
            frame["RANK"] = [1, 2, 2]
        if case == "order":
            frame["RANK"] = [2, 1, 3]
        if case == "shares":
            frame.loc[2, "HOLD_NUM"] = 501.0
        if case == "change":
            frame.loc[1, "HOLD_NUM_CHANGE"] = 12.0
        return _response(frame.iloc[::-1])

    monkeypatch.setattr(proof, "_request", get)
    fetch = SimpleNamespace(source=source, pages=pages, start=PERIOD, end=PUB)
    result, checks = prepare_holder_batch(source, "top_shareholders", fresh, fetch=fetch)
    if case == "valid":
        assert result["rank"].tolist() == [1, 3, 2]
        assert checks["public_holder_checks"]["verified"] == 1
        evidence = pd.read_parquet(tmp_path / checks["public_holder_checks"]["evidence"])
        assert evidence["rank"].tolist() == [1, 2, 2] and evidence.verified_rank.tolist() == [1, 3, 2]
    else:
        assert result.empty and checks["holder_held_rows"] == 3
        if case in {"rank", "order", "shares", "change", "issuer"}:
            reason = {
                "rank": "public_ranks",
                "order": "public_ranks",
                "shares": "public_holdings",
                "change": "public_change",
                "issuer": "issuer_payload",
            }[case]
            assert checks["public_holder_checks"]["rejected_filings"] == {reason: 1}


@pytest.mark.parametrize("case", ["valid", "issuer", "latest", "stale", "invalid", "archive", "early"])
def test_count_requires_both_public_views_and_an_undisputed_absence(tmp_path, monkeypatch, case):
    source = tmp_path / "market_data"
    fresh = pd.DataFrame({"symbol": [CODE], "pub_date": PUB, "report_date": PERIOD, "num_shareholders": 0.0})
    if case == "archive":
        append(source, "shareholder", fresh.assign(num_shareholders=503.0), "archive")
    if case == "early":
        fresh["pub_date"] = date(2026, 12, 19)

    def pages(api, **params):
        assert api == "stk_holdernumber"
        count = 503 if case == "issuer" and "ts_code" in params else 0
        return pd.DataFrame(
            {"ts_code": [CODE], "ann_date": "20261228", "end_date": "20261220", "holder_num": count}
        )

    def get(session, url, params, deadline):
        count = 502 if case == "latest" and params["reportName"] == "RPT_HOLDERNUMLATEST" else 501
        return _response(
            pd.DataFrame(
                {
                    "SECURITY_CODE": ["600000"],
                    "END_DATE": "2026-12-20",
                    "HOLD_NOTICE_DATE": "2026-12-27" if case == "stale" else "2026-12-28",
                    "HOLDER_NUM": count,
                    "PRE_HOLDER_NUM": 500,
                    "HOLDER_NUM_CHANGE": 5 if case == "invalid" else count - 500,
                }
            )
        )

    monkeypatch.setattr(proof, "_request", get)
    fetch = SimpleNamespace(source=source, pages=pages, start=PERIOD, end=PUB)
    result, checks = prepare_holder_batch(source, "shareholder", fresh, fetch=fetch)
    if case == "valid":
        assert result.num_shareholders.item() == 501
        assert checks["public_holder_checks"]["verified"] == 1
    else:
        assert result.empty and checks["holder_held_rows"] == 1


@pytest.mark.parametrize("case", ["tie", "incomplete", "wrong_rank", "change"])
def test_confirmed_public_ties_preserve_names_without_occupying_a_unique_rank(tmp_path, monkeypatch, case):
    source = tmp_path / "market_data"
    amounts = [2000, 1900, 1800, 1700, 1600, 1500, 1400, 1300, 1200, 1200, 1200]
    names = [f"owner {i}" for i in range(len(amounts))]
    ranks = [1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9]
    fresh = pd.DataFrame(
        {
            "symbol": CODE,
            "report_date": PERIOD,
            "pub_date": PUB,
            "rank": ranks,
            "shareholder_name": names,
            "holding_shares": amounts,
            "change": 1.0,
        }
    )

    def pages(api, **params):
        return pd.DataFrame(
            {
                "ts_code": CODE,
                "ann_date": "20261228",
                "end_date": "20261220",
                "holder_name": names,
                "hold_amount": amounts,
                "hold_change": 1.0,
            }
        )

    def get(session, url, params, deadline):
        rows = pd.DataFrame(
            {
                "SECURITY_CODE": "600000",
                "END_DATE": "2026-12-20",
                "NOTICE_DATE": "2026-12-28",
                "HOLDER_NAME": names,
                "HOLD_NUM": amounts,
                "RANK": ranks,
                "HOLD_NUM_CHANGE": 1.0,
            }
        )
        if case == "wrong_rank":
            rows.loc[9, "RANK"] = 8
        if case == "change":
            rows.loc[9, "HOLD_NUM_CHANGE"] = 20
        if case == "incomplete":
            rows = rows.iloc[:10]
        return _response(rows.iloc[::-1])

    monkeypatch.setattr(proof, "_request", get)
    fetch = SimpleNamespace(source=source, pages=pages, start=PERIOD, end=PUB)
    result, checks = prepare_holder_batch(source, "top_shareholders", fresh, fetch=fetch)
    assert result.empty and checks["holder_held_rows"] == 11
    receipt = checks["public_holder_checks"].get("named_ties")
    if case != "tie":
        assert receipt is None
        return
    stamp = pd.Timestamp(receipt["observed_at"])
    assert proof.read_confirmed_ties(source, receipt, as_of=stamp - pd.Timedelta(1, "s")).empty
    saved = proof.read_confirmed_ties(source, receipt, as_of=stamp)
    assert saved.shareholder_name.tolist() == names and saved["rank"].tolist() == ranks
    with pytest.raises(ValueError, match="digest"):
        proof.read_confirmed_ties(source, {**receipt, "sha256": "f" * 64}, as_of=stamp)
    with pytest.raises(ValueError, match="evidence"):
        proof.read_confirmed_ties(source, {**receipt, "rows": 10}, as_of=stamp)
