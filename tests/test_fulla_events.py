from datetime import date

import pytest
import requests

from scripts import fulla_coverage as cache
from scripts import fulla_events as events

START = date(2026, 12, 14)
END = date(2026, 12, 25)
OBSERVED = date(2026, 12, 26)


def report(*rows):
    return {"success": True, "code": 0, "result": {"count": len(rows), "pages": 1, "data": list(rows)}}


def fetch(monkeypatch, name, doc):
    monkeypatch.setattr(events, "_request", lambda *_: doc)
    return events.fetch_event(name, START, END, OBSERVED)


def test_current_year_estimate_is_not_backdated_or_filled(tmp_path, monkeypatch):
    base = {"RATING_ORG_NUM": 4, "SECURITY_CODE": "000001"}
    for i, year in enumerate([2025, 2026, 2027, 2028], 1):
        base[f"YEAR{i}"] = str(year)
        base[f"YEAR_MARK{i}"] = "A" if i == 1 else "E"
        base[f"EPS{i}"] = i / 2
    actual = dict(base, YEAR_MARK2="A", SECURITY_CODE="600000")
    missing = dict(base, EPS2=None, SECURITY_CODE="920001")
    frame, origin = fetch(monkeypatch, "analyst_forecast", report(base, actual, missing))
    assert frame.symbol.tolist() == ["000001.SZ"]
    assert frame.report_date.item() == OBSERVED and frame.eps_mean.item() == 1
    assert "num_analysts" not in frame
    assert cache.append(tmp_path, "analyst_forecast", frame, origin)["added"] == 1
    assert cache.read(tmp_path, "analyst_forecast").forecast_year.item() == OBSERVED.year
    assert cache.append(tmp_path, "analyst_forecast", frame, origin)["added"] == 0


def test_executive_changes_keep_signed_shares_and_reported_relationship(monkeypatch):
    data = {
        "SECURITY_CODE": "920001",
        "CHANGE_DATE": "2026-12-16 00:00:00",
        "PERSON_NAME": "person",
        "PERSON_DSE_RELATION": "本人",
        "CHANGE_SHARES": -500,
        "AVERAGE_PRICE": 12,
        "CHANGE_AFTER_HOLDNUM": 20,
        "CHANGE_REASON": "交易",
    }
    frame, _ = fetch(monkeypatch, "insider_trade", report(data))
    assert frame.change_shares.item() == -500 and frame.symbol.item() == "920001.BJ"
    assert frame.relation.item() == "本人" and frame.hold_shares_after.item() == 20
    with pytest.raises(ValueError, match="ignored date"):
        fetch(monkeypatch, "insider_trade", report(dict(data, CHANGE_DATE="2026-12-27")))


def test_contract_dates_and_key_conflicts(monkeypatch, tmp_path):
    contract = {
        "DIM_RDATE": "2026-12-21",
        "SIGNDATE": "2026-01-01",
        "SECURITYCODE": "600000",
        "CONTRACTNAME": "agreement",
        "CONTRACTTYPENAME": "sale",
        "COUNTERPARTY": None,
        "AMOUNTS": 1000,
        "ZSNDYYSRBL": None,
    }
    frame, src = fetch(monkeypatch, "major_contract", report(contract, dict(contract, AMOUNTS=2000)))
    assert frame.announce_date.iloc[0] == date(2026, 12, 21)
    assert frame.revenue_ratio.isna().all()
    assert cache.append(tmp_path, "major_contract", frame, src)["held"] == 2


def test_notices_preserve_symbol_title_alignment(monkeypatch):
    item = {
        "art_code": "AN123456",
        "codes": [
            {"stock_code": "A00000", "ann_type": "A,WA"},
            {"stock_code": "600000", "ann_type": "INV"},
            {"stock_code": "000001", "ann_type": "A,SZA"},
            {"stock_code": "688001", "ann_type": "A,KCB,SHA"},
        ],
        "title": "event",
        "notice_date": "2026-12-23",
        "columns": [],
    }

    def request(session, url, params, deadline):
        assert params["begin_time"] == "2026-12-23" and params["end_time"] == "2026-12-25"
        data = {"page_index": 1, "page_size": 100, "total_hits": 1, "list": [item]}
        return {"success": 1, "data": data}

    monkeypatch.setattr(events, "_request", request)
    frame, _ = events.fetch_event("stock_announcement", START, END, OBSERVED)
    assert frame.symbol.tolist() == ["000001.SZ", "688001.SH"]
    assert frame.category.isna().all() and frame.url.iloc[1].endswith("688001/AN123456.html")
    item.update(art_code="../bad")
    with pytest.raises(ValueError, match="invalid notice id"):
        events.fetch_event("stock_announcement", START, END, OBSERVED)


def test_empty_and_failure_are_distinct(monkeypatch):
    doc = {"success": False, "code": 9201, "message": "返回数据为空"}
    assert fetch(monkeypatch, "insider_trade", doc)[0].empty
    with pytest.raises(ValueError, match="report unavailable"):
        fetch(monkeypatch, "insider_trade", dict(doc, code=403))


def test_truncated_or_repeating_pages_never_publish(monkeypatch):
    doc = report({"id": 0})
    doc["result"].update(count=500)
    with pytest.raises(ValueError, match="incomplete page"):
        fetch(monkeypatch, "major_contract", doc)
    doc["result"].update(count=1000, pages=2, data=[{"id": i} for i in range(500)])
    monkeypatch.setattr(events.time, "sleep", lambda _: None)
    with pytest.raises(ValueError, match="pagination ignored"):
        fetch(monkeypatch, "major_contract", doc)


def test_transient_retry_and_budget(monkeypatch):
    monkeypatch.setattr(events.time, "sleep", lambda _: None)
    attempts = []

    def get(session, url, *, params, timeout):
        attempts.append(1)
        if len(attempts) < 2:
            raise requests.Timeout()
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"success":true}'
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    with requests.Session() as client:
        assert events._request(client, events.REPORT_URL, {}, events.time.monotonic() + 10)["success"]
        with pytest.raises(TimeoutError):
            events._request(client, events.REPORT_URL, {}, 0)
    assert len(attempts) == 2


def test_moving_notices_retry_only_unstable_dates_and_discard_old_pages(monkeypatch):
    calls = []
    deadlines = set()

    def request(session, url, params, deadline):
        first, last = params["begin_time"], params["end_time"]
        page = params["page_index"]
        calls.append((first, last, page))
        deadlines.add(deadline)
        moving = first != last or (first == END.isoformat() and calls.count((first, last, 1)) == 1)
        total = (101 if page == 1 else 102) if moving else 1
        items = [
            {
                "art_code": f"AN{i}",
                "codes": [{"stock_code": "000001", "ann_type": "A"}],
                "notice_date": first,
                "title": "stale" if moving else "verified",
            }
            for i in range(100 if moving and page == 1 else 1)
        ]
        return {
            "success": 1,
            "data": {"page_index": page, "page_size": 100, "total_hits": total, "list": items},
        }

    monkeypatch.setattr(events, "_request", request)
    monkeypatch.setattr(events.time, "sleep", lambda _: None)
    frame, _ = events.fetch_event("stock_announcement", START, END, OBSERVED)
    assert frame.title.tolist() == ["verified"] * 3
    assert len(deadlines) == 1
    assert calls.count(("2026-12-23", "2026-12-23", 1)) == 1
    assert calls.count(("2026-12-25", "2026-12-25", 1)) == 2


def test_persistent_notice_overlap_is_not_a_successful_empty_day(monkeypatch):
    attempts = []

    def request(session, url, params, deadline):
        attempts.append(1)
        item = {"art_code": "AN1", "codes": []}
        return {
            "success": 1,
            "data": {"page_index": 1, "page_size": 100, "total_hits": 2, "list": [item, item]},
        }

    monkeypatch.setattr(events, "_request", request)
    monkeypatch.setattr(events.time, "sleep", lambda _: None)
    with pytest.raises(ValueError, match="overlapping notice pages"):
        events.fetch_event("stock_announcement", START, END, OBSERVED)
    assert len(attempts) == 4


@pytest.mark.parametrize("status,retry,exc", [(429, "2", requests.HTTPError), (503, "3600", TimeoutError)])
def test_notice_does_not_issue_a_second_request_on_denial_or_long_retry(monkeypatch, status, retry, exc):
    calls = []

    def get(session, url, *, params, timeout):
        calls.append(url)
        result = requests.Response()
        result.status_code = status
        result.headers["Retry-After"] = retry
        return result

    monkeypatch.setattr(requests.Session, "get", get)
    with requests.Session() as client, pytest.raises(exc):
        events._request(client, events.NOTICE_URL, {}, events.time.monotonic() + 60)
    assert calls == [events.NOTICE_URL]
