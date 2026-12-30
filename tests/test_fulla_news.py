import hashlib
import json
from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from qdata.contracts import DEFAULT_CONTRACTS
from scripts import fulla_news as news
from scripts.fulla_coverage import append, read

TODAY = date(2026, 1, 2)


def _row(article, stamp, body):
    return {"id": article, "create_time": stamp, "rich_text": body, "ext": "{}"}


@pytest.fixture
def feed(monkeypatch):
    tagged = _row(4, "2026-01-01 23:59:59", "【标题】测试")
    tagged["docurl"] = "https://example.com/story"
    tagged["ext"] = json.dumps(
        {
            "stocks": [
                {"symbol": key} for key in ("sh600030", "sz000001", "sh000001", "sz159999", "hk12345")
            ],
            "stocks_new": [{"symbol": key} for key in ("sh600030", "bj920001", "sh510300", "sz399001")],
        }
    )
    shared = _row(3, "2026-01-01 14:15:16", "sh600000")
    pages = [
        [_row(5, "2026-01-02 00:00:00", "today"), tagged, shared],
        [dict(shared), _row(2, "2025-12-31 00:00:00", "sh600000"), _row(1, "2025-12-30 00:00:00", "third")],
        [
            _row(8, "2025-12-29 23:59:59", "fourth"),
            _row(7, "2025-12-28 00:00:00", "fifth"),
            _row(6, "2025-12-27 23:59:59", "older"),
        ],
    ]
    calls = []

    def get(session, url, *, params, timeout):
        page = params["page"]
        calls.append(page)
        assert url == news._URL and params["page_size"] == params["pagesize"] == 3
        assert params["zhibo_id"] == 152 and timeout
        data = {"list": pages[page - 1], "page_info": {"page": page, "totalPage": 1}}
        payload = {"result": {"status": {"code": 0}, "data": {"feed": data}}}
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: payload)

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr(news.time, "sleep", lambda n: None)
    monkeypatch.setattr(news, "_PAGE_SIZE", 3)
    monkeypatch.setattr(news, "_MAX_PAGES", 3)
    return pages, calls


def test_complete_days_and_tagged_shares_only(feed, tmp_path):
    frames = news.fetch_news(TODAY)
    assert feed[1] == [1, 2, 3]
    assert set(frames) == {"news_flash", "news_raw", "news_sources", "stock_news"}
    flashes = frames["news_flash"]
    assert flashes.source_id.tolist() == ["sina:4", "sina:3", "sina:2", "sina:1"]
    assert flashes.pub_time.tolist() == ["23:59:59", "14:15:16", "00:00:00", "00:00:00"]
    assert set(flashes.pub_date) == {date(2026, 1, 1), date(2025, 12, 31), date(2025, 12, 30)}
    links = frames["stock_news"]
    assert set(links.symbol) == {"000001.SZ", "600030.SH", "920001.BJ"}
    assert links.source_id.eq("sina:4").all()
    assert links.url.eq("https://example.com/story").all()
    raw = frames["news_raw"]
    assert len(raw) == 3
    assert raw.title.iloc[0] == "标题" and raw.title.isna().sum() == 2
    assert raw.content_hash.iloc[0] == hashlib.sha256(raw.content.iloc[0].encode()).hexdigest()
    assert raw.pub_ts.dt.date.tolist() == raw.date.tolist()
    assert raw.first_seen_at.notna().all()
    assert raw.source_id.eq(frames["news_sources"].source_id.item()).all()
    for name, frame in frames.items():
        assert not frame.duplicated(list(DEFAULT_CONTRACTS.get(name).storage_key)).any()
        assert append(tmp_path, name, frame, "sina")["added"] == len(frame)
    replay = news.fetch_news(TODAY)
    for name, frame in replay.items():
        report = append(tmp_path, name, frame, "sina")
        assert report["added"] == 0 and report["state"] == "ok"
    assert read(tmp_path, "news_raw").first_seen_at.eq(raw.first_seen_at.iloc[0]).all()


@pytest.mark.parametrize("fault", ["short", "repeat", "conflict", "stale", "missing_day", "budget", "order"])
def test_incomplete_download_never_returns_partial_results(feed, monkeypatch, fault):
    pages, _ = feed
    if fault == "short":
        pages[1].pop()
    elif fault == "repeat":
        pages[1] = pages[0]
    elif fault == "conflict":
        pages[1][0]["rich_text"] = "changed"
    elif fault == "stale":
        pages[0][0]["create_time"] = "2026-01-01 23:59:59"
    elif fault == "missing_day":
        pages[1][1]["create_time"] = "2025-12-30 23:59:59"
    elif fault == "budget":
        monkeypatch.setattr(news, "_MAX_PAGES", 1)
    elif fault == "order":
        pages[1].reverse()
    with pytest.raises(ValueError, match="Sina"):
        news.fetch_news(TODAY)


def test_transient_timeout_retries_the_same_page(feed, monkeypatch):
    original = requests.Session.get
    failures = []

    def get(session, url, **kwargs):
        page = kwargs["params"]["page"]
        if page == 2 and not failures:
            failures.append(page)
            raise requests.Timeout()
        return original(session, url, **kwargs)

    monkeypatch.setattr(requests.Session, "get", get)
    assert len(news.fetch_news(TODAY)["news_flash"]) == 4
    assert failures == [2] and feed[1] == [1, 2, 3]


@pytest.mark.parametrize(("gap", "days"), [(None, 3), (0, 3), (3, 3), (4, 4), (5, 5), (10, 5)])
def test_gap_aware_lookback(feed, tmp_path, gap, days):
    if gap is not None:
        latest = TODAY - timedelta(days=gap + 1)
        frame = pd.DataFrame([{"source_id": "sina:99", "pub_date": latest, "content": "older"}])
        append(tmp_path, "news_flash", frame, "sina")
    lookback = news.news_lookback(tmp_path, TODAY)
    assert lookback == days
    flashes = news.fetch_news(TODAY, days=lookback)["news_flash"]
    assert set(flashes.pub_date) == {TODAY - timedelta(days=i + 1) for i in range(days)}


def test_reaching_oldest_day_without_crossing_its_start_is_incomplete(feed, monkeypatch):
    monkeypatch.setattr(news, "_MAX_PAGES", 2)
    with pytest.raises(ValueError, match="depth insufficient"):
        news.fetch_news(TODAY)


def test_refresh_keeps_original_lookback_after_saving_flash_rows(feed, tmp_path):
    from scripts.fulla_supplement import NEWS, Refresh

    latest = TODAY - timedelta(days=6)
    append(
        tmp_path,
        "news_flash",
        pd.DataFrame([{"source_id": "old", "pub_date": latest, "content": "older"}]),
        "test",
    )
    calendar = pd.DataFrame([{"date": latest, "is_trading_day": True, "fetch_date": latest}])
    append(tmp_path, "trading_calendar", calendar, "test")
    feed[0][2][1]["ext"] = json.dumps({"stocks": [{"symbol": "sh600030"}]})
    refresh = Refresh(tmp_path, latest, TODAY, 3, lambda *a, **kw: pytest.fail("unexpected fallback"))
    for name in NEWS:
        frame, source = refresh.inputs(name)
        append(tmp_path, name, frame, source)
    assert news.news_lookback(tmp_path, TODAY) == 3
    view, _ = refresh.inputs("news_sentiment_daily")
    assert TODAY - timedelta(days=5) in set(view.date)
    assert feed[1] == [1, 2, 3]


def test_budget_prevents_more_network_requests(feed, monkeypatch):
    steps = iter([0, 1, 400])
    monkeypatch.setattr(news.time, "monotonic", lambda: next(steps))
    with pytest.raises(TimeoutError):
        news.fetch_news(TODAY)
    assert feed[1] == [1]


def test_repeat_publication_preserves_the_first_body_and_detects_genuine_changes(tmp_path):
    body = "same article"
    digest = hashlib.sha256(body.encode()).hexdigest()
    original = pd.DataFrame(
        {
            "content_hash": [digest],
            "source_id": "sina",
            "content": body,
            "date": "2025-12-30",
            "pub_ts": pd.Timestamp("2025-12-30 09:00"),
            "first_seen_at": pd.Timestamp("2025-12-30 09:03"),
            "url": "https://example.org/a",
        }
    )
    append(tmp_path, "news_raw", original, "sina")
    posted = original.assign(
        date="2025-12-31", pub_ts=pd.Timestamp("2025-12-31 09:00"), url="https://example.org/b"
    )
    result = append(tmp_path, "news_raw", posted, "sina")
    assert result["repeat_publications"] == 1 and result["added"] == 0 and result["state"] == "ok"
    assert read(tmp_path, "news_raw").url.item() == original.url.item()
    conflict = append(tmp_path, "news_raw", posted.assign(content="other"), "sina")
    assert conflict["state"] == "conflict" and conflict["changed_fields"]["content"] == 1
