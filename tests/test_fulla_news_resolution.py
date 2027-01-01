import json
from datetime import date, datetime

import pandas as pd
import pytest

from scripts import fulla_news
from scripts.fulla_coverage import append, read
from scripts.fulla_news_resolution import reconcile_news
from scripts.fulla_news_views import news_view

DAY = date(2026, 12, 30)
SOURCE = "sina.7x24"


def sample(monkeypatch, article="1", body="【上涨】测试", day=DAY, seen="2026-12-31", symbol="sh600519"):
    stamp = datetime.combine(day, datetime.min.time()).replace(hour=10)
    row = {"ext": json.dumps({"stocks": [{"symbol": symbol}]})}
    monkeypatch.setattr(fulla_news, "_articles", lambda *_: {article: (stamp, body, row)})
    batch = fulla_news.fetch_news(pd.Timestamp(seen).date())
    batch["news_raw"]["first_seen_at"] = pd.Timestamp(seen)
    return batch


def store(root, batch):
    for name, frame in batch.items():
        assert append(root, name, frame, SOURCE)["state"] == "ok"


@pytest.mark.parametrize("fault", ["stamp", "tags", "hash", "not_later", "missing_original", None])
def test_edit_requires_old_and_new_evidence_and_retains_original(tmp_path, monkeypatch, fault):
    root = tmp_path / "market_data"
    old = sample(monkeypatch)
    if fault == "missing_original":
        old.pop("news_raw")
    store(root, old)
    batch = sample(monkeypatch, body="【下跌】更正", seen="2027-01-01")
    if fault == "stamp":
        batch["news_flash"]["pub_time"] = "09:00:00"
    elif fault == "tags":
        batch["stock_news"]["symbol"] = "600000.SH"
    elif fault == "hash":
        batch["news_raw"]["content_hash"] = "broken"
    elif fault == "not_later":
        batch["news_raw"]["first_seen_at"] = pd.Timestamp("2026-12-31")
    result = reconcile_news(root, batch)
    if fault:
        assert append(root, "news_flash", result["news_flash"], SOURCE)["state"] == "conflict"
        return
    for name in ["news_raw", "news_flash", "stock_news"]:
        assert result[name].empty
        file = result[name].attrs["news_evidence"]["sina_edits"]["file"]
        proof = pd.read_parquet(tmp_path / file)
        assert proof.content.item() == "【下跌】更正" and proof.observed_at.item() == pd.Timestamp(
            "2027-01-01"
        )
        assert read(root, name).content.item() == "【上涨】测试"
    view = news_view(root, "news_sentiment_daily", date(2027, 1, 1))
    assert view.sentiment_mean.item() == 1.0 and view.news_volume.item() == 1


@pytest.mark.parametrize("fault", ["same_id", "unwitnessed", None])
def test_reposted_body_needs_two_distinct_verified_flash_ids(tmp_path, monkeypatch, fault):
    root = tmp_path / "market_data"
    old = sample(monkeypatch)
    if fault == "unwitnessed":
        old.pop("news_flash")
    store(root, old)
    new = sample(
        monkeypatch, article="1" if fault == "same_id" else "2", day=date(2026, 12, 31), seen="2027-01-01"
    )
    result = reconcile_news(root, new)
    if fault:
        assert append(root, "news_raw", result["news_raw"], SOURCE)["state"] == "conflict"
        return
    assert result["news_raw"].empty
    assert result["news_raw"].attrs["news_evidence"]["sina_reposts"]["rows"] == 1
    assert append(root, "news_flash", result["news_flash"], SOURCE)["added"] == 1
    assert len(read(root, "news_flash")) == 2
    assert read(root, "news_raw").date.item() == DAY


def test_new_completed_day_remains_available_after_replayed_edit(tmp_path, monkeypatch):
    from scripts import fulla_supplement

    root = tmp_path / "market_data"
    store(root, sample(monkeypatch))
    observed = date(2027, 1, 1)
    end = date(2026, 12, 31)
    edit = sample(monkeypatch, body="【下跌】更正", seen="2027-01-01")
    fresh = sample(monkeypatch, article="3", day=end, body="【创新高】新稿", seen="2027-01-01")
    batch = {n: pd.concat([edit[n], fresh[n]], ignore_index=True) for n in edit}
    monkeypatch.setattr(fulla_news, "fetch_news", lambda *a, **k: batch)
    result = fulla_supplement.update(
        root,
        end,
        "weekly",
        observed,
        call=lambda *a, **k: None,
        datasets=["news_raw", "news_flash", "news_sentiment_daily"],
    )
    for name in ("news_raw", "stock_news", "news_flash"):
        assert result[name]["news_evidence"]["sina_edits"]["rows"] == 1
        assert result[name]["added"] == 1 and result[name]["state"] == "ok"
    assert result["news_sentiment_daily"]["state"] == "ok"
    scores = read(root, "news_sentiment_daily").set_index("date")
    assert scores.loc[DAY, "sentiment_mean"] == 1 and scores.loc[end, "news_volume"] == 1
