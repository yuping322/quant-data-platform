"""Sentiment views use only completed days, real text and dated classifications."""

import json
from datetime import date

import pandas as pd
import pytest

from scripts.fulla_coverage import append, read
from scripts.fulla_news_views import news_view, score_sentiment

OBSERVED = date(2026, 12, 29)
DAY = date(2026, 12, 28)
PREVIOUS = date(2026, 12, 27)
A, B, C = "600030.SH", "000001.SZ", "920001.BJ"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("业绩增长", 1.0),
        ("未能盈利", -1.0),
        ("没有下跌", 1.0),
        ("没有\uff0c利润下滑", -1.0),
        ("股价略微下降", -0.7),
        ("略微上涨但亏损", -0.2121),
        ("业绩说明会", 0.0),
    ],
)
def test_v1_dictionary_and_negation_scope(text, expected):
    assert score_sentiment(text) == expected


def put(root, name, rows, columns):
    frame = pd.DataFrame(rows, columns=columns.split())
    if name == "stock_news":
        frame["url"] = "https://example.org/"
    result = append(root, name, frame, "test")
    assert result["added"] == len(rows)


def tagged(root):
    put(
        root,
        "stock_news",
        [
            (A, DAY, "sina:1", "芯片上涨", "亏损", "sina"),
            (A, DAY, "sina:2", None, "下跌", "sina"),
            (A, DAY, "sina:3", None, None, "sina"),
            (B, DAY, "sina:1", "芯片上涨", "亏损", "sina"),
            (C, PREVIOUS, "sina:4", "盈利", None, "sina"),
            ("510300.SH", DAY, "sina:5", "亏损", None, "sina"),
            (A, OBSERVED, "sina:6", "下跌", None, "sina"),
            (A, date(2026, 12, 25), "sina:7", "下跌", None, "sina"),
        ],
        "symbol pub_date source_id title content source",
    )


def test_tagged_headlines_body_fallback_and_industry_asof(tmp_path):
    tagged(tmp_path)
    stocks = news_view(tmp_path, "news_sentiment_daily", OBSERVED).set_index("symbol")
    assert set(stocks.index) == {A, B, C}
    assert stocks.at[A, "news_volume"] == 2
    assert stocks.at[A, "source_count"] == 1
    assert stocks.at[A, "positive_ratio"] == 0.5
    assert stocks.at[A, "sentiment_mean"] == 0
    assert stocks.at[B, "sentiment_mean"] == 1
    assert stocks.at[C, "date"] == PREVIOUS
    assert stocks.sentiment_zscore.isna().all()
    name = "industry_news_sentiment"
    assert news_view(tmp_path, name, OBSERVED).empty
    put(
        tmp_path,
        "industry",
        [(A, DAY, "金融"), (B, DAY, "金融"), (C, DAY, "金融"), (A, OBSERVED, "未来")],
        "symbol fetch_date industry_l1",
    )
    data = news_view(tmp_path, name, OBSERVED)
    assert len(data) == 1
    item = data.iloc[0]
    assert item.industry == "金融" and item.date == DAY
    assert item.stock_count == 2 and item.news_volume_total == 3
    assert item.coverage_ratio == 0.6667 and item.sentiment_mean == 0.5
    assert json.loads(item.top_stocks)[0]["symbol"] == B
    assert append(tmp_path, name, data, "test")["added"] == 1
    assert append(tmp_path, name, data, "test")["added"] == 0


def test_concept_counts_explicit_mentions_and_only_asof_related_symbols(tmp_path):
    tagged(tmp_path)
    put(
        tmp_path,
        "news_flash",
        [
            (DAY, "sina:1", "芯片上涨", "亏损"),
            (DAY, "sina:2", None, "光伏下跌"),
            (DAY, "sina:3", None, "芯片和未来"),
            (OBSERVED, "sina:8", "芯片", None),
        ],
        "pub_date source_id title content",
    )
    put(
        tmp_path,
        "news_raw",
        [(DAY, "hash1", "芯片上涨"), (PREVIOUS, "hash2", "光伏增长")],
        "date content_hash content",
    )
    put(
        tmp_path,
        "concept_list",
        [("1", "芯片", PREVIOUS), ("2", "光伏", PREVIOUS), ("3", "未来", OBSERVED)],
        "concept_code concept_name fetch_date",
    )
    put(
        tmp_path,
        "concept_member",
        [
            ("1", A, PREVIOUS, PREVIOUS),
            ("1", B, PREVIOUS, PREVIOUS),
            ("1", B, DAY, DAY),
            ("1", A, OBSERVED, OBSERVED),
            ("2", A, PREVIOUS, OBSERVED),
        ],
        "concept_code symbol fetch_date include_date",
    )
    name = "concept_sentiment"
    view = news_view(tmp_path, name, OBSERVED)
    assert append(tmp_path, name, view, "test")["added"] == 3
    rows = read(tmp_path, name).set_index(["concept", "date"])
    assert set(rows.index) == {("芯片", DAY), ("光伏", DAY), ("光伏", PREVIOUS)}
    chip = rows.loc[("芯片", DAY)]
    assert json.loads(chip.related_stocks) == [B]
    assert chip.mention_count == 2 and chip.heat_ratio == pytest.approx(2 / 3)
    assert pd.isna(rows.at[("光伏", DAY), "related_stocks"])
    assert rows.at[("光伏", PREVIOUS), "sentiment_mean"] == 1.0


def test_concept_without_stock_tags_or_members(tmp_path):
    put(tmp_path, "news_raw", [(DAY, "hash", "光伏增长")], "date content_hash content")
    assert news_view(tmp_path, "concept_sentiment", OBSERVED).empty
    put(tmp_path, "concept_list", [("1", "光伏", DAY)], "concept_code concept_name fetch_date")
    view = news_view(tmp_path, "concept_sentiment", OBSERVED)
    assert len(view) == 1 and pd.isna(view.iloc[0].stock_count)
    assert news_view(tmp_path, "news_sentiment_daily", OBSERVED).empty


def test_monday_views_include_friday_and_can_catch_up_five_days(tmp_path):
    monday = date(2026, 12, 28)
    friday = date(2026, 12, 25)
    wednesday = date(2026, 12, 23)
    put(tmp_path, "concept_list", [("1", "芯片", wednesday)], "concept_code concept_name fetch_date")
    put(tmp_path, "industry", [(A, wednesday, "金融")], "symbol fetch_date industry_l1")
    put(
        tmp_path,
        "stock_news",
        [(A, d, "sina:1", "芯片增长", "sina") for d in (wednesday, friday, monday)],
        "symbol pub_date source_id title source",
    )
    put(tmp_path, "news_flash", [(friday, "sina:1", "芯片增长")], "pub_date source_id title")
    put(tmp_path, "news_raw", [(wednesday, "hash", "芯片增长")], "date content_hash content")
    for name in ("news_sentiment_daily", "industry_news_sentiment", "concept_sentiment"):
        assert set(news_view(tmp_path, name, monday).date) == {friday}
        assert set(news_view(tmp_path, name, monday, days=5).date) == {wednesday, friday}
