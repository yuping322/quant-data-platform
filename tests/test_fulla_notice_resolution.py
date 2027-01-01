from datetime import date, timedelta

import pandas as pd
import pytest

from scripts import fulla_coverage as lake
from scripts import fulla_notice_resolution as checks

DAY = date(2026, 12, 31)
URL = "https://data.eastmoney.com/notices/detail/600000/AN202612310001.html"
NAME = "stock_announcement"
ORIGIN = "eastmoney.ann"


def notice(**kwargs):
    return pd.DataFrame(
        [{"symbol": "600000.SH", "title": "公告", "announce_date": DAY, "category": "旧", "url": URL}]
    ).assign(**kwargs)


def replay(source, before, after, monkeypatch, witness, origin=ORIGIN):
    lake.append(source, NAME, before, origin)
    result = lake.append(source, NAME, after, ORIGIN)
    monkeypatch.setattr(checks, "fetch_event", witness)
    return checks.verify_notice_categories(source, after, DAY, result)


def test_retain_immutable_announcement_and_timestamp_second_read(tmp_path, monkeypatch):
    source = tmp_path / "market_data"
    calls = []

    def daily(*args):
        calls.append(args)
        return notice(category="B,A"), ORIGIN

    result = replay(source, notice(), notice(category="A,B"), monkeypatch, daily)
    assert result["state"] == "ok" and result["verified_category_updates"] == 1
    assert calls == [(NAME, DAY, DAY, DAY)]
    data = pd.read_parquet(tmp_path / result["category_evidence"])
    assert data.original_category.item() == "旧" and data.category.item() == "A,B"
    assert data.observed_at.dt.tz is not None
    assert lake.read(source, NAME).category.tolist() == ["旧"]


@pytest.mark.parametrize(
    "invalid",
    ["title", "issuer", "day", "other_origin", "different", "duplicate", "malformed", "error", "legacy"],
)
def test_changed_or_unverified_notice_remains_held(tmp_path, monkeypatch, invalid):
    url = URL if invalid != "malformed" else "other"
    after = notice(category="新", url=url)

    def daily(*args):
        if invalid == "error":
            raise RuntimeError("provider failure")
        frame = {
            "title": after.assign(title="new"),
            "issuer": after.assign(symbol="600001.SH"),
            "day": after.assign(announce_date=DAY - timedelta(days=1)),
            "different": after.assign(category="第三种"),
            "duplicate": pd.concat([after, after]),
        }.get(invalid, after)
        return frame, "other" if invalid == "other_origin" else ORIGIN

    source = tmp_path / "market_data"
    result = replay(
        source, notice(url=url), after, monkeypatch, daily, "other" if invalid == "legacy" else ORIGIN
    )
    assert result["state"] == "conflict" and result["existing_key_changes"] == 1
    assert "category_evidence" not in result
    assert lake.read(source, NAME).category.item() == "旧"
