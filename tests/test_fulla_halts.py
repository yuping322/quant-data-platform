from datetime import date

import pandas as pd
import pytest

from scripts import fulla_halts as halts
from scripts.fulla_snapshot import digest

FIRST, LAST = date(2026, 1, 14), date(2026, 1, 19)


def _evidence(first, last):
    return pd.DataFrame(
        {
            "symbol": ["688005.SH"],
            "first": pd.Timestamp(first),
            "last": pd.Timestamp("2026-01-16"),
            "text": "公告",
        }
    )


def _setup(root):
    bars = root / "daily"
    events = root / "event" / "stock_suspend"
    events.mkdir(parents=True)
    bars.mkdir()
    pd.DataFrame(
        {"symbol": ["688005.SH"], "date": LAST, "close": 33.18, "volume": 1, "adjust": "none"}
    ).to_parquet(bars / "stock_daily.parquet")
    path = events / "events.parquet"
    pd.DataFrame(
        {"symbol": "688005.SH", "date": [FIRST, FIRST, LAST], "suspend_type": ["S", "R", "R"]}
    ).to_parquet(path)
    return path


def test_halt_reasons_require_dates_and_resume_requires_report_plus_same_day_trade(tmp_path):
    path = _setup(tmp_path)
    before = digest(path)
    assert not halts.run(tmp_path, FIRST, LAST, new_files=set(), fetch=_evidence)
    assert before == digest(path)
    [report] = halts.run(tmp_path, FIRST, LAST, fetch=_evidence)
    assert report["filled"] == {"reason": 1, "resume_date": 1}
    data = pd.read_parquet(path)
    assert list(data.reason.dropna()) == ["公告"]
    assert data.resume_date.isna().tolist() == [True, True, False]
    assert data.resume_date.iloc[-1] == LAST
    old = digest(path)
    assert halts.run(tmp_path, FIRST, LAST, fetch=_evidence)[0]["replaced_files"] == []
    assert digest(path) == old


def test_inconsistent_or_incomplete_reasons_never_become_a_halt(tmp_path):
    path = _setup(tmp_path)
    evidence = _evidence(FIRST, LAST)

    def fetch(*args):
        return pd.concat([evidence, evidence.assign(text="其他")])

    assert halts.run(tmp_path, FIRST, LAST, fetch=fetch)[0]["filled"]["reason"] == 0
    assert "reason" not in pd.read_parquet(path)


def test_halt_pagination_and_future_row_guard(monkeypatch):
    item = {
        "SECUCODE": "688005.SH",
        "SUSPEND_REASON": "公告",
        "SUSPEND_START_DATE": FIRST.isoformat(),
        "SUSPEND_END_TIME": None,
        "PREDICT_RESUME_DATE": LAST.isoformat(),
    }

    def respond(*args, **kwargs):
        class Response:
            def raise_for_status(self):
                pass

            def json(self):
                return {"success": True, "result": {"pages": 1, "count": 1, "data": [item]}}

        return Response()

    monkeypatch.setattr(halts.requests, "get", respond)
    frame = halts.reasons(FIRST, LAST)
    assert frame["last"].item() == pd.Timestamp(FIRST)
    item["SUSPEND_START_DATE"] = "2027-01-01"
    with pytest.raises(ValueError, match="interval"):
        halts.reasons(FIRST, LAST)
