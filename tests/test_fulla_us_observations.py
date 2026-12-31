from datetime import date, datetime

import pytest

from scripts import fulla_us_observations as us

DAY = date(2026, 12, 31)


def _clock(stamp):
    return datetime.fromisoformat(stamp).replace(tzinfo=us.SHANGHAI_TZ)


def _spy(close=100):
    return (
        "SPY: State Street SPDR Fund Market Price as of Dec 30 2026 "
        "Bid/Ask Midpoint $109.12 <span>Closing Price</span> "
        "Closing Price Represents the ETF's official closing price "
        f"as reported by the Primary Listing Exchange. ${close:.2f} Day High $120.00"
    ).encode()


def _vix(day="12/30/2026"):
    return f"DATE,OPEN,HIGH,LOW,CLOSE\n{day},13,16,12,14.5\n".encode()


def _mock(monkeypatch, now, *, spy=None, vix=None):
    def fetch(url):
        if url == us.SPY:
            return spy or _spy()
        assert url == us.VIX
        return vix or _vix()

    monkeypatch.setattr(us, "_fetch", fetch)
    monkeypatch.setattr(us, "shanghai_now", lambda: _clock(now))


def test_capture_and_revise_only_from_observation_time(tmp_path, monkeypatch, capsys):
    _mock(monkeypatch, "2026-12-31T07:10:00")
    assert us.main(["collect", str(tmp_path)]) == 0
    assert "2026-12-30" in capsys.readouterr().out
    (first,) = tmp_path.glob("*.parquet")
    before = first.read_bytes()
    _mock(monkeypatch, "2026-12-31T08:20:00", spy=_spy(101))
    us.collect(tmp_path)
    _mock(monkeypatch, "2026-12-31T09:30:00", spy=_spy(103))
    us.collect(tmp_path)
    assert first.read_bytes() == before and len(list(tmp_path.glob("*.parquet"))) == 3
    monkeypatch.setattr(us, "_fetch", lambda _: pytest.fail("offline only"))
    panel = us.preopen(tmp_path, DAY)
    assert panel.SPY.tolist() == [101] and panel.VIX.tolist() == [14.5]
    assert panel.observed_at.item() == _clock("2026-12-31T08:20:00")
    assert us.main(["preopen", str(tmp_path), "--date", str(DAY)]) == 0
    with pytest.raises(ValueError, match="Previous US"):
        us.preopen(tmp_path, date(2027, 1, 4))
    first.write_bytes(before + b"broken")
    with pytest.raises(ValueError, match="digest"):
        us.preopen(tmp_path, DAY)


def test_late_collection_cannot_be_backdated(tmp_path, monkeypatch):
    _mock(monkeypatch, "2026-12-31T09:31:00")
    us.collect(tmp_path)
    with pytest.raises(ValueError, match="No pre-open"):
        us.preopen(tmp_path, DAY)


@pytest.mark.parametrize(
    ("at", "expected"),
    [
        ("2026-12-31T05:45:00", "2026-12-29"),
        ("2026-12-31T06:01:00", "2026-12-30"),
        ("2026-08-04T05:01:00", "2026-08-03"),
        ("2026-08-04T04:45:00", "2026-07-31"),
        ("2026-07-06T07:10:00", "2026-07-02"),
        ("2027-01-04T07:10:00", "2026-12-31"),
        ("2028-01-03T07:10:00", "2027-12-31"),
        ("2025-01-10T07:10:00", "2025-01-08"),
    ],
)
def test_us_close_weekend_holidays_and_dst(at, expected):
    assert us._last_close(_clock(at)) == date.fromisoformat(expected)


@pytest.mark.parametrize(
    ("spy", "vix"),
    [
        (_spy(0), _vix()),
        (_spy().replace(b"SPY:", b"SPX:"), _vix()),
        (_spy().replace(b"Closing Price", b"NAV"), _vix()),
        (_spy() + _spy(), _vix()),
        (_spy(), _vix("12/29/2026")),
        (_spy(), _vix().replace(b"14.5", b"nan")),
        (_spy(), _vix() + b"12/30/2026,13,16,12,14.6\n"),
    ],
)
def test_invalid_source_never_published(tmp_path, monkeypatch, spy, vix):
    _mock(monkeypatch, "2026-12-31T07:10:00", spy=spy, vix=vix)
    with pytest.raises(ValueError):
        us.collect(tmp_path)
    assert not list(tmp_path.iterdir())


def test_us_schedule_records_two_real_morning_observations():
    from pathlib import Path

    import yaml

    wf = yaml.safe_load(Path(".github/workflows/fulla-us-observations.yml").read_text())
    triggers = wf.get("on", wf.get(True))
    assert triggers["schedule"] == [{"cron": "10 23 * * 1-5"}, {"cron": "40 0 * * 2-6"}]
    assert triggers["workflow_dispatch"]["inputs"]["dry_run"]["default"] is True
    step = wf["jobs"]["collect"]["steps"][-1]
    assert "!inputs.dry_run" in step["if"] and "rclone cat" in step["run"]
    assert "/observations/us/" in step["run"] and "CURRENT" not in step["run"]
