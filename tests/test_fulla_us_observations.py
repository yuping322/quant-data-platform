import hashlib
import json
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
    assert triggers["schedule"] == [
        {"cron": "10 23 * * 1-5"},
        {"cron": "40 0 * * 2-6"},
        {"cron": "30 7 * * 2-6"},
    ]
    assert triggers["workflow_dispatch"]["inputs"]["dry_run"]["default"] is True
    step = wf["jobs"]["collect"]["steps"][-1]
    assert "!inputs.dry_run" in step["if"] and "rclone cat" in step["run"]
    assert "steps.observation.outputs.recorded == 'true'" in step["if"]
    assert "/observations/us/" in step["run"] and "CURRENT" not in step["run"]


def _quotes():
    snapshot = [""] * 36
    snapshot[2:7] = ["SPY.AM", "102", "100", "101", "1500"]
    snapshot[30] = "2026-12-31 16:00:01"
    snapshot[33:36] = ["104", "99", "USD"]
    bars = [
        ["2026-12-30", "98", "100", "101", "97", "1200"],
        ["2026-12-31", "101", "102", "104", "99", "1500"],
    ]
    primary = {"code": 0, "data": {"usSPY.AM": {"day": bars, "qt": {"usSPY.AM": snapshot}}}}
    history = [dict(zip(("d", "o", "c", "h", "l", "v"), row, strict=True)) for row in bars]
    return primary, history


def _fallback(monkeypatch, primary, history):
    quotes = {
        us.SPY: _spy(),
        us.VIX: _vix("12/31/2026"),
        us.TENCENT: json.dumps(primary, allow_nan=False).encode(),
        us.SINA: json.dumps(history, allow_nan=False).encode(),
    }
    monkeypatch.setattr(us, "_fetch", quotes.__getitem__)
    times = iter(["2027-01-01T09:29:58", "2027-01-01T09:30:01"])
    monkeypatch.setattr(us, "shanghai_now", lambda: _clock(next(times)))
    return quotes


def test_new_year_actual_receipt_and_issuer_revision(tmp_path, monkeypatch):
    quotes = _fallback(monkeypatch, *_quotes())
    report = us.collect(tmp_path)
    assert not report["before_shanghai_open"]
    assert report["source"] == us.CORROBORATED and report["last_us_session"] == "2026-12-31"
    with pytest.raises(ValueError, match="No pre-open"):
        us.preopen(tmp_path, date(2027, 1, 1))
    day = date(2027, 1, 4)
    row = us.preopen(tmp_path, day).iloc[0]
    assert row.SPY == 102 and row.VIX == 14.5 and row.issuer_close == 100
    for key, url in [
        ("spy_sha256", us.TENCENT),
        ("spy_sina_sha256", us.SINA),
        ("spy_ssga_sha256", us.SPY),
        ("vix_sha256", us.VIX),
    ]:
        assert row[key] == hashlib.sha256(quotes[url]).hexdigest()
    # The publisher's subsequent revision has its own arrival time.
    _mock(
        monkeypatch,
        "2027-01-01T15:30:00",
        spy=_spy(103).replace(b"Dec 30", b"Dec 31"),
        vix=_vix("12/31/2026"),
    )
    assert us.collect(tmp_path)["source"] == us.SOURCE
    assert len(list(tmp_path.glob("*.parquet"))) == 2
    assert us.preopen(tmp_path, day).SPY.tolist() == [103]
    with pytest.raises(ValueError, match="No pre-open"):
        us.preopen(tmp_path, date(2027, 1, 1))


@pytest.mark.parametrize(
    "issue",
    [
        "identity",
        "currency",
        "after_hours",
        "prior",
        "adjusted",
        "disputed",
        "duplicate",
        "wrong_day",
        "invalid_bar",
        "quote_disagrees",
        "nonfinite",
    ],
)
def test_no_approximate_spy_fallback(tmp_path, monkeypatch, issue):
    primary, history = _quotes()
    stock = primary["data"]["usSPY.AM"]
    snapshot = stock["qt"]["usSPY.AM"]
    if issue == "identity":
        snapshot[2] = "SPX"
    elif issue == "currency":
        snapshot[35] = "CNY"
    elif issue == "after_hours":
        snapshot[30] = "2026-12-31 19:59:59"
    elif issue == "prior":
        history[0]["c"] = stock["day"][0][2] = snapshot[4] = "99"
    elif issue == "adjusted":
        stock["qfqday"] = stock.pop("day")
    elif issue == "disputed":
        history[1]["h"] = "105"
    elif issue == "duplicate":
        history.insert(0, history[1])
    elif issue == "wrong_day":
        history[1]["d"] = "2027-01-01"
    elif issue == "invalid_bar":
        history[1]["l"] = stock["day"][1][4] = snapshot[34] = "103"
    elif issue == "quote_disagrees":
        snapshot[3] = "103"
    else:
        history[1]["c"] = "nan"
    _fallback(monkeypatch, primary, history)
    with pytest.raises(ValueError):
        us.collect(tmp_path)
    assert not list(tmp_path.iterdir())


def test_early_one_session_vix_delay_never_yields_an_observation(tmp_path, monkeypatch, capsys):
    _mock(monkeypatch, "2027-01-01T07:10:00")
    with pytest.raises(us.AwaitingVix):
        us.main(["collect", str(tmp_path)])
    assert us.main(["collect", str(tmp_path), "--defer-vix"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["rows"] == 0 and result["status"] == "pending_vix" and "file" not in result
    assert "2026-12-31" in result["reason"]
    _mock(monkeypatch, "2027-01-01T07:10:00", vix=_vix("12/29/2026"))
    with pytest.raises(ValueError, match="Missing Cboe"):
        us.main(["collect", str(tmp_path), "--defer-vix"])
    assert not list(tmp_path.iterdir())
