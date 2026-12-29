from datetime import date

import pandas as pd
import pytest
import requests

from scripts import fulla_coverage as cache
from scripts import fulla_macro as macro


def mock_fred(monkeypatch, payloads):
    def get(url, *, params, timeout):
        assert url.startswith("https://fred.stlouisfed.org/")
        code = params["id"]
        response = requests.Response()
        response.status_code = 200
        response._content = f"observation_date,{code}\n{payloads[code]}".encode()
        return response

    monkeypatch.setattr(macro.requests, "get", get)


def test_wti_holidays_previous_observation_and_idempotence(tmp_path, monkeypatch):
    mock_fred(monkeypatch, {macro.WTI: "2026-01-02,55\n2026-01-01,.\n2025-12-31,50\n2026-01-05,57"})
    frame, origin = macro.fetch_macro("crude_oil", date(2026, 1, 1), date(2026, 1, 2))
    assert frame.date.dt.date.tolist() == [date(2026, 1, 2)]
    assert frame.crude_oil_change_pct.item() == pytest.approx(10)
    assert cache.append(tmp_path, "crude_oil", frame, origin)["added"] == 1
    assert cache.append(tmp_path, "crude_oil", frame, origin)["added"] == 0
    assert cache.read(tmp_path, "crude_oil")["_source"].item() == "fred.eia.DCOILWTICO"


def test_trade_requires_both_sides_and_compares_calendar_months(tmp_path, monkeypatch):
    mock_fred(
        monkeypatch,
        {
            macro.EXPORTS: "2025-01-01,120000\n2026-01-01,150000\n2026-02-01,180000\n2026-03-01,210000",
            macro.IMPORTS: "2025-01-01,110000\n2026-01-01,99000\n2026-02-01,160000",
        },
    )
    frame, origin = macro.fetch_macro("foreign_trade", date(2026, 1, 1), date(2026, 3, 31))
    assert frame.date.dt.date.tolist() == [date(2026, 1, 31), date(2026, 2, 28)]
    assert frame.export_yoy[0] == pytest.approx(25)
    assert frame.import_yoy[0] == pytest.approx(-10)
    assert pd.isna(frame.export_yoy[1])
    assert cache.append(tmp_path, "foreign_trade", frame, origin)["added"] == 2
    assert cache.read(tmp_path, "foreign_trade").trade_balance.tolist() == [51, 20]


@pytest.mark.parametrize("bad", ["2026-01-02,1\n2026-01-02,2", "2026-01-01,inf", "invalid,2", ""])
def test_wti_rejects_invalid_payload(monkeypatch, bad):
    mock_fred(monkeypatch, {macro.WTI: bad})
    with pytest.raises(ValueError):
        macro.fetch_macro("crude_oil", date(2026, 1, 1), date(2026, 1, 2))


def test_transient_network_error_retries(monkeypatch):
    mock_fred(monkeypatch, {macro.WTI: "2026-01-02,53"})
    get = macro.requests.get
    calls = []

    def unstable(*args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise requests.Timeout()
        return get(*args, **kwargs)

    monkeypatch.setattr(macro.requests, "get", unstable)
    monkeypatch.setattr(macro, "sleep", lambda seconds: None)
    assert macro._series(macro.WTI).item() == 53
    assert len(calls) == 2
