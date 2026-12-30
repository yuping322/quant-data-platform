from threading import Event
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_backfill as bf
from scripts.fulla_prefetch import ordered_pages


def test_prefetch_shares_rate_limit_and_preserves_order(monkeypatch, tmp_path):
    second = Event()
    stamps = []
    clock = 100.0

    def sleep(delay):
        nonlocal clock
        clock += delay
        stamps.append(clock)

    monkeypatch.setattr(
        bf,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock,
            sleep=sleep,
        ),
    )

    def fetch(ts_code, **kwargs):
        if ts_code == 0:
            assert second.wait(5)
        elif ts_code == 1:
            second.set()
        return pd.DataFrame({"symbol": [ts_code]})

    client = bf.TushareBackfillClient(pro=SimpleNamespace(fina_audit=fetch), checkpoint_dir=tmp_path)
    for _ in range(2):
        pages = ordered_pages(client, "fina_audit", ({"ts_code": i} for i in range(10)), limit=500)
        assert [p.symbol.iloc[0] for p in pages] == list(range(10))
    assert stamps == [100 + i / 4 for i in range(1, 10)]
    assert client.requests == client.hits == 10


def test_prefetch_stops_submitting_on_failed_page():
    calls = []

    def pages(api, trade_date):
        calls.append(trade_date)
        if trade_date == 0:
            raise ValueError("incomplete")
        return trade_date

    client = SimpleNamespace(pages=pages, parallel_pages=True)
    with pytest.raises(ValueError, match="incomplete"):
        list(ordered_pages(client, "moneyflow", ({"trade_date": i} for i in range(1000))))
    assert sorted(calls) == [0, 1, 2]
