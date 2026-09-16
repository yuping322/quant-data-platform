"""The read path must stay pure.

Design rule 2: a query never touches the network, never imports a provider SDK
and never writes.  These are the assertions that keep it true as the client
grows -- an accidental top-level import in a helper is otherwise invisible until
a research run starts hitting rate limits.
"""
from __future__ import annotations

import socket
import sys

import pytest

from kernel_fixtures import TRADING_DAYS, publish_daily

from qdata.api import DataQuery, open_client

_PROVIDER_PREFIXES = ("qdata.data.", "akshare", "tushare", "baostock", "jqdatasdk", "efinance")


def test_importing_qdata_does_not_pull_in_the_legacy_data_layer():
    """Run in a subprocess: unloading qdata in-process would rebind the exception
    classes other tests hold references to."""
    import subprocess

    script = (
        "import sys, qdata\n"
        "from qdata import DataQuery, open_client\n"
        f"prefixes = {_PROVIDER_PREFIXES!r}\n"
        "leaked = sorted(m for m in sys.modules if m.startswith(prefixes))\n"
        "print('LEAKED:' + ','.join(leaked))\n"
    )
    out = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
    leaked = out.stdout.strip().removeprefix("LEAKED:")
    assert not leaked, f"the public API pulled in provider modules: {leaked}"


def test_query_imports_no_provider_module(tmp_path):
    publish_daily(tmp_path)
    before = set(sys.modules)
    open_client(tmp_path).query(
        DataQuery("stock_daily", start=TRADING_DAYS[0], end=TRADING_DAYS[-1], columns=("symbol", "close"))
    )
    leaked = sorted(m for m in set(sys.modules) - before if m.startswith(_PROVIDER_PREFIXES))
    assert not leaked, f"query() imported provider modules: {leaked}"


def test_query_opens_no_socket(tmp_path, monkeypatch):
    publish_daily(tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("the read path attempted a network connection")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    result = open_client(tmp_path).query(DataQuery("stock_daily", columns=("symbol",)))
    assert len(result.data) == len(TRADING_DAYS) * 2


def test_query_writes_nothing(tmp_path):
    publish_daily(tmp_path)

    def snapshot_tree():
        return {p: p.stat().st_mtime_ns for p in sorted(tmp_path.rglob("*")) if p.is_file()}

    before = snapshot_tree()
    open_client(tmp_path).query(
        DataQuery("stock_daily", start=TRADING_DAYS[0], end=TRADING_DAYS[-1], adjustment="qfq")
    )
    assert snapshot_tree() == before, "a read modified the platform root"


def test_client_on_an_empty_root_creates_no_directories(tmp_path):
    root = tmp_path / "nothing-here"
    client = open_client(root)
    assert client.resolved_snapshot_id is None
    assert not root.exists(), "opening a client must not create a store"


def test_snapshot_pin_is_stable_against_later_publishes(tmp_path):
    from kernel_fixtures import daily_frame, service_with

    publish_daily(tmp_path, days=TRADING_DAYS[:2])
    pinned = open_client(tmp_path).resolved_snapshot_id
    client = open_client(tmp_path, snapshot=pinned)
    first = client.query(DataQuery("stock_daily", columns=("symbol", "close")))

    later = service_with(
        tmp_path, {"stock_daily::fixture.daily": {"2025-01-06": daily_frame("2025-01-06", close=999.0)}}
    )
    later.run(later.plan(["stock_daily"], start="2025-01-06", end="2025-01-06", mode="full"))

    second = client.query(DataQuery("stock_daily", columns=("symbol", "close")))
    assert second.snapshot_id == pinned
    assert second.data.equals(first.data), "a pinned snapshot must not drift when new data lands"


def test_unknown_snapshot_is_refused(tmp_path):
    from qdata.api import SnapshotNotFoundError

    publish_daily(tmp_path, days=TRADING_DAYS[:1], with_calendar=False)
    with pytest.raises(SnapshotNotFoundError):
        open_client(tmp_path).snapshot("snap_does_not_exist")
