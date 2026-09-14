"""CLI surface and exit codes.

Exit codes are an interface: a scheduler must be able to tell "the data has a
gap" from "the command blew up" without parsing stdout.
"""
from __future__ import annotations

import json
import subprocess
import sys

import pytest

from kernel_fixtures import TRADING_DAYS, publish_daily

from qdata.cli import EXIT_OK, EXIT_PARTIAL, EXIT_USAGE, main


def test_help_does_not_load_the_heavy_registry():
    """`qdata --help` must work when the data layer itself is broken."""
    out = subprocess.run(
        [sys.executable, "-c",
         "import sys; sys.argv=['qdata','--help'];"
         "from qdata.cli import main;"
         "\ntry:\n    main()\nexcept SystemExit:\n    pass\n"
         "print('LOADED:' + str(any(m.startswith('qdata.data') for m in sys.modules)))"],
        capture_output=True, text=True, check=True,
    )
    assert "LOADED:False" in out.stdout


def test_datasets_lists_contracts(capsys, tmp_path):
    assert main(["--root", str(tmp_path), "--json", "datasets", "--pattern", "stock_daily"]) == EXIT_OK
    rows = json.loads(capsys.readouterr().out)
    assert rows and rows[0]["dataset"] == "stock_daily"


def test_describe_reports_units(capsys, tmp_path):
    assert main(["--root", str(tmp_path), "describe", "stock_daily"]) == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    volume = next(f for f in payload["fields"] if f["name"] == "volume")
    assert volume["unit"] == "shares"
    assert volume["description"]


def test_describe_unknown_dataset_is_a_usage_error(tmp_path, capsys):
    assert main(["--root", str(tmp_path), "describe", "not_a_dataset"]) == EXIT_USAGE


def test_query_exit_code_reflects_completeness(tmp_path, capsys):
    publish_daily(tmp_path)
    code = main([
        "--root", str(tmp_path), "--json", "query", "stock_daily",
        "--start", TRADING_DAYS[0], "--end", TRADING_DAYS[-1], "--columns", "symbol", "close",
    ])
    payload = json.loads(capsys.readouterr().out)
    assert code == EXIT_OK and payload["status"] == "COMPLETE"

    code = main([
        "--root", str(tmp_path), "--json", "query", "stock_daily",
        "--start", TRADING_DAYS[0], "--end", "2030-01-01", "--columns", "symbol",
    ])
    payload = json.loads(capsys.readouterr().out)
    assert code == EXIT_PARTIAL and payload["status"] == "PARTIAL"


def test_snapshots_and_status(tmp_path, capsys):
    publish_daily(tmp_path)
    assert main(["--root", str(tmp_path), "--json", "snapshots"]) == EXIT_OK
    snapshots = json.loads(capsys.readouterr().out)
    assert snapshots and snapshots[0]["current"] is True

    assert main(["--root", str(tmp_path), "--json", "status", "stock_daily"]) == EXIT_OK
    status = json.loads(capsys.readouterr().out)[0]
    assert status["partitions"] == len(TRADING_DAYS)
    assert status["latest_partition"] == TRADING_DAYS[-1]
    assert status["sources"], "the state panel must name the sources that supplied the data"


def test_status_on_an_empty_root_is_a_usage_error(tmp_path):
    assert main(["--root", str(tmp_path / "empty"), "status"]) == EXIT_USAGE


def test_gc_is_reported(tmp_path, capsys):
    publish_daily(tmp_path, days=TRADING_DAYS[:1], with_calendar=False)
    assert main(["--root", str(tmp_path), "--json", "gc", "--retention-days", "0"]) == EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert "removed_raw" in payload and "removed_staging" in payload


def test_pinned_raw_survives_gc(tmp_path, capsys):
    """Artifacts referenced by a published snapshot are never collected."""
    publish_daily(tmp_path, days=TRADING_DAYS[:1], with_calendar=False)
    main(["--root", str(tmp_path), "--json", "gc", "--retention-days", "0"])
    payload = json.loads(capsys.readouterr().out)
    assert payload["removed_raw"] == 0
