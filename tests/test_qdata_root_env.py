"""Tests for QDATA_ROOT environment variable compatibility across config, CLI, and open_client."""

from __future__ import annotations

from pathlib import Path

import pytest

from qdata.api.client import open_client
from qdata.cli.main import build_parser
from qdata.core.config import _resolve_market_data_override


def test_resolve_market_data_override_supports_qdata_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    md = tmp_path / "market_data"
    md.mkdir()
    monkeypatch.delenv("QDATA_MARKET_DATA_DIR", raising=False)
    monkeypatch.delenv("ANALYSIS_V2_MARKET_DATA_DIR", raising=False)
    monkeypatch.setenv("QDATA_ROOT", str(tmp_path))
    assert _resolve_market_data_override() == str(md)

    custom = tmp_path / "override_dir"
    monkeypatch.setenv("QDATA_MARKET_DATA_DIR", str(custom))
    assert _resolve_market_data_override() == str(custom)


def test_cli_root_defaults_to_qdata_root(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("QDATA_ROOT", str(tmp_path))
    args = build_parser().parse_args(["datasets"])
    assert args.root == str(tmp_path)


def test_open_client_requires_root_when_env_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QDATA_ROOT", raising=False)
    monkeypatch.delenv("QDATA_MARKET_DATA_DIR", raising=False)
    with pytest.raises(ValueError, match="QDATA_ROOT"):
        open_client()


def test_cli_root_falls_back_to_qdata_market_data_dir_and_strips_whitespace(monkeypatch):
    from qdata.cli.main import build_parser

    monkeypatch.setenv("QDATA_ROOT", "   ")
    monkeypatch.setenv("QDATA_MARKET_DATA_DIR", " /tmp/custom_md_root ")
    args = build_parser().parse_args(["datasets"])
    assert args.root == "/tmp/custom_md_root"
