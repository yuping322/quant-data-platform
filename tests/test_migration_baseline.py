"""Guardrails for the first independent extraction baseline."""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).parents[1]
SRC = ROOT / "src" / "qdata"


def test_qdata_source_has_no_host_project_imports() -> None:
    """The standalone package must not import the research host project."""
    violations: list[str] = []
    for path in SRC.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            else:
                continue
            for name in names:
                if name == "analysis_v2" or name.startswith("analysis_v2."):
                    violations.append(f"{path}: {name}")
    assert not violations, "qdata must not import analysis_v2:\n" + "\n".join(violations)


def test_schema_registry_is_available_without_provider_sdk() -> None:
    """Schema discovery is a local capability and must not require an SDK."""
    from qdata.schemas import TABLES

    tables = TABLES.list_all()
    assert len(tables) == 115
    assert {"stock_daily", "financial_income", "trading_calendar"} <= set(tables)


def test_public_facades_expose_migrated_storage_and_types() -> None:
    """New consumers get stable top-level imports during the extraction window."""
    from qdata.store import StoreManager
    from qdata.types import AdjustType, DataSourceProtocol

    assert StoreManager is not None
    assert AdjustType is not None
    assert DataSourceProtocol is not None
