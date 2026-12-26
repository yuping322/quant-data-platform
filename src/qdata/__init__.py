"""Standalone, portable, PIT-safe quantitative data platform (v2).

The stable read boundary is :class:`DataQuery` -> :class:`DataResult`; reading
never imports a provider SDK, never opens a socket, and works directly against
portable JSON snapshot manifests (with optional local DuckDB indexing).
"""

from __future__ import annotations

__version__ = "2.0.0"

from .api import DataClient, DataQuery, DataResult, ResultStatus, open_client

__all__ = ["DataClient", "DataQuery", "DataResult", "ResultStatus", "__version__", "open_client"]
