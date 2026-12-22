"""Standalone local trusted-data platform.

The stable v1 boundary is :class:`DataQuery` -> :class:`DataResult`; the historical
``qdata.data`` provider/router modules remain available only as migration implementation
details and are never imported by the read-only client.
"""

from __future__ import annotations

__version__ = "1.0.1"

from .api import DataClient, DataQuery, DataResult, ResultStatus, open_client

__all__ = ["DataClient", "DataQuery", "DataResult", "ResultStatus", "__version__", "open_client"]
