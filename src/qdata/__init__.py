"""Standalone quantitative data platform.

The 0.1 migration baseline keeps the existing data API under :mod:`qdata.data` and the
existing download/quality APIs under their compatibility package names. New stable APIs are
introduced only after parity with the migrated implementation is established.
"""

from __future__ import annotations

__version__ = "0.1.0.dev0"

__all__ = ["__version__"]

