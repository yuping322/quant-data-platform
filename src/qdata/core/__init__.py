"""Minimal data-side core compatibility package.

Only utilities required by the extracted data subsystem live here. Research-only core modules
remain in the research host project and are intentionally not copied into this project.
"""

from .config import CACHE_DIR, MARKET_DATA_DIR

__all__ = ["CACHE_DIR", "MARKET_DATA_DIR"]
