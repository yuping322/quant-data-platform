"""Cache primitives required by the extracted data subsystem.

Factor-cache management is a research concern and remains in the research host project. The standalone
package intentionally exports only the in-memory cache used by the migrated data router.
"""

from __future__ import annotations

from .memory import (
    DataCache,
    cached_fetch,
    get_data_cache,
    make_cache_key,
)

__all__ = [
    "DataCache",
    "cached_fetch",
    "get_data_cache",
    "make_cache_key",
]
