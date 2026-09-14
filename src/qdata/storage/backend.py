from __future__ import annotations

from typing import Protocol

import pandas as pd


class StorageBackend(Protocol):
    def read_paths(self, paths: list[str]) -> pd.DataFrame: ...


__all__ = ["StorageBackend"]
