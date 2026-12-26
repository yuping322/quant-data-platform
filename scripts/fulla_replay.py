"""Repeat provider calls on a disposable local sample without altering Drive."""

import sys
from datetime import date
from pathlib import Path

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import TushareProvider
from scripts.fulla_cycle import fulla_sessions, validate_addition, weekly


def replay(source: Path) -> None:
    calendar = pd.read_parquet(source / "meta/trading_calendar.parquet")
    print("Calendar", calendar.columns.tolist(), calendar.date.min(), calendar.date.max())
    expected = {}
    for name in fulla_sessions.APIS:
        folder = source / "daily" / name
        latest = sorted(folder.glob("*.parquet"))[-1]
        expected[name] = latest, pd.read_parquet(latest)
        latest.rename(latest.with_suffix(".original"))
    feed = fulla_sessions.update(source, "daily", None, 5)
    errors = {}
    for name, (path, original) in expected.items():
        try:
            replayed = pd.read_parquet(path)
            if name == "convert_bond_hist":
                zeros = replayed[["open", "high", "low"]].eq(0).any(axis=1)
                print("Remaining zero quotes", zeros.sum(), "zero volume", replayed.volume[zeros].eq(0).sum())
            validate_addition(name, replayed)
            keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
            if (
                not original[keys]
                .sort_values(keys, ignore_index=True)
                .equals(replayed[keys].sort_values(keys, ignore_index=True))
            ):
                raise ValueError("Different key set from prior run")
            print("Verified", name, len(replayed))
        except (ValueError, FileNotFoundError) as exc:
            errors[name] = str(exc)
            print("::error::", name, exc)
    print(weekly(source, date.fromisoformat(feed["through"]), 10, TushareProvider(min_interval_sec=0.3)))
    if errors:
        raise ValueError(errors)


if __name__ == "__main__":
    replay(Path(sys.argv[1]))
