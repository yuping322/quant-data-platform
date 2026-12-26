import importlib.util
from pathlib import Path

import pandas as pd
import pytest

spec = importlib.util.spec_from_file_location(
    "fulla_snapshot", Path(__file__).parents[1] / "scripts/fulla_snapshot.py"
)
snapshot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(snapshot)


def test_portable_migration(tmp_path):
    source = tmp_path / "market_data"
    old = source / "daily/stock_daily/2026_Q4.parquet"
    old.parent.mkdir(parents=True)
    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(["2026-12-24"] * 2),
            "symbol": ["000001.SZ", "600000.SH"],
            "close": [10.0, 20.0],
            "adjust": ["none", "none"],
            "unknown_extension": [2.0, 4.0],
        }
    )
    frame.to_parquet(old, index=False)
    path = source / "event/dividend"
    path.mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ"] * 2, "ex_date": [None, None]}).to_parquet(path / "2026.parquet")
    a = snapshot.build(tmp_path, source, minimum=2)
    assert a == snapshot.build(tmp_path, source, minimum=2)
    assert snapshot.verify(tmp_path, source, minimum=2)["rows"] == 4
    frame.assign(date=pd.Timestamp("2026-12-25")).to_parquet(old.with_name("2026_12_25.parquet"), index=False)
    assert snapshot.build(tmp_path, source, minimum=2) != a
    (tmp_path / "catalog" / "qdata.duckdb").unlink()
    assert snapshot.verify(tmp_path, source, minimum=2)["rows"] == 6
    old.unlink()
    with pytest.raises(ValueError, match="Missing or modified"):
        snapshot.build(tmp_path, source, minimum=2)
