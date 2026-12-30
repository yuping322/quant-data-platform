import json

import pandas as pd
import pytest

from scripts.fulla_history import build, valuation


def test_reconstruction_archive(tmp_path):
    raw = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "600000.SH"],
            "trade_date": "20250512",
            "total_mv": 5000,
            "float_share": 100,
            "total_share": 200,
            "circ_mv": 4000,
            "pe_ttm": 11.0,
            "pb": 1.3,
            "dv_ttm": 3.0,
            "turnover_rate": 5.0,
        }
    )
    day = "2025-05-12"
    values = valuation(raw, day, 2)
    assert values.market_cap.eq(50000000).all() and values.turnover_ratio.eq(0.05).all()
    with pytest.raises(ValueError):
        valuation(raw, day, 3)
    with pytest.raises(ValueError):
        valuation(raw, "2025-05-13", 2)
    with pytest.raises(ValueError):
        valuation(pd.concat([raw, raw]), day, 2)
    members = pd.DataFrame(
        {"symbol": values.symbol, "industry_l1": "Test", "in_date": pd.Timestamp(day), "out_date": pd.NaT}
    )
    with pytest.raises(ValueError):
        build(tmp_path, "base", [day], members.iloc[:-1], values, 2)
    assert not (tmp_path / "snapshots/CURRENT").exists()
    sid = build(tmp_path, "base", [day], members, values, 2)
    assert sid == (tmp_path / "snapshots/CURRENT").read_text().strip()
    doc = json.loads((tmp_path / "snapshots" / (sid + ".json")).read_text())
    assert doc["metadata"]["historical_reconstruction"] and len(doc["partitions"]) == 2
    for item in doc["partitions"]:
        folder = tmp_path / item["path"]
        assert (folder / "_COMMITTED").read_text().strip() == doc["metadata"]["sha256"][item["dataset"]]
        assert (folder / "data.parquet").exists()
    members["industry_l2"] = ["Bank", None]
    previous = members.copy()
    previous["in_date"] = pd.Timestamp("2016-01-01")
    previous["out_date"] = pd.Timestamp(day)
    with pytest.raises(ValueError, match="intervals"):
        build(tmp_path, "base", [day], pd.concat([previous, members]), values, 2)
    previous["out_date"] -= pd.Timedelta(days=1)
    sid = build(tmp_path, "base", [day], pd.concat([previous, members]), values, 2)
    doc = json.loads((tmp_path / "snapshots" / (sid + ".json")).read_text())
    assert doc["metadata"]["minimum_l2_members"] == 1
    assert doc["metadata"]["industry_first_effective"] == "2016-01-01"
