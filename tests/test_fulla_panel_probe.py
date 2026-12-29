import pandas as pd
import pytest

from scripts import fulla_panel_probe as probe


def test_market_breakdown_separates_invalid_from_missing():
    expected = pd.Index(["000001.SZ", "600001.SH", "920001.BJ", "900001.SH", "200001.SZ"])
    actual = pd.DataFrame(
        {"circ_mv": 1.0, "turnover_rate": 0.0, "turnover_rate_f": [1.0, None, 0.0], "pb": 2.0},
        index=["000001.SZ", "600001.SH", "extra"],
    )
    stats = probe.breakdown(expected, actual)
    assert stats["markets"] == {"B": [2, 2, 0], "BJ": [1, 1, 0], "SH": [1, 0, 1], "SZ": [1, 0, 0]}
    assert stats["valid"] == 1 and stats["extra"] == 1 and not stats["passed"]
    with pytest.raises(ValueError):
        probe.breakdown(expected.repeat(2), actual)


def test_probe_reads_only_verified_reference_and_reports_aggregates(tmp_path):
    from scripts.fulla_snapshot import digest

    folder = tmp_path / "panel"
    folder.mkdir()
    path = folder / "data.parquet"
    pd.DataFrame({"date": pd.date_range("2021-01-04", periods=4), "symbol": "600001.SH"}).to_parquet(path)
    value = digest(path)
    (folder / "_COMMITTED").write_text(value)
    part = {
        "dataset": "stock_daily",
        "partition_value": "2021",
        "path": "panel",
        "version_id": "v_" + value[:24],
    }

    class Source:
        def pages(self, api, trade_date, **kwargs):
            assert api == "daily_basic"
            return pd.DataFrame(
                {
                    "ts_code": ["600001.SH"],
                    "trade_date": trade_date,
                    "turnover_rate": 1.0,
                    "turnover_rate_f": 1.1,
                    "circ_mv": 3.0,
                    "pb": 1.0,
                }
            )

    report = probe.sample(tmp_path, [part], Source())
    assert list(report) == ["2021-01-04", "2021-01-07"]
    assert "600001" not in str(report) and all(t["passed"] for t in report.values())
    (folder / "_COMMITTED").write_text("changed")
    with pytest.raises(ValueError, match="Corrupt"):
        probe.sample(tmp_path, [part], Source())
