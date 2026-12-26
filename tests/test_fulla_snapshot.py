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


def test_inherit_untouched_year_and_fail_closed_on_corruption(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "daily/stock_daily"
    folder.mkdir(parents=True)

    def append(day):
        pd.DataFrame(
            {"symbol": ["000001.SZ"], "date": [pd.Timestamp(day)], "close": [12.3], "adjust": ["none"]}
        ).to_parquet(folder / f"{day}.parquet", index=False)

    append("2025-12-31")
    append("2026-12-23")
    first = snapshot.build(tmp_path, source, minimum=1)
    append("2026-12-24")
    last = snapshot.build(tmp_path, source, minimum=1)
    assert first != last
    parts = snapshot.read_manifest(tmp_path, last)["partitions"]
    assert parts[0] == snapshot.read_manifest(tmp_path, first)["partitions"][0]
    assert snapshot.verify(tmp_path, source, minimum=1)["rows"] == 3
    (tmp_path / parts[0]["path"] / "_COMMITTED").unlink()
    with pytest.raises(FileNotFoundError):
        snapshot.verify(tmp_path, source, minimum=1)


def test_disclosure_revisions_never_overwrite_history(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1]))
    from scripts.fulla_cycle import new_disclosures, validate_addition

    name = "financial_income"
    hist = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "report_date": [pd.Timestamp("2025-12-31")],
            "report_type": [1.0],
            "pub_date": [pd.Timestamp("2026-04-15")],
            "total_revenue": [120.0],
        }
    )
    hist.to_parquet(tmp_path / "2025.parquet")
    fresh = hist.assign(report_type="1", report_date="2025-12-31", pub_date="2026-04-15")
    assert new_disclosures(name, tmp_path, fresh).empty
    revision = fresh.assign(pub_date="2026-04-21", total_revenue=130.0)
    result = new_disclosures(name, tmp_path, pd.concat([fresh, revision]))
    assert result["total_revenue"].tolist() == [130.0]
    validate_addition(name, result)
    with pytest.raises(ValueError):
        validate_addition(name, pd.concat([revision, revision]))


def test_missing_operator_gate_before_publication():
    workflow = (Path(__file__).parents[1] / ".github/workflows/routine-data-update.yml").read_text()
    assert "|| true" not in workflow.split("Publish run summary")[0]
    assert "rclone check" in workflow
    assert workflow.index("rclone check") < workflow.index(
        'rclone copyto "${LOCAL_LAKE_DIR}/snapshots/CURRENT"'
    )
    assert "inputs.dry_run" in workflow


def test_zero_quotes_only_normalized_for_untraded_bonds(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1]))
    from scripts.fulla_cycle import fulla_sessions, validate_addition

    raw = pd.DataFrame(
        [{"ts_code": "bond", "open": 0.0, "high": 0.0, "low": 0.0, "close": 110.0, "vol": 0, "amount": 0}]
    )
    name = "convert_bond_hist"
    clean = fulla_sessions.transform(name, raw, "2026-12-25", None).assign(date="2026-12-25")
    assert clean[["open", "high", "low"]].isna().all().all()
    assert clean.close.iloc[0] == 110.0
    validate_addition(name, clean)
    traded = fulla_sessions.transform(name, raw.assign(vol=1), "2026-12-25", None)
    with pytest.raises(ValueError, match="non_positive"):
        validate_addition(name, traded.assign(date="2026-12-25"))


def test_conflicting_disclosures_do_not_poison_weekly_cycle(tmp_path, monkeypatch):
    from datetime import date
    from types import SimpleNamespace

    monkeypatch.syspath_prepend(str(Path(__file__).parents[1]))
    from scripts import fulla_cycle

    name = "financial_balance"
    folder = tmp_path / "quarterly" / name
    folder.mkdir(parents=True)
    frame = pd.DataFrame(
        {
            "symbol": ["s1", "s1", "s2"],
            "total_assets": [100, 200, 300],
            "report_date": "2026-09-30",
            "pub_date": "2026-12-25",
            "report_type": "1",
        }
    )
    frame.iloc[:1].assign(pub_date="2026-12-20").to_parquet(folder / "old.parquet")
    provider = SimpleNamespace(fetch=lambda req: SimpleNamespace(error=None, data=frame))
    monkeypatch.setattr(fulla_cycle, "WEEKLY_EXTRA_DATASETS", [name])
    first = fulla_cycle.weekly(tmp_path, date(2026, 12, 25), 1, provider)
    assert first[name] == {"appended": 1, "conflicting_rows_held": 2}
    second = fulla_cycle.weekly(tmp_path, date(2026, 12, 25), 1, provider)
    assert second[name]["appended"] == 0
