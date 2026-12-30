"""Coverage for portable writes, migrations and recovery of the local index."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
import pytest
from kernel_fixtures import calendar_frame, daily_frame

from qdata.catalog import Catalog
from qdata.ingestion import Materializer
from qdata.migration import compare_legacy, export_legacy_view, migrate_legacy, read_legacy
from qdata.providers.akshare_staging import is_trading_day
from qdata.storage import IncompleteVersionError


@pytest.mark.parametrize("granularity", ["year", "month"])
def test_incremental_revisions_and_upsert_only_changed_keys(tmp_path, granularity):
    src = tmp_path / "legacy/financial_income"
    src.mkdir(parents=True)
    root = tmp_path / "lake"
    old = pd.DataFrame(
        {
            "symbol": ["A"],
            "report_date": [20241231],
            "report_type": ["1"],
            "pub_date": [20250331],
            "net_profit": [10.0],
        }
    )
    old.to_parquet(src / "a.parquet")

    def migrate():
        return migrate_legacy(src.parent, root, granularity=granularity, incremental=True)

    first = migrate()
    assert first.snapshot_id
    old.assign(pub_date=20250401, net_profit=20.0).to_parquet(src / "b.parquet")
    result = migrate()
    assert result.skipped_files == 1 and result.datasets["financial_income"]["rows"] == 2
    old.assign(pub_date=20250401, net_profit=30.0).to_parquet(src / "b.parquet")
    result = migrate()
    current = Catalog(root, read_only=True).snapshot_partitions(result.snapshot_id, "financial_income")
    assert len(current) == 1
    frame = pd.read_parquet(Path(current[0]["path"]) / "data.parquet")
    assert sorted(frame.net_profit) == [10.0, 30.0]
    old.assign(net_profit=99.0).to_parquet(src / "a.parquet")
    diff = compare_legacy(legacy_root=src.parent, qdata_root=root)
    assert diff.diffs[0].common_rows == 2 and diff.diffs[0].field_mismatches == {"net_profit": 1}


def test_export_preserves_all_existing_shards_and_state_on_error(tmp_path):
    src = tmp_path / "legacy/stock_daily"
    src.mkdir(parents=True)
    for year in [2024, 2025]:
        daily_frame(f"{year}-01-02").to_parquet(src / f"{year}.parquet")
    root = tmp_path / "lake"
    sid = migrate_legacy(src.parent, root).snapshot_id
    out = tmp_path / "export"
    export_legacy_view(root, out)
    parts = Catalog(root, read_only=True).snapshot_partitions(sid, "stock_daily")
    victim = Path(parts[-1]["path"]) / "data.parquet"
    victim.write_bytes(b"truncated")
    target = out / "daily/stock_daily/2024.parquet"
    target.write_bytes(b"preserve")
    state = (out / ".export_state.json").read_bytes()
    with pytest.raises(IncompleteVersionError):
        export_legacy_view(root, out, incremental=False)
    assert target.read_bytes() == b"preserve" and (out / ".export_state.json").read_bytes() == state


def test_meta_flat_calendar_and_exact_dataset_names(tmp_path):
    src = tmp_path / "legacy/meta"
    src.mkdir(parents=True)
    cal = calendar_frame(["2025-01-01"]).assign(is_trading_day=False)
    cal.to_parquet(src / "trading_calendar.parquet")
    cal.to_parquet(src / "trading_calendar_extra.parquet")
    assert len(read_legacy(src, "trading_calendar")) == 1
    root = tmp_path / "lake"
    migrate_legacy(src.parent, root)
    export_legacy_view(root, tmp_path / "market_data")
    path = tmp_path / "market_data/meta/trading_calendar.parquet"
    assert path.exists() and not is_trading_day("2025-01-01", tmp_path)
    folder = path.with_suffix("")
    folder.mkdir()
    path.rename(folder / "all.parquet")
    assert not is_trading_day("2025-01-01", tmp_path)


def test_atomic_publication_and_cached_reader_during_write_batch(tmp_path):
    first = Catalog(tmp_path)
    second = Catalog(tmp_path)
    reader = Catalog(tmp_path, read_only=True)
    assert reader._can_use_duckdb()
    draft = first.create_snapshot([], publish=False)
    assert reader.current_snapshot() is None
    with first.batch():
        assert reader.snapshot_exists(draft)

    def run(pair):
        catalog, part = pair
        return catalog.create_snapshot(
            [{"dataset": "d", "partition_value": part, "version_id": "v", "path": part}],
            inherit_from="latest",
        )

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(run, [(first, "A"), (second, "B")]))
    now = reader.current_snapshot()
    assert reader.snapshot_partition_values(now, "d") == ["A", "B"]
    with pytest.raises(ValueError, match="baseline moved"):
        first.create_snapshot([], expected_current=None)
    with pytest.raises(FileExistsError):
        first.create_snapshot([], snapshot_id=now)
    assert reader.current_snapshot() == now


def test_upgrade_composite_key_and_rebuild_respects_current(tmp_path):
    cat = Catalog(tmp_path)
    with cat.write() as db:
        db.execute("DROP TABLE canonical_versions")
        db.execute("""CREATE TABLE canonical_versions (
        version_id VARCHAR PRIMARY KEY, dataset VARCHAR, partition_value VARCHAR, path VARCHAR,
        checksum VARCHAR, materialization_id VARCHAR,contract_version VARCHAR,created_at TIMESTAMP,
        metadata_json JSON)""")
        db.execute("INSERT INTO canonical_versions VALUES ('v','d','a','a','','','',NULL,'{}')")
        db.execute("INSERT INTO snapshot_partitions VALUES ('s','d','b','v','b')")
        db.execute("INSERT INTO canonical_partitions VALUES ('d','a','v',true),('d','b','v',true)")
    cat = Catalog(tmp_path)
    assert [Path(p["path"]).name for p in cat.active_partitions("d")] == ["a", "b"]
    mat = Materializer(tmp_path, cat)

    def write(key, close):
        info = mat.materialize("test", key, pd.DataFrame({"close": [close]}))
        return {
            "dataset": "test",
            "partition_value": key,
            "path": info["path"],
            "version_id": info["version_id"],
        }

    a, b = write("A", 1), write("B", 1)
    assert a["version_id"] == b["version_id"]
    first = cat.create_snapshot([a, b], snapshot_id="first")
    other = write("A", 2)
    assert len(cat.active_partitions("test")) == 2
    cat.create_snapshot([other], inherit_from=first, snapshot_id="second")
    cat.publish(first)
    cat.rebuild_from_snapshots()
    assert cat.active_partitions("test") == [a, b]
    cat.register_raw_artifact({"artifact_id": "x", "disputed": True})
    cat.register_raw_artifact({"artifact_id": "x"})
    assert cat.is_raw_pinned("x")
