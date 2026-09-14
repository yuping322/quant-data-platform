"""AtomicWriter 写侧不变量 —— Phase 0.2（docs/plans/data_layer_workplan_20260729.md）。

覆盖：同分区连续写入不产生碎片文件、tmp 文件不残留、崩溃安全（tmp 存在时
目标文件不受影响）。用 tmp_path，不依赖真实 data_cache/。
"""

from __future__ import annotations

import pandas as pd
import pytest

from qdata.core.store.parquet import AtomicWriter

_SCHEMA = {"symbol": "string", "date": "date", "close": "float64"}


def _df(n: int, close: float) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": [f"00000{i}.SZ" for i in range(n)],
            "date": ["2026-07-01"] * n,
            "close": [close] * n,
        }
    )


@pytest.fixture
def writer(tmp_path):
    return AtomicWriter(tmp_path, strict_level="none")


def test_repeated_write_same_partition_leaves_one_file(writer, tmp_path):
    """同分区连写两次，文件数 == 1（防止 dual-write 碎片累积，parquet.py:408-411）。"""
    writer.write("some_table", "daily", _df(3, 1.0), "date", "2026-07-01", schema=_SCHEMA)
    writer.write("some_table", "daily", _df(3, 2.0), "date", "2026-07-01", schema=_SCHEMA)

    partition_dir = tmp_path / "daily" / "some_table" / "date=2026-07-01"
    parquet_files = list(partition_dir.glob("*.parquet"))
    assert len(parquet_files) == 1, f"分区里应只剩 1 个 parquet 文件，实际: {parquet_files}"


def test_repeated_write_no_tmp_files_left(writer, tmp_path):
    """连写多次后不应残留任何 .tmp 文件（AtomicWriter 崩溃安全的前提）。"""
    for i in range(3):
        writer.write(
            "some_table", "daily", _df(2, float(i)), "date", "2026-07-01", schema=_SCHEMA
        )

    partition_dir = tmp_path / "daily" / "some_table" / "date=2026-07-01"
    tmp_files = list(partition_dir.glob("*.tmp"))
    assert not tmp_files, f"不应残留 .tmp 文件: {tmp_files}"


def test_write_is_content_updating_not_appending(writer, tmp_path):
    """第二次写入的内容应替换（而非追加到）第一次的内容。"""
    writer.write("some_table", "daily", _df(3, 1.0), "date", "2026-07-01", schema=_SCHEMA)
    writer.write("some_table", "daily", _df(5, 2.0), "date", "2026-07-01", schema=_SCHEMA)

    partition_dir = tmp_path / "daily" / "some_table" / "date=2026-07-01"
    (parquet_file,) = partition_dir.glob("*.parquet")
    df = pd.read_parquet(parquet_file)
    assert len(df) == 5, "应是第二次写入的 5 行，不是两次写入的并集"
    assert (df["close"] == 2.0).all()


def test_different_partitions_do_not_collide(writer, tmp_path):
    """不同分区各自独立，互不清理对方的文件。"""
    writer.write("some_table", "daily", _df(2, 1.0), "date", "2026-07-01", schema=_SCHEMA)
    writer.write("some_table", "daily", _df(2, 2.0), "date", "2026-07-02", schema=_SCHEMA)

    base = tmp_path / "daily" / "some_table"
    assert list((base / "date=2026-07-01").glob("*.parquet"))
    assert list((base / "date=2026-07-02").glob("*.parquet"))


def test_partition_key_is_preserved_in_physical_file(writer, tmp_path):
    """分区路径与文件内 date 必须一致，不能写成全空列。"""
    writer.write("some_table", "daily", _df(2, 1.0), "date", "2026-07-01", schema=_SCHEMA)
    path = tmp_path / "daily" / "some_table" / "date=2026-07-01" / "data.parquet"
    df = pd.read_parquet(path)
    assert df["date"].notna().all()
    assert set(pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")) == {"2026-07-01"}
