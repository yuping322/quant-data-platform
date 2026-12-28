"""Post-freeze deep data correctness audit regression & differential test suite.

Covers three audit rounds:
1. PIT & time semantics (reproduced filter-before-PIT bug, predicate pushdown proof,
   UTC vs Asia/Shanghai, YYYYMMDD/invalid dates, same-day multi-version tie-breaking,
   all_revisions+knowledge_time, causal adj_factor, and randomized differential testing
   against an independent pure-Python reference PIT oracle).
2. Storage, snapshot, and failure recovery (Manifest-First authority, DuckDB vs
   manifest-only parity, _COMMITTED/provenance integrity, concurrent write_version,
   rebuild_from_snapshots stale cleanup, incremental vs full, day/month/year layout
   equivalence, and empty-window missing trading day coverage).
3. Cross-path query combinations (projection, filters, order_by, limit, coverage).
"""
from __future__ import annotations

import concurrent.futures
import json
import random
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from kernel_fixtures import (
    calendar_frame,
    daily_frame,
    service_with,
)

from qdata.api import (
    DataQuery,
    Filter,
    InvalidQueryError,
    ResultStatus,
    open_client,
)
from qdata.catalog import CURRENT_POINTER_NAME, Catalog
from qdata.storage import COMMIT_MARKER, CanonicalStore, IncompleteVersionError
from qdata.time_utils import SHANGHAI_TZ
from qdata.transforms import apply_adjustment, as_of

# ---------------------------------------------------------------------------
# Independent reference PIT implementation (pure Python / ground-truth oracle)
# ---------------------------------------------------------------------------


def _ref_to_utc(value: Any) -> pd.Timestamp | None:
    if value is None or pd.isna(value):
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (pd.isna(value) or not value.is_integer()):
            return None
        iv = int(value)
        if not (19000101 <= iv <= 21991231):
            return None
        ts = pd.to_datetime(f"{iv:08d}", format="%Y%m%d", errors="coerce")
    else:
        ts = pd.to_datetime(value, errors="coerce")
    if pd.isna(ts):
        return None
    if ts.tzinfo is None:
        ts = ts.tz_localize(SHANGHAI_TZ)
    return ts.tz_convert("UTC")


def _ref_eval_filter(val: Any, op: str, target: Any) -> bool:
    if op == "is_null":
        is_na = val is None or pd.isna(val)
        return is_na if target in (None, True) else not is_na
    if val is None or pd.isna(val):
        return False
    if op == "eq":
        return bool(val == target)
    if op == "ne":
        return bool(val != target)
    if op == "lt":
        return bool(val < target)
    if op == "lte":
        return bool(val <= target)
    if op == "gt":
        return bool(val > target)
    if op == "gte":
        return bool(val >= target)
    if op == "in":
        return bool(val in set(target))
    if op == "between":
        return bool(target[0] <= val <= target[1])
    raise ValueError(op)


def reference_pit_query(
    rows: list[dict[str, Any]],
    *,
    business_key: tuple[str, ...],
    available_at: str,
    knowledge_time: Any,
    all_revisions: bool = False,
    instruments: tuple[str, ...] = (),
    start: Any = None,
    end: Any = None,
    business_time_field: str | None = "report_date",
    filters: tuple[Filter, ...] = (),
) -> list[dict[str, Any]]:
    """Independent ground-truth PIT oracle: ALWAYS select valid PIT versions FIRST, then filter."""
    kt_utc = _ref_to_utc(knowledge_time)
    assert kt_utc is not None

    # Step 1: Strictly select rows known at knowledge_time (valid available_at <= kt_utc).
    known_rows: list[tuple[pd.Timestamp, int, dict[str, Any]]] = []
    for idx, row in enumerate(rows):
        av_utc = _ref_to_utc(row.get(available_at))
        if av_utc is not None and av_utc <= kt_utc:
            known_rows.append((av_utc, idx, row))

    # Step 2: Select latest valid revision per business_key (unless all_revisions=True).
    if all_revisions:
        selected = [row for _, _, row in known_rows]
    else:
        latest_by_key: dict[tuple[Any, ...], tuple[pd.Timestamp, int, dict[str, Any]]] = {}
        for av_utc, idx, row in known_rows:
            bk = tuple(row.get(k) for k in business_key)
            prev = latest_by_key.get(bk)
            if prev is None or (av_utc, idx) > (prev[0], prev[1]):
                latest_by_key[bk] = (av_utc, idx, row)
        selected = [entry[2] for entry in latest_by_key.values()]

    # Step 3: Apply instrument, business time range, and business value filters AFTER PIT selection.
    out: list[dict[str, Any]] = []
    wanted_inst = {x.upper() for x in instruments}
    start_utc = _ref_to_utc(start) if start is not None else None
    end_utc = _ref_to_utc(end) if end is not None else None

    for row in selected:
        if wanted_inst and str(row.get("symbol", "")).upper() not in wanted_inst:
            continue
        if business_time_field and (start_utc is not None or end_utc is not None):
            bt_utc = _ref_to_utc(row.get(business_time_field))
            if bt_utc is None:
                continue
            if start_utc is not None and bt_utc < start_utc:
                continue
            if end_utc is not None and bt_utc > end_utc:
                continue
        if all(_ref_eval_filter(row.get(f.field), f.op, f.value) for f in filters):
            out.append(row)
    return out


# ---------------------------------------------------------------------------
# Round 1: PIT & Time Semantics
# ---------------------------------------------------------------------------


def _publish_income(tmp_path: Path, frame: pd.DataFrame, partition: str = "2024-12-31") -> Path:
    service = service_with(tmp_path, {"financial_income::fixture.income": {partition: frame}})
    receipt = service.run(
        service.plan(["financial_income"], start=partition, end=partition, mode="full")
    )
    assert receipt.published_partitions == 1
    return tmp_path


def test_reproduced_pit_filter_bug_superseded_report_must_not_reenter(tmp_path: Path) -> None:
    """Exact reproduced bug: 2025-04-20 profit=100 restated on 2025-08-30 to 90.

    At knowledge_time=2025-12-31:
    - no filter -> 90
    - net_profit > 95 -> EMPTY (must NOT return superseded 100!)
    """
    frame = pd.DataFrame(
        {
            "symbol": ["000001", "000001"],
            "report_date": ["2024-12-31", "2024-12-31"],
            "report_type": ["annual", "annual"],
            "pub_date": ["2025-04-20", "2025-08-30"],
            "net_profit": [100.0, 90.0],
        }
    )
    _publish_income(tmp_path, frame)
    client = open_client(tmp_path)

    # Without filter: returns 90.0
    unfiltered = client.query(
        DataQuery(
            "financial_income",
            instruments=("000001",),
            columns=("symbol", "report_date", "pub_date", "net_profit"),
            knowledge_time="2025-12-31",
        )
    )
    assert unfiltered.status is ResultStatus.COMPLETE
    assert unfiltered.data["net_profit"].tolist() == [90.0]

    # With net_profit > 95: must be EMPTY (not 100.0, and not falsely PARTIAL!)
    filtered = client.query(
        DataQuery(
            "financial_income",
            instruments=("000001",),
            columns=("symbol", "report_date", "pub_date", "net_profit"),
            filters=(Filter("net_profit", "gt", 95.0),),
            knowledge_time="2025-12-31",
        )
    )
    assert filtered.data.empty
    assert filtered.status is ResultStatus.EMPTY
    assert filtered.coverage.missing_instruments == ()

    # At knowledge_time=2025-05-01 (before restatement): net_profit > 95 returns 100.0
    before_restate = client.query(
        DataQuery(
            "financial_income",
            instruments=("000001",),
            columns=("symbol", "report_date", "pub_date", "net_profit"),
            filters=(Filter("net_profit", "gt", 95.0),),
            knowledge_time="2025-05-01",
        )
    )
    assert before_restate.status is ResultStatus.COMPLETE
    assert before_restate.data["net_profit"].tolist() == [100.0]


def test_all_revisions_with_knowledge_time_keeps_known_revisions_only(tmp_path: Path) -> None:
    """all_revisions=True + knowledge_time returns all revisions <= knowledge_time without dedup."""
    frame = pd.DataFrame(
        {
            "symbol": ["000001", "000001", "000001"],
            "report_date": ["2024-12-31", "2024-12-31", "2024-12-31"],
            "report_type": ["annual", "annual", "annual"],
            "pub_date": ["2025-04-20", "2025-08-30", "2026-01-15"],
            "net_profit": [100.0, 90.0, 85.0],
        }
    )
    _publish_income(tmp_path, frame)
    client = open_client(tmp_path)

    res = client.query(
        DataQuery(
            "financial_income",
            columns=("symbol", "pub_date", "net_profit"),
            knowledge_time="2025-12-31",
            all_revisions=True,
        )
    )
    assert res.status is ResultStatus.COMPLETE
    assert res.data["net_profit"].tolist() == [100.0, 90.0]


def test_pit_utc_vs_asia_shanghai_timezone_boundary() -> None:
    """UTC timestamps must be converted to Asia/Shanghai before comparing with naive China dates."""
    frame = pd.DataFrame(
        {
            "symbol": ["000001"],
            "report_date": ["2024-12-31"],
            "pub_date": ["2025-04-20"],  # naive Asia/Shanghai midnight = 2025-04-19T16:00:00Z
            "net_profit": [100.0],
        }
    )
    # 2025-04-19T15:59:59Z == 2025-04-19T23:59:59+08:00 -> BEFORE 2025-04-20 Shanghai
    before = as_of(
        frame,
        "2025-04-19T15:59:59Z",
        available_at="pub_date",
        business_key=("symbol", "report_date"),
    )
    assert before.empty

    # 2025-04-19T16:00:00Z == 2025-04-20T00:00:00+08:00 -> EXACT boundary
    exact = as_of(
        frame,
        "2025-04-19T16:00:00Z",
        available_at="pub_date",
        business_key=("symbol", "report_date"),
    )
    assert exact["net_profit"].tolist() == [100.0]

    # 2025-04-19T20:00:00Z == 2025-04-20T04:00:00+08:00 -> AFTER 2025-04-20 Shanghai
    after = as_of(
        frame,
        "2025-04-19T20:00:00Z",
        available_at="pub_date",
        business_key=("symbol", "report_date"),
    )
    assert after["net_profit"].tolist() == [100.0]


def test_pit_mixed_invalid_numeric_dates_never_corrupt_to_1970_epoch() -> None:
    """Invalid numeric dates (0, -1, 99999999) or mixed int/str must become NaT, never 1970."""
    # Numeric column with one invalid sentinel alongside valid YYYYMMDD
    num_frame = pd.DataFrame(
        {
            "symbol": ["A", "B", "C"],
            "report_date": ["2024-12-31"] * 3,
            "ann_date": [20250420, 0, 20250830],
            "val": [1.0, 2.0, 3.0],
        }
    )
    res_num = as_of(num_frame, 20250501, available_at="ann_date", business_key=("symbol", "report_date"))
    assert res_num["symbol"].tolist() == ["A"], "invalid 0 must not leak and 20250830 must not become 1970"

    # Mixed object column containing int YYYYMMDD, ISO string, and NaT/None
    obj_frame = pd.DataFrame(
        {
            "symbol": ["A", "A", "B"],
            "report_date": ["2024-12-31"] * 3,
            "ann_date": pd.Series([20250420, "2025-08-30", None], dtype=object),
            "val": [100.0, 90.0, 50.0],
        }
    )
    res_obj = as_of(obj_frame, "2025-05-01", available_at="ann_date", business_key=("symbol", "report_date"))
    assert res_obj["symbol"].tolist() == ["A"]
    assert res_obj["val"].tolist() == [100.0]

    # bool and arbitrary float knowledge_time rejected fail-closed
    with pytest.raises(ValueError, match="invalid knowledge_time"):
        as_of(num_frame, False, available_at="ann_date")
    with pytest.raises(ValueError, match="invalid knowledge_time"):
        as_of(num_frame, 3.14, available_at="ann_date")


def test_pit_same_day_multiple_versions_deterministic_tie_breaking() -> None:
    """Same-day multi-version rows break ties deterministically regardless of input row order."""
    base = pd.DataFrame(
        {
            "symbol": ["000001", "000001"],
            "report_date": ["2024-12-31", "2024-12-31"],
            "pub_date": ["2025-04-20", "2025-04-20"],
            "update_flag": [0, 1],
            "net_profit": [100.0, 92.0],
        }
    )
    forward = as_of(
        base, "2025-12-31", available_at="pub_date",
        business_key=("symbol", "report_date"), tie_breakers=("update_flag",),
    )
    reversed_df = as_of(
        base.iloc[::-1].reset_index(drop=True), "2025-12-31", available_at="pub_date",
        business_key=("symbol", "report_date"), tie_breakers=("update_flag",),
    )
    assert forward["net_profit"].tolist() == [92.0]
    assert reversed_df["net_profit"].tolist() == [92.0]


def test_detailed_financial_contracts_require_knowledge_time(tmp_path: Path) -> None:
    """income_detailed, balance_detailed, cashflow_detailed must enforce PIT policy."""
    for ds in ("income_detailed", "balance_detailed", "cashflow_detailed"):
        with pytest.raises(InvalidQueryError, match="point-in-time"):
            open_client(tmp_path).query(DataQuery(ds, columns=("symbol",)))


def test_adjustment_causal_backward_factor_does_not_leak_future_split() -> None:
    """Missing factor on query start must inherit prior factor, never bfill a future split factor."""
    # Stock had factor 1.0 on 2024-12-31, missing on 2025-01-02, split to 2.0 on 2025-01-05.
    prices = pd.DataFrame(
        {
            "symbol": ["000001", "000001"],
            "date": ["2025-01-02", "2025-01-05"],
            "close": [10.0, 5.0],
        }
    )
    factors = pd.DataFrame(
        {
            "symbol": ["000001", "000001"],
            "date": ["2024-12-31", "2025-01-05"],
            "adj_factor": [1.0, 2.0],
        }
    )
    adjusted, anchor = apply_adjustment(prices, factors, "hfq")
    assert anchor == "2024-12-31"
    # 2025-01-02 MUST use prior factor 1.0 (close=10.0), NOT future factor 2.0 (which would give 20.0)!
    assert adjusted["close"].tolist() == [10.0, 10.0]


def test_randomized_differential_pit_oracle(tmp_path: Path) -> None:
    """Differential test: DataClient.query vs independent pure-Python PIT oracle across 60 random cases."""
    rng = random.Random(20261228)
    symbols = ["000001", "000002", "600000", "600519"]
    report_dates = ["2023-12-31", "2024-06-30", "2024-12-31"]
    report_types = ["annual", "semi"]
    pub_pool = [
        "2024-03-15", "2024-04-20", "2024-08-15", "2024-10-30",
        "2025-03-28", "2025-04-20", "2025-08-30", "2025-11-10",
    ]

    # Generate multi-year, multi-revision dataset spanning 2023 and 2024 partitions.
    all_rows: list[dict[str, Any]] = []
    by_partition: dict[str, list[dict[str, Any]]] = {}
    for sym in symbols:
        for rdate in report_dates:
            for rtype in report_types:
                eligible_pubs = [p for p in pub_pool if p >= rdate]
                n_revs = rng.randint(1, min(4, len(eligible_pubs)))
                chosen_pubs = sorted(rng.sample(eligible_pubs, n_revs))
                for pub in chosen_pubs:
                    row = {
                        "symbol": sym,
                        "report_date": rdate,
                        "report_type": rtype,
                        "pub_date": pub,
                        "net_profit": float(rng.randint(-50, 200)),
                        "total_revenue": float(rng.randint(100, 1000)),
                    }
                    all_rows.append(row)
                    by_partition.setdefault(rdate, []).append(row)

    frames_by_part = {p: pd.DataFrame(rows) for p, rows in by_partition.items()}
    service = service_with(tmp_path, {"financial_income::fixture.income": frames_by_part})
    for part in sorted(frames_by_part):
        receipt = service.run(service.plan(["financial_income"], start=part, end=part, mode="full"))
        assert receipt.published_partitions == 1

    client = open_client(tmp_path)
    kt_pool = ["2024-01-01", "2024-04-20", "2024-09-01", "2025-04-20", "2025-06-01", "2025-12-31"]
    bk = ("symbol", "report_date", "report_type")

    for _ in range(60):
        kt = rng.choice(kt_pool)
        all_rev = rng.choice([False, False, True])
        inst = tuple(rng.sample(symbols, rng.randint(0, 2)))
        use_range = rng.choice([True, False])
        start = rng.choice(["2023-12-31", "2024-06-30"]) if use_range else None
        end = "2024-12-31" if use_range else None

        filters_list: list[Filter] = []
        if rng.random() < 0.7:
            filters_list.append(
                Filter("net_profit", rng.choice(["gt", "gte", "lt", "lte"]), float(rng.randint(-20, 150)))
            )
        if rng.random() < 0.4:
            filters_list.append(Filter("total_revenue", "between", (200.0, 800.0)))
        if rng.random() < 0.3:
            filters_list.append(Filter("report_type", "eq", rng.choice(report_types)))
        filters = tuple(filters_list)

        cols = rng.choice([
            ("symbol", "report_date", "report_type", "pub_date", "net_profit"),
            ("symbol", "net_profit"),
            (),
        ])

        expected_rows = reference_pit_query(
            all_rows,
            business_key=bk,
            available_at="pub_date",
            knowledge_time=kt,
            all_revisions=all_rev,
            instruments=inst,
            start=start,
            end=end,
            business_time_field="report_date",
            filters=filters,
        )

        res = client.query(
            DataQuery(
                "financial_income",
                instruments=inst,
                start=start,
                end=end,
                columns=cols,
                filters=filters,
                knowledge_time=kt,
                all_revisions=all_rev,
            )
        )

        # Compare exact row multisets on the projected columns.
        compare_cols = (
            list(cols) if cols else ["symbol", "report_date", "report_type", "pub_date", "net_profit"]
        )
        got_tuples = sorted(
            tuple(row[c] for c in compare_cols)
            for row in res.data[compare_cols].to_dict(orient="records")
        )
        exp_tuples = sorted(
            tuple(row[c] for c in compare_cols)
            for row in expected_rows
        )
        assert got_tuples == exp_tuples, (
            f"Differential mismatch for kt={kt}, all_rev={all_rev}, inst={inst}, "
            f"start={start}, end={end}, filters={filters}, cols={cols}"
        )


# ---------------------------------------------------------------------------
# Round 2: Storage, Snapshot, Failure Recovery & Cross-Path Consistency
# ---------------------------------------------------------------------------


def test_manifest_first_current_pointer_overrides_stale_duckdb(tmp_path: Path) -> None:
    """When snapshots/CURRENT advances (or rolls back), DuckDB-present and manifest-only clients agree."""
    service = service_with(
        tmp_path,
        {
            "trading_calendar::fixture.cal": {"2025-01-08": calendar_frame(["2025-01-02", "2025-01-03"])},
            "stock_daily::fixture.daily": {
                "2025-01-02": daily_frame("2025-01-02", close=10.0),
                "2025-01-03": daily_frame("2025-01-03", close=20.0),
            },
        },
    )
    service.run(service.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    r1 = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))
    r2 = service.run(service.plan(["stock_daily"], start="2025-01-03", end="2025-01-03", mode="incremental"))
    assert r1.snapshot_id and r2.snapshot_id and r1.snapshot_id != r2.snapshot_id

    # Simulate external CURRENT rollback to r1 while DuckDB still points to r2.
    (tmp_path / "snapshots" / CURRENT_POINTER_NAME).write_text(f"{r1.snapshot_id}\n", encoding="utf-8")

    with_duckdb = open_client(tmp_path).query(
        DataQuery("stock_daily", columns=("symbol", "date", "close"))
    )
    assert with_duckdb.snapshot_id == r1.snapshot_id

    # Remove DuckDB -> manifest-only client MUST return identical snapshot & data.
    (tmp_path / "catalog" / "qdata.duckdb").unlink()
    without_duckdb = open_client(tmp_path).query(
        DataQuery("stock_daily", columns=("symbol", "date", "close"))
    )
    assert without_duckdb.snapshot_id == with_duckdb.snapshot_id
    pd.testing.assert_frame_equal(with_duckdb.data, without_duckdb.data)


def test_committed_checksum_tampering_detected_and_downgrades_status(tmp_path: Path) -> None:
    """Corrupted _COMMITTED or tampered data.parquet must fail verify() and downgrade reads."""
    store = CanonicalStore(tmp_path)
    frame = daily_frame("2025-01-02", close=10.0)
    version = store.write_version("stock_daily", "2025-01-02", frame)
    vdir = Path(version["path"])
    assert store.is_complete(vdir)
    store.verify(vdir)

    # 1. Tamper data.parquet while leaving _COMMITTED intact -> verify() catches checksum mismatch
    orig_bytes = (vdir / "data.parquet").read_bytes()
    (vdir / "data.parquet").write_bytes(orig_bytes + b"corrupt")
    with pytest.raises(IncompleteVersionError, match="checksum mismatch"):
        store.verify(vdir)
    (vdir / "data.parquet").write_bytes(orig_bytes)

    # 2. Tamper _COMMITTED to mismatched checksum -> is_complete() immediately returns False
    (vdir / COMMIT_MARKER).write_text("000000000000000000000000deadbeef", encoding="utf-8")
    assert not store.is_complete(vdir)
    read = store.read_paths([str(vdir)])
    assert read.frame.empty
    assert len(read.missing) == 1


def test_concurrent_write_version_never_corrupts_committed_partition(tmp_path: Path) -> None:
    """Multiple concurrent writers publishing the same partition version succeed cleanly."""
    store = CanonicalStore(tmp_path)
    frame = daily_frame("2025-01-02", close=12.5)

    def _write(_: int) -> dict[str, str]:
        return store.write_version("stock_daily", "2025-01-02", frame)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_write, range(16)))

    version_ids = {r["version_id"] for r in results}
    assert len(version_ids) == 1
    store.verify(results[0]["path"])
    assert pd.read_parquet(Path(results[0]["path"]) / "data.parquet").shape == (2, 8)


def test_rebuild_from_snapshots_purges_stale_duckdb_rows(tmp_path: Path) -> None:
    """rebuild_from_snapshots() removes ghost snapshots deleted from snapshots/."""
    service = service_with(
        tmp_path,
        {"stock_daily::fixture.daily": {"2025-01-02": daily_frame("2025-01-02", close=10.0)}},
    )
    r1 = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))
    r2 = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))
    assert r1.snapshot_id and r2.snapshot_id

    # Delete r1 manifest on disk; rebuild must purge r1 from DuckDB.
    (tmp_path / "snapshots" / f"{r1.snapshot_id}.json").unlink()
    rebuilt = Catalog(tmp_path).rebuild_from_snapshots()
    assert rebuilt["snapshots"] == 1
    listed = {s["snapshot_id"] for s in Catalog(tmp_path, read_only=True).list_snapshots()}
    assert listed == {r2.snapshot_id}


def test_physical_partition_layout_and_incremental_vs_full_equivalence(tmp_path: Path) -> None:
    """Day full, year full, and year incremental layouts yield identical query results."""
    days = ("2025-01-02", "2025-01-03", "2025-01-06")
    frames = {
        "trading_calendar::fixture.cal": {"2025-01-08": calendar_frame(days, fetch_date="2025-01-08")},
        "stock_daily::fixture.daily": {
            "2025-01-02": daily_frame("2025-01-02", close=10.0),
            "2025-01-03": daily_frame("2025-01-03", close=11.0),
            "2025-01-06": daily_frame("2025-01-06", close=12.0),
        },
    }

    day_root = tmp_path / "day_full"
    s_day = service_with(day_root, frames)
    s_day.run(s_day.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    s_day.run(
        s_day.plan(["stock_daily"], start=days[0], end=days[-1], mode="full", partition_granularity="day")
    )

    yr_full_root = tmp_path / "year_full"
    s_yr_full = service_with(yr_full_root, frames)
    s_yr_full.run(s_yr_full.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    s_yr_full.run(
        s_yr_full.plan(
            ["stock_daily"], start=days[0], end=days[-1], mode="full", partition_granularity="year"
        )
    )

    yr_inc_root = tmp_path / "year_inc"
    s_yr_inc = service_with(yr_inc_root, frames)
    s_yr_inc.run(s_yr_inc.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    s_yr_inc.run(
        s_yr_inc.plan(
            ["stock_daily"], start=days[0], end=days[1], mode="incremental", partition_granularity="year"
        )
    )
    s_yr_inc.run(
        s_yr_inc.plan(
            ["stock_daily"], start=days[0], end=days[-1], mode="incremental", partition_granularity="year"
        )
    )

    q = DataQuery(
        "stock_daily",
        instruments=("000001", "600000"),
        start="2025-01-02",
        end="2025-01-06",
        columns=("symbol", "date", "close"),
        filters=(Filter("close", "gte", 11.0),),
        order_by=("date", "symbol"),
        limit=3,
    )
    r_day = open_client(day_root).query(q)
    r_yr_full = open_client(yr_full_root).query(q)
    r_yr_inc = open_client(yr_inc_root).query(q)

    assert r_day.status is ResultStatus.COMPLETE
    assert r_yr_full.status is ResultStatus.COMPLETE
    assert r_yr_inc.status is ResultStatus.COMPLETE
    pd.testing.assert_frame_equal(r_day.data, r_yr_full.data)
    pd.testing.assert_frame_equal(r_day.data, r_yr_inc.data)


def test_missing_trading_days_in_empty_window_reports_partial_not_empty(tmp_path: Path) -> None:
    """Requesting trading days known to calendar but absent from dataset must return PARTIAL."""
    service = service_with(
        tmp_path,
        {
            "trading_calendar::fixture.cal": {
                "2025-01-10": calendar_frame(
                    ["2025-01-02", "2025-01-03", "2025-01-06", "2025-01-07"],
                    fetch_date="2025-01-10",
                )
            },
            "stock_daily::fixture.daily": {
                "2025-01-02": daily_frame("2025-01-02", close=10.0),
                "2025-01-03": daily_frame("2025-01-03", close=11.0),
            },
        },
    )
    service.run(service.plan(["trading_calendar"], start="2025-01-10", end="2025-01-10", mode="full"))
    service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-03", mode="full"))

    # Query strictly the missing trading days (zero partitions pruned).
    res = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2025-01-06", end="2025-01-07", columns=("symbol", "close"))
    )
    assert res.data.empty
    assert res.status is ResultStatus.PARTIAL
    assert res.coverage.method == "calendar"
    assert res.coverage.missing_partitions == ("2025-01-06", "2025-01-07")


def test_limit_does_not_falsely_mark_present_instruments_as_missing(tmp_path: Path) -> None:
    """Applying limit=1 across two present instruments must remain COMPLETE, not PARTIAL."""
    service = service_with(
        tmp_path,
        {
            "trading_calendar::fixture.cal": {"2025-01-08": calendar_frame(["2025-01-02"])},
            "stock_daily::fixture.daily": {"2025-01-02": daily_frame("2025-01-02", close=10.0)},
        },
    )
    service.run(service.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))

    res = open_client(tmp_path).query(
        DataQuery(
            "stock_daily",
            instruments=("000001", "600000"),
            start="2025-01-02",
            end="2025-01-02",
            columns=("symbol", "close"),
            order_by=("symbol",),
            limit=1,
        )
    )
    assert len(res.data) == 1
    assert res.status is ResultStatus.COMPLETE
    assert res.coverage.missing_instruments == ()


def test_snapshot_manifest_and_provenance_consistency(tmp_path: Path) -> None:
    """Committed manifest partitions, provenance.json, and repeated queries are consistent."""
    service = service_with(
        tmp_path,
        {"stock_daily::fixture.daily": {"2025-01-02": daily_frame("2025-01-02", close=10.0)}},
    )
    receipt = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))
    assert receipt.snapshot_id

    manifest = json.loads(
        (tmp_path / "snapshots" / f"{receipt.snapshot_id}.json").read_text(encoding="utf-8")
    )
    assert manifest["snapshot_id"] == receipt.snapshot_id
    assert manifest["status"] == "COMMITTED"
    for part in manifest["partitions"]:
        vdir = tmp_path / part["path"]
        prov = json.loads((vdir / "provenance.json").read_text(encoding="utf-8"))
        committed = (vdir / COMMIT_MARKER).read_text(encoding="utf-8").strip()
        assert prov["version_id"] == part["version_id"]
        assert prov["checksum"] == committed

    client = open_client(tmp_path).snapshot(receipt.snapshot_id)
    q = DataQuery("stock_daily", columns=("symbol", "date", "close"))
    r1 = client.query(q)
    r2 = client.query(q)
    pd.testing.assert_frame_equal(r1.data, r2.data)
    assert r1.provenance == r2.provenance
