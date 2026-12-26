"""End-to-end write path.

These lock the property that matters most about the kernel: there is exactly one
way for a byte to reach a published snapshot, and it goes through every gate.
"""
from __future__ import annotations

import pandas as pd
from kernel_fixtures import TRADING_DAYS, binding, daily_frame, publish_daily, service_with

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.ingestion import IngestionStatus
from qdata.providers import ProviderRegistry


def test_run_publishes_and_records_every_ledger(tmp_path):
    receipt = publish_daily(tmp_path)
    assert receipt.status is IngestionStatus.SUCCEEDED
    assert receipt.published_partitions == len(TRADING_DAYS)

    catalog = Catalog(tmp_path, read_only=True)
    with catalog.connect() as conn:
        runs = conn.execute("SELECT count(*) FROM ingestion_runs").fetchone()[0]
        tasks = conn.execute("SELECT count(*) FROM ingestion_tasks").fetchone()[0]
        attempts = conn.execute("SELECT count(*) FROM source_attempts").fetchone()[0]
        quality = conn.execute("SELECT count(*) FROM quality_results").fetchone()[0]
        raw = conn.execute("SELECT count(*) FROM raw_artifacts").fetchone()[0]
        pinned = conn.execute("SELECT count(*) FROM retention_refs").fetchone()[0]
    # Every one of these was zero before the write path was wired up.
    assert runs >= 1
    assert tasks == len(TRADING_DAYS) + 1  # daily days plus the calendar task
    assert attempts >= len(TRADING_DAYS)
    assert quality >= len(TRADING_DAYS) * 3  # raw + contract + dataset + publish
    assert raw >= len(TRADING_DAYS)
    assert pinned >= len(TRADING_DAYS)


def test_published_data_is_readable_through_the_client(tmp_path):
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery(
            "stock_daily",
            start=TRADING_DAYS[0],
            end=TRADING_DAYS[-1],
            columns=("symbol", "date", "close"),
        )
    )
    assert result.status is ResultStatus.COMPLETE
    assert len(result.data) == len(TRADING_DAYS) * 2
    assert result.provenance.source_ids == ("fixture.daily",)


def test_rerunning_the_same_plan_is_idempotent(tmp_path):
    first = publish_daily(tmp_path)
    second = publish_daily(tmp_path)
    first_versions = {(o.dataset, o.partition_value): o.version_id for o in first.outcomes if o.version_id}
    second_versions = {(o.dataset, o.partition_value): o.version_id for o in second.outcomes if o.version_id}
    # Same inputs, same content hash: a retry republishes, it does not duplicate.
    assert first_versions == second_versions


def test_contract_gate_blocks_duplicate_primary_keys(tmp_path):
    bad = pd.concat([daily_frame("2025-01-02"), daily_frame("2025-01-02")], ignore_index=True)
    service = service_with(tmp_path, {"stock_daily::fixture.daily": {"2025-01-02": bad}})
    receipt = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full"))

    assert receipt.status is IngestionStatus.FAILED
    assert "duplicate primary keys" in (receipt.outcomes[0].error or "")
    # Nothing was published, so the reader still sees no snapshot at all.
    assert Catalog(tmp_path, read_only=True).current_snapshot() is None


def test_failing_source_does_not_abort_the_run(tmp_path):
    class Exploding:
        def __init__(self, b):
            self.binding = b

        def fetch(self, request):
            if request.parameters["partition_value"] == "2025-01-03":
                raise RuntimeError("upstream 503")
            return type("R", (), {"data": daily_frame(request.parameters["partition_value"]),
                                  "raw": None, "error": None, "metadata": {}})()

        def capabilities(self):
            return (self.binding,)

    b = binding("stock_daily", "fixture.flaky")
    registry = ProviderRegistry({"fixture.flaky": Exploding(b)})
    from qdata.ingestion import IngestionService

    service = IngestionService(tmp_path, providers=registry)
    service.register_contracts()
    service.register_bindings([b])
    receipt = service.run(service.plan(["stock_daily"], start="2025-01-02", end="2025-01-03", mode="full"))

    assert receipt.status is IngestionStatus.PARTIAL
    assert receipt.published_partitions == 1
    failed = receipt.failed
    assert len(failed) == 1 and failed[0].partition_value == "2025-01-03"
    assert "upstream 503" in (failed[0].error or "")

    # The failure is queryable from the ledger, not only from the return value.
    with Catalog(tmp_path, read_only=True).connect() as conn:
        rows = conn.execute(
            "SELECT status, metadata_json FROM source_attempts WHERE status='FAILED'"
        ).fetchall()
    assert rows and "upstream 503" in rows[0][1]


def test_no_publish_keeps_the_current_pointer_untouched(tmp_path):
    publish_daily(tmp_path, days=TRADING_DAYS[:2], with_calendar=False)
    catalog = Catalog(tmp_path, read_only=True)
    before = catalog.current_snapshot()

    service = service_with(
        tmp_path, {"stock_daily::fixture.daily": {"2025-01-06": daily_frame("2025-01-06", close=99.0)}}
    )
    receipt = service.run(
        service.plan(["stock_daily"], start="2025-01-06", end="2025-01-06", mode="full"), publish=False
    )

    assert receipt.snapshot_id is not None and receipt.snapshot_id != before
    assert Catalog(tmp_path, read_only=True).current_snapshot() == before
    # Readers on "latest" cannot see the unpublished commit...
    latest = open_client(tmp_path).query(DataQuery("stock_daily", columns=("date",)))
    assert "2025-01-06" not in set(latest.data["date"].astype(str))
    # ...but a reader that pins the new snapshot explicitly can.
    pinned = open_client(tmp_path, snapshot=receipt.snapshot_id).query(
        DataQuery("stock_daily", columns=("date",))
    )
    assert "2025-01-06" in set(pinned.data["date"].astype(str))


def test_snapshot_inherits_untouched_partitions(tmp_path):
    publish_daily(tmp_path, days=TRADING_DAYS[:2], with_calendar=False)
    service = service_with(
        tmp_path, {"stock_daily::fixture.daily": {"2025-01-06": daily_frame("2025-01-06")}}
    )
    service.run(service.plan(["stock_daily"], start="2025-01-06", end="2025-01-06", mode="full"))

    result = open_client(tmp_path).query(DataQuery("stock_daily", columns=("date",)))
    # An incremental run must not shrink the published view to just its own day.
    assert set(result.data["date"].astype(str)) == {"2025-01-02", "2025-01-03", "2025-01-06"}


def test_incremental_mode_skips_already_published_partitions(tmp_path):
    publish_daily(tmp_path, days=TRADING_DAYS[:2], with_calendar=False)
    service = service_with(
        tmp_path, {"stock_daily::fixture.daily": {day: daily_frame(day) for day in TRADING_DAYS}}
    )
    plan = service.plan(["stock_daily"], start=TRADING_DAYS[0], end=TRADING_DAYS[-1], mode="incremental")
    planned = {t.partition_value for t in plan.tasks}
    assert planned == {"2025-01-04", "2025-01-05", "2025-01-06", "2025-01-07"}


def test_dry_run_writes_nothing(tmp_path):
    service = service_with(
        tmp_path, {"stock_daily::fixture.daily": {"2025-01-02": daily_frame("2025-01-02")}}
    )
    plan = service.plan(["stock_daily"], start="2025-01-02", end="2025-01-02", mode="full")
    receipt = service.run(plan, dry_run=True)
    assert receipt.status is IngestionStatus.PLANNED
    assert Catalog(tmp_path, read_only=True).current_snapshot() is None
