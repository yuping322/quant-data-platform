"""The write path.

Every published byte travels this route and no other:

    plan -> provider fetch -> raw artifact -> raw gate -> normalize
         -> deterministic merge -> contract gate -> dataset gate
         -> materialize -> publish gate -> atomic snapshot commit

Supports daily (``YYYY-MM-DD``), monthly (``YYYY-MM``), and yearly (``YYYY``)
partition granularities.  For coarse granularities, newly fetched trading days
are merge-upserted into the current bucket partition so historical days in the
same month/year remain immutable and intact while keeping file counts small for
cloud-synced stores (e.g. Google Drive / rclone).
"""

from __future__ import annotations

import logging
import uuid
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Literal

import pandas as pd

from qdata.api.coverage import CALENDAR_DATASET, CoverageResolver
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS, ContractRegistry
from qdata.providers import (
    Provider,
    ProviderBinding,
    ProviderRegistry,
    ProviderRequest,
    SourcePolicy,
    merge_sources,
)
from qdata.quality import GateResult, QualityLedger, contract_gate, dataset_gate, publish_gate, raw_gate
from qdata.storage import CanonicalStore, normalize_root_path
from qdata.time_utils import parse_shanghai_series, utc_now

from .materializer import Materializer
from .plan import IngestionPlan, IngestionStatus, IngestionTask
from .raw import RawArtifactStore

logger = logging.getLogger(__name__)

Granularity = Literal["day", "month", "year"]

_UNIT_SCALES = {
    "percent_to_ratio": 0.01,
    "lots_to_shares": 100.0,
    "thousand_to_yuan": 1000.0,
    "ten_thousand_to_units": 10000.0,
    "million_to_yuan": 1000000.0,
}


@dataclass
class TaskOutcome:
    task_id: str
    dataset: str
    partition_value: str
    status: IngestionStatus
    rows: int = 0
    version_id: str | None = None
    path: str | None = None
    source_ids: tuple[str, ...] = ()
    conflicts: int = 0
    gates: list[GateResult] = field(default_factory=list)
    error: str | None = None


@dataclass
class IngestionReceipt:
    run_id: str
    status: IngestionStatus
    snapshot_id: str | None = None
    outcomes: list[TaskOutcome] = field(default_factory=list)
    published_partitions: int = 0

    @property
    def failed(self) -> list[TaskOutcome]:
        return [o for o in self.outcomes if o.status is IngestionStatus.FAILED]

    def summary(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status.value,
            "snapshot_id": self.snapshot_id,
            "tasks": len(self.outcomes),
            "published_partitions": self.published_partitions,
            "failed": [
                {"dataset": o.dataset, "partition": o.partition_value, "error": o.error}
                for o in self.failed
            ],
            "partial": [
                {"dataset": o.dataset, "partition": o.partition_value, "error": o.error}
                for o in self.outcomes if o.status is IngestionStatus.PARTIAL
            ],
            "rows": sum(o.rows for o in self.outcomes),
            "conflicts": sum(o.conflicts for o in self.outcomes),
        }


def _bucket_value(day: str, granularity: str) -> str:
    if granularity == "year":
        return day[:4]
    if granularity == "month":
        return day[:7]
    return day


def _extract_day_set(frame: pd.DataFrame | None, col: str | None) -> set[str]:
    if frame is None or frame.empty or not col or col not in frame.columns:
        return set()
    parsed = parse_shanghai_series(frame[col], errors="coerce").dropna()
    return {ts.strftime("%Y-%m-%d") for ts in parsed}


class IngestionService:
    def __init__(
        self,
        root: str | Path,
        *,
        contracts: ContractRegistry | None = None,
        providers: ProviderRegistry | None = None,
        catalog: Catalog | None = None,
    ):
        self.root = normalize_root_path(root)
        self.contracts = contracts or DEFAULT_CONTRACTS
        self.providers = providers or ProviderRegistry()
        self.catalog = catalog or Catalog(self.root)
        self.store = CanonicalStore(self.root)
        self.raw = RawArtifactStore(self.root)
        self.materializer = Materializer(self.root, self.catalog)
        self.ledger = QualityLedger(self.catalog)
        # raw artifacts to pin once the run's snapshot is committed
        self._pin_candidates: dict[str, list[str]] = {}

    # ------------------------------------------------------------------ planning

    def register_bindings(self, bindings: Iterable[ProviderBinding]) -> None:
        with self.catalog.batch():
            for binding in bindings:
                self.catalog.register_source(binding)

    def register_contracts(self) -> None:
        with self.catalog.batch():
            for contract in self.contracts.list():
                self.catalog.register_contract(contract)

    def plan(
        self,
        datasets: Sequence[str],
        *,
        start: str | date | None = None,
        end: str | date | None = None,
        mode: str = "incremental",
        run_id: str | None = None,
        partition_granularity: Granularity | None = None,
        instruments: Sequence[str] = (),
    ) -> IngestionPlan:
        """Expand datasets and a date range into ingestion tasks."""
        rid = run_id or f"run_{utc_now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}"
        current = self.catalog.current_snapshot()
        tasks: list[IngestionTask] = []
        scope = {"instruments": list(instruments)} if instruments else {}
        for name in datasets:
            contract = self.contracts.get_or_none(name)
            if contract is None:
                raise KeyError(f"Unknown dataset: {name}")
            bindings = [b.source_id for b in self._policy(name).bindings]
            eff_granularity = partition_granularity or contract.partition_granularity
            if eff_granularity == "all" or not contract.partition_spec:
                eff_granularity = "day"
            partitions = self._partitions_for(contract, start, end)
            existing = set(self.catalog.snapshot_partition_values(current, name)) if current else set()

            if contract.partition_spec and eff_granularity in ("year", "month"):
                buckets: dict[str, list[str]] = defaultdict(list)
                for day in partitions:
                    buckets[_bucket_value(day, eff_granularity)].append(day)
                for bucket, days in sorted(buckets.items()):
                    target_days = days
                    if mode == "incremental" and bucket in existing:
                        prev_days = self._existing_bucket_dates(
                            name, bucket, contract.partition_spec
                        )
                        target_days = [d for d in days if d not in prev_days]
                        if not target_days:
                            continue
                    tasks.append(
                        IngestionTask(
                            task_id=f"{rid}:{name}:{bucket}",
                            dataset=name,
                            partition_value=bucket,
                            source_ids=tuple(bindings),
                            checkpoint={
                                "mode": mode,
                                "granularity": eff_granularity,
                                "dates": target_days,
                                **scope,
                            },
                        )
                    )
            else:
                for value in partitions:
                    if mode == "incremental" and value in existing:
                        continue
                    tasks.append(
                        IngestionTask(
                            task_id=f"{rid}:{name}:{value}",
                            dataset=name,
                            partition_value=value,
                            source_ids=tuple(bindings),
                            checkpoint={"mode": mode, "granularity": "day", **scope},
                        )
                    )
        return IngestionPlan(
            run_id=rid,
            tasks=tuple(tasks),
            metadata={
                "mode": mode,
                "start": str(start),
                "end": str(end),
                "granularity": partition_granularity or "contract",
                **scope,
            },
        )

    def _existing_bucket_dates(self, dataset: str, bucket: str, partition_col: str) -> set[str]:
        current = self.catalog.current_snapshot()
        if not current:
            return set()
        parts = [
            p
            for p in self.catalog.snapshot_partitions(current, dataset)
            if str(p["partition_value"]) == str(bucket)
        ]
        if not parts:
            return set()
        read = self.store.read_paths([p["path"] for p in parts], columns=(partition_col,))
        return _extract_day_set(read.frame, partition_col)

    def _partitions_for(self, contract: Any, start: Any, end: Any) -> list[str]:
        """Partitions a run should attempt for a date range.

        Daily market datasets are planned against the published trading calendar
        when one exists.  Planning every calendar day instead would schedule
        weekends, fail on them, and report a healthy run as PARTIAL forever.
        """
        if not contract.partition_spec:
            return ["all"]
        if start is None or end is None:
            raise ValueError(
                f"{contract.name} is partitioned by {contract.partition_spec}; start and end are required"
            )
        lo, hi = pd.Timestamp(start), pd.Timestamp(end)
        calendar = self._trading_days()
        if calendar and contract.partition_spec == "date" and contract.name != CALENDAR_DATASET:
            cal_lo, cal_hi = pd.Timestamp(calendar[0]), pd.Timestamp(calendar[-1])
            days = [d for d in calendar if lo <= pd.Timestamp(d) <= hi]
            if days:
                return days
            # When the requested range lies inside the published calendar span and
            # has zero trading days (weekends / holidays), return an empty plan so
            # incremental runs stay idempotent instead of failing on non-trading days.
            if lo >= cal_lo and hi <= cal_hi:
                return []
        return [d.strftime("%Y-%m-%d") for d in pd.date_range(lo, hi, freq="D")]

    def _trading_days(self) -> tuple[str, ...]:
        current = self.catalog.current_snapshot()
        if not current:
            return ()
        return CoverageResolver(self.catalog, self.store).trading_days(current) or ()

    def _policy(self, dataset: str) -> SourcePolicy:
        declared = self.catalog.bindings_for(dataset)
        bindings = []
        for row in declared:
            payload = dict(row["binding"])
            payload.pop("valid_from", None)
            payload.pop("valid_to", None)
            for key in ("field_map", "converters"):
                payload[key] = dict(payload.get(key) or {})
            for key in ("supported_markets", "supported_fields"):
                payload[key] = tuple(payload.get(key) or ())
            bindings.append(ProviderBinding(**payload))
        return SourcePolicy(tuple(bindings))

    # ------------------------------------------------------------------- running

    def run(self, plan: IngestionPlan, *, publish: bool = True, dry_run: bool = False) -> IngestionReceipt:
        if dry_run:
            return IngestionReceipt(
                run_id=plan.run_id,
                status=IngestionStatus.PLANNED,
                outcomes=[
                    TaskOutcome(t.task_id, t.dataset, t.partition_value or "all", IngestionStatus.PLANNED)
                    for t in plan.tasks
                ],
            )
        scoped = bool(plan.metadata.get("instruments") or plan.metadata.get("source_snapshot"))
        if scoped and publish and self.catalog.current_snapshot():
            raise ValueError("Use a fresh root or --no-publish for scoped imports")
        self.catalog.record_run(plan.run_id, IngestionStatus.RUNNING.value, plan.metadata)
        # Merged buckets must still be based on the active snapshot when
        # committed. Independent partitions can inherit the latest under lock.
        coarse = any(t.checkpoint.get("granularity") in ("month", "year") for t in plan.tasks)
        base = self.catalog.current_snapshot() if coarse else "latest"
        if scoped and publish:
            base = None  # compare-and-swap against the empty destination checked above
        outcomes: list[TaskOutcome] = []
        published: list[dict[str, Any]] = []
        for task in plan.tasks:
            # One batch per task: ledger writes share a handle, and readers are
            # locked out for a task rather than for the whole run.
            with self.catalog.batch():
                outcome = self._run_task(plan.run_id, task)
            outcomes.append(outcome)
            if not outcome.version_id:
                self._pin_candidates.pop(task.task_id, None)
            if outcome.version_id and outcome.path:
                published.append(
                    {
                        "dataset": outcome.dataset,
                        "partition_value": outcome.partition_value,
                        "version_id": outcome.version_id,
                        "path": outcome.path,
                    }
                )

        status = self._roll_up(outcomes)
        snapshot_id = None
        if published:
            snapshot_id = self.catalog.create_snapshot(
                published,
                metadata={"run_id": plan.run_id, "status": status.value, **plan.metadata},
                publish=publish,
                inherit_from=base,
                expected_current=base,
            )
            for outcome in outcomes:
                if outcome.version_id:
                    self._pin_raw(outcome, snapshot_id)
        self.catalog.record_run(plan.run_id, status.value, {"snapshot_id": snapshot_id, **plan.metadata})
        return IngestionReceipt(plan.run_id, status, snapshot_id, outcomes, len(published))

    @staticmethod
    def _roll_up(outcomes: list[TaskOutcome]) -> IngestionStatus:
        if not outcomes:
            return IngestionStatus.SUCCEEDED
        if all(o.status is IngestionStatus.SUCCEEDED for o in outcomes):
            return IngestionStatus.SUCCEEDED
        if any(o.status in (IngestionStatus.SUCCEEDED, IngestionStatus.PARTIAL) for o in outcomes):
            return IngestionStatus.PARTIAL
        return IngestionStatus.FAILED

    def _run_task(self, run_id: str, task: IngestionTask) -> TaskOutcome:
        partition = task.partition_value or "all"
        contract = self.contracts.get(task.dataset)
        outcome = TaskOutcome(task.task_id, task.dataset, partition, IngestionStatus.RUNNING)
        self.catalog.record_task(
            task_id=task.task_id,
            run_id=run_id,
            dataset=task.dataset,
            status=IngestionStatus.RUNNING.value,
            checkpoint=task.checkpoint,
        )
        try:
            granularity = str(task.checkpoint.get("granularity") or "day")
            target_dates = list(task.checkpoint.get("dates") or ())
            if granularity in ("year", "month") and target_dates:
                return self._run_coarse_task(run_id, task, contract, partition, target_dates, outcome)

            frames, raw_hashes, source_ids = self._collect(run_id, task, contract, outcome)
            if not frames:
                outcome.status = IngestionStatus.FAILED
                outcome.error = outcome.error or "no source produced usable data"
                self.catalog.record_task(
                    task_id=task.task_id,
                    run_id=run_id,
                    dataset=task.dataset,
                    status=outcome.status.value,
                    error={"message": outcome.error},
                )
                return outcome

            merged = merge_sources(frames, tuple(contract.storage_key))
            return self._validate_and_materialize(
                run_id, task, contract, partition, merged.data, merged.duplicates,
                merged.conflicts, merged.field_state, raw_hashes, source_ids, outcome,
                previous=self._previous_frame(task.dataset, partition),
            )
        except Exception as exc:  # a task failure must never abort the run
            logger.exception("Ingestion task %s (%s/%s) failed", task.task_id, task.dataset, partition)
            outcome.status = IngestionStatus.FAILED
            outcome.error = f"{type(exc).__name__}: {exc}"
            self.catalog.record_task(
                task_id=task.task_id,
                run_id=run_id,
                dataset=task.dataset,
                status=outcome.status.value,
                error={"message": outcome.error},
            )
            return outcome

    def _run_coarse_task(
        self,
        run_id: str,
        task: IngestionTask,
        contract: Any,
        bucket: str,
        target_dates: list[str],
        outcome: TaskOutcome,
    ) -> TaskOutcome:
        """Fetch each target day in a coarse bucket and merge-upsert into the existing shard."""
        all_new_frames: list[pd.DataFrame] = []
        raw_hashes: set[str] = set()
        source_ids: set[str] = set()
        total_conflicts: list[dict[str, Any]] = []
        duplicates: dict[str, int] = defaultdict(int)
        field_states: list[pd.DataFrame] = []
        day_errors: list[str] = []

        for day in target_dates:
            sub_task = IngestionTask(
                task_id=task.task_id,
                dataset=task.dataset,
                partition_value=day,
                source_ids=task.source_ids,
                checkpoint=task.checkpoint,
            )
            frames, day_hashes, day_sources = self._collect(run_id, sub_task, contract, outcome)
            if not frames:
                day_errors.append(f"{day}: {outcome.error or 'no usable rows'}")
                outcome.error = None
                continue
            merged_day = merge_sources(frames, tuple(contract.storage_key))
            if merged_day.data.empty:
                day_errors.append(f"{day}: missing storage key")
                continue
            total_conflicts.extend(merged_day.conflicts)
            for src_id, count in merged_day.duplicates.items():
                duplicates[src_id] += count
            all_new_frames.append(merged_day.data)
            raw_hashes |= day_hashes
            source_ids |= day_sources
            field_states.append(merged_day.field_state)

        if day_errors:
            outcome.error = "; ".join(day_errors)
            outcome.status = IngestionStatus.PARTIAL if all_new_frames else IngestionStatus.FAILED
        if not all_new_frames or (day_errors and not contract.quality_policy.publish_on_partial):
            self.catalog.record_task(
                task_id=task.task_id,
                run_id=run_id,
                dataset=task.dataset,
                status=outcome.status.value,
                error={"message": outcome.error},
            )
            return outcome

        new_data = pd.concat(all_new_frames, ignore_index=True)
        field_state = pd.concat(field_states, ignore_index=True)
        previous = self._previous_frame(task.dataset, bucket)
        combined = new_data
        if previous is not None and not previous.empty:
            date_fields = {f.name for f in contract.fields if f.dtype == "date"}
            prev_aligned = previous.copy()
            new_aligned = new_data.copy()
            datetime_fields = {f.name for f in contract.fields if f.dtype in ("datetime", "timestamp")}
            for col in contract.storage_key:
                if col in datetime_fields:
                    continue
                if col in date_fields or col == "date" or col.endswith("_date"):
                    if col in prev_aligned.columns:
                        parsed_prev = parse_shanghai_series(prev_aligned[col], errors="coerce")
                        has_time = (parsed_prev.dropna().dt.time != pd.Timestamp("00:00:00").time()).any()
                        if not has_time:
                            prev_aligned[col] = parsed_prev.dt.strftime("%Y-%m-%d")
                    if col in new_aligned.columns:
                        parsed_new = parse_shanghai_series(new_aligned[col], errors="coerce")
                        has_time = (parsed_new.dropna().dt.time != pd.Timestamp("00:00:00").time()).any()
                        if not has_time:
                            new_aligned[col] = parsed_new.dt.strftime("%Y-%m-%d")
            combined = pd.concat([prev_aligned, new_aligned], ignore_index=True)
            key = [k for k in contract.storage_key if k in combined.columns]
            if key:
                combined = combined.drop_duplicates(subset=key, keep="last").reset_index(drop=True)

            previous_state = self._previous_state(task.dataset, bucket)
            if previous_state is not None and set(key) <= set(previous_state):
                for col in set(key) & date_fields:
                    previous_state[col] = parse_shanghai_series(previous_state[col]).dt.strftime("%Y-%m-%d")
                # Replaced rows must not keep stale cell provenance.
                refreshed = pd.MultiIndex.from_frame(new_aligned[key])
                carried = ~pd.MultiIndex.from_frame(previous_state[key]).isin(refreshed)
                field_state = pd.concat([previous_state.loc[carried], field_state], ignore_index=True)

        return self._validate_and_materialize(
            run_id, task, contract, bucket, combined, dict(duplicates),
            total_conflicts, field_state, raw_hashes, source_ids, outcome,
            previous=previous,
            allow_growth=True,
        )

    def _validate_and_materialize(
        self,
        run_id: str,
        task: IngestionTask,
        contract: Any,
        partition: str,
        data: pd.DataFrame,
        duplicates: dict[str, int],
        conflicts: list[dict[str, Any]],
        field_state: pd.DataFrame | None,
        raw_hashes: set[str],
        source_ids: set[str],
        outcome: TaskOutcome,
        *,
        previous: pd.DataFrame | None,
        allow_growth: bool = False,
    ) -> TaskOutcome:
        for conflict in conflicts:
            self.catalog.record_conflict(
                dataset=task.dataset,
                partition_value=partition,
                primary_key=conflict.get("keys", {}),
                fields=conflict,
            )
        outcome.conflicts = len(conflicts)

        required = tuple(
            sorted({f.name for f in contract.fields if f.required} | set(contract.storage_key))
        )
        nullable = tuple(contract.metadata.get("nullable_pk_cols", ()))
        gate = contract_gate(
            data,
            nullable_pk_cols=nullable,
            required=required,
            primary_key=tuple(contract.storage_key),
            source_duplicates=duplicates,
            table=task.dataset,
        )
        outcome.gates.append(gate)
        self._record_gate(run_id, task.dataset, partition, gate)
        if not gate.passed:
            outcome.status = IngestionStatus.FAILED
            outcome.error = "; ".join(gate.reasons)
            self.catalog.record_task(
                task_id=task.task_id,
                run_id=run_id,
                dataset=task.dataset,
                status=outcome.status.value,
                error={"gate": "contract", "reasons": list(gate.reasons)},
            )
            return outcome

        gate = dataset_gate(
            data,
            partition_field=contract.partition_spec,
            allow_null_partition=contract.partition_spec in nullable,
        )
        outcome.gates.append(gate)
        self._record_gate(run_id, task.dataset, partition, gate)
        if not gate.passed:
            outcome.status = IngestionStatus.FAILED
            outcome.error = "; ".join(gate.reasons)
            self.catalog.record_task(
                task_id=task.task_id,
                run_id=run_id,
                dataset=task.dataset,
                status=outcome.status.value,
                error={"gate": "dataset", "reasons": list(gate.reasons)},
            )
            return outcome

        gate = publish_gate(
            data,
            previous,
            max_row_change=contract.quality_policy.max_row_change,
            allow_growth=allow_growth,
        )
        outcome.gates.append(gate)
        self._record_gate(run_id, task.dataset, partition, gate)
        if not gate.passed and not contract.quality_policy.publish_on_partial:
            outcome.status = IngestionStatus.FAILED
            outcome.error = "; ".join(gate.reasons)
            self.catalog.record_task(
                task_id=task.task_id,
                run_id=run_id,
                dataset=task.dataset,
                status=outcome.status.value,
                error={"gate": "publish", "reasons": list(gate.reasons)},
            )
            return outcome

        result = self.materializer.materialize(
            task.dataset,
            partition,
            data,
            contract_version=contract.version,
            raw_hashes=tuple(sorted(raw_hashes)),
            provenance={"run_id": run_id, "source_ids": sorted(source_ids), "task_id": task.task_id},
            field_state=field_state,
        )
        if outcome.status is not IngestionStatus.PARTIAL:
            outcome.status = IngestionStatus.SUCCEEDED
        outcome.rows = len(data)
        outcome.version_id = result["version_id"]
        outcome.path = result["path"]
        outcome.source_ids = tuple(sorted(source_ids))
        self.catalog.record_task(
            task_id=task.task_id,
            run_id=run_id,
            dataset=task.dataset,
            status=outcome.status.value,
            checkpoint={
                "version_id": outcome.version_id,
                "rows": outcome.rows,
                "raw": sorted(raw_hashes),
            },
            error={"message": outcome.error} if outcome.error else None,
        )
        return outcome

    def _collect(
        self, run_id: str, task: IngestionTask, contract: Any, outcome: TaskOutcome
    ) -> tuple[list[tuple[ProviderBinding, pd.DataFrame]], set[str], set[str]]:
        """Fetch from every configured source; capture raw before interpreting it."""
        policy = self._policy(task.dataset)
        frames: list[tuple[ProviderBinding, pd.DataFrame]] = []
        raw_hashes: set[str] = set()
        source_ids: set[str] = set()
        errors: list[str] = []
        for binding in policy.ordered():
            if binding.role == "verification":
                continue  # verification sources are compared, never published
            provider: Provider | None = self.providers.get(binding.source_id)
            attempt_id = uuid.uuid4().hex
            if provider is None:
                self.catalog.record_attempt(
                    attempt_id=attempt_id,
                    task_id=task.task_id,
                    source_id=binding.source_id,
                    status="UNSUPPORTED",
                    metadata={"reason": "no provider registered"},
                )
                continue
            instruments = tuple(task.checkpoint.get("instruments", ()))
            params: dict[str, Any] = {"partition_value": task.partition_value}
            if "source_snapshot" in task.checkpoint:
                params["source_snapshot"] = task.checkpoint["source_snapshot"]
            if instruments:
                params["instruments"] = list(instruments)
            if contract.partition_spec == "report_date" and binding.provider_family == "tushare":
                params["report_period"] = task.partition_value
            request = ProviderRequest(
                dataset=task.dataset,
                instruments=instruments,
                start=task.partition_value,  # type: ignore[arg-type]
                end=task.partition_value,  # type: ignore[arg-type]
                parameters=params,
                request_id=f"{task.task_id}:{binding.source_id}",
            )
            try:
                response = provider.fetch(request)
            except Exception as exc:
                logger.warning(
                    "Provider %s failed for %s/%s: %s",
                    binding.source_id,
                    task.dataset,
                    task.partition_value,
                    exc,
                )
                self.catalog.record_attempt(
                    attempt_id=attempt_id,
                    task_id=task.task_id,
                    source_id=binding.source_id,
                    status="FAILED",
                    metadata={"error": f"{type(exc).__name__}: {exc}"},
                )
                errors.append(f"{binding.source_id}: {exc}")
                continue

            manifest = self.raw.capture(
                source_id=binding.source_id,
                dataset=task.dataset,
                request_id=request.request_id,
                attempt_id=attempt_id,
                request_params=request.parameters,
                response=response.data if response.data is not None else response.raw,
                error=response.error,
                endpoint=binding.endpoint,
                sdk_version=binding.version,
            )
            self.catalog.register_raw_artifact(manifest)
            gate = raw_gate(
                row_count=manifest.get("row_count"),
                sha256=manifest.get("sha256"),
                schema_fingerprint=manifest.get("schema_fingerprint"),
                error=response.error,
            )
            self._record_gate(
                run_id,
                task.dataset,
                task.partition_value,
                gate,
                artifact=manifest["artifact_id"],
            )
            if not gate.passed:
                self.catalog.record_attempt(
                    attempt_id=attempt_id,
                    task_id=task.task_id,
                    source_id=binding.source_id,
                    status="FAILED",
                    metadata={
                        "artifact_id": manifest["artifact_id"],
                        "reasons": list(gate.reasons),
                    },
                )
                errors.append(f"{binding.source_id}: raw gate {gate.reasons}")
                continue

            frame = normalize_response(response.data, binding, contract)
            if frame is None or frame.empty:
                self.catalog.record_attempt(
                    attempt_id=attempt_id,
                    task_id=task.task_id,
                    source_id=binding.source_id,
                    status="EMPTY",
                    metadata={"artifact_id": manifest["artifact_id"]},
                )
                continue
            self.catalog.record_attempt(
                attempt_id=attempt_id,
                task_id=task.task_id,
                source_id=binding.source_id,
                status="SUCCEEDED",
                metadata={"artifact_id": manifest["artifact_id"], "rows": len(frame)},
            )
            frames.append((binding, frame))
            raw_hashes.add(manifest["sha256"])
            source_ids.add(binding.source_id)
            self._pin_candidates.setdefault(task.task_id, []).append(manifest["artifact_id"])
        if errors and not frames:
            outcome.error = "; ".join(errors[:3])
        return frames, raw_hashes, source_ids

    def _pin_raw(self, outcome: TaskOutcome, snapshot_id: str) -> None:
        for artifact_id in self._pin_candidates.pop(outcome.task_id, []):
            self.catalog.pin_raw(artifact_id, "snapshot", snapshot_id)

    def _previous_frame(self, dataset: str, partition: str) -> pd.DataFrame | None:
        current = self.catalog.current_snapshot()
        if not current:
            return None
        parts = [
            p
            for p in self.catalog.snapshot_partitions(current, dataset)
            if str(p["partition_value"]) == str(partition)
        ]
        if not parts:
            return None
        read = self.store.read_paths([p["path"] for p in parts])
        if read.missing:
            raise ValueError(f"{dataset}: existing partition {partition} is unreadable")
        return read.frame if not read.frame.empty else None

    def _previous_state(self, dataset: str, partition: str) -> pd.DataFrame | None:
        current = self.catalog.current_snapshot()
        if current:
            for part in self.catalog.snapshot_partitions(current, dataset):
                if str(part["partition_value"]) != partition:
                    continue
                state = self.store.resolve_path(part["path"]) / "field_state.parquet"
                if state.is_file():
                    return pd.read_parquet(state)
        return None

    def _record_gate(
        self,
        run_id: str,
        dataset: str,
        partition: str | None,
        gate: GateResult,
        artifact: str | None = None,
    ) -> None:
        metrics = dict(gate.metrics)
        if artifact:
            metrics["artifact_id"] = artifact
        if gate.reasons:
            metrics["reasons"] = list(gate.reasons)
        self.ledger.record(
            run_id=run_id,
            dataset=dataset,
            partition_value=partition,
            layer=gate.layer,
            status="PASSED" if gate.passed else "FAILED",
            metrics=metrics,
        )


def normalize_response(data: Any, binding: ProviderBinding, contract: Any) -> pd.DataFrame | None:
    """Apply one binding's field map and drop anything the contract does not define.

    Field mapping lives here and nowhere else: a source-native name becomes a
    canonical name exactly once, so there is a single place to fix a mapping bug.
    """
    if data is None:
        return None
    frame = data if isinstance(data, pd.DataFrame) else pd.DataFrame(data)
    if frame.empty:
        return frame
    if binding.field_map:
        rename_map: dict[str, str] = {}
        drop_aliases: list[str] = []
        mapped_dst_source: dict[str, str] = {}
        for src_col, dst_col in binding.field_map.items():
            if src_col not in frame.columns or src_col == dst_col:
                continue
            if dst_col in frame.columns:
                frame = frame.copy()
                frame[dst_col] = frame[dst_col].where(frame[dst_col].notna(), frame[src_col])
                drop_aliases.append(src_col)
            elif dst_col in mapped_dst_source:
                frame = frame.copy()
                target_col = mapped_dst_source[dst_col]
                frame[target_col] = frame[target_col].where(
                    frame[target_col].notna(), frame[src_col]
                )
                drop_aliases.append(src_col)
            else:
                rename_map[src_col] = dst_col
                mapped_dst_source[dst_col] = src_col
        if drop_aliases:
            frame = frame.drop(columns=drop_aliases)
        if rename_map:
            frame = frame.rename(columns=rename_map)
    known = [c for c in frame.columns if c in set(contract.field_names)]
    if not known:
        return frame.iloc[0:0]
    out = frame[known].copy()
    # A source may omit an optional event date altogether. Merge with
    # an explicit null key so duplicate undated events still hit the gate.
    for col in contract.metadata.get("nullable_pk_cols", ()):
        if col in contract.storage_key and col not in out:
            out[col] = pd.NA
    for column, conversion in binding.converters.items():
        # Converters are declarative unit conversions on canonical names.
        if conversion not in _UNIT_SCALES or column not in contract.field_names:
            raise ValueError(f"Invalid converter for {column}: {conversion}")
        if column in out:
            out[column] = pd.to_numeric(out[column], errors="raise") * _UNIT_SCALES[conversion]
    dtype_by_name = {f.name: f.dtype for f in contract.fields}
    for col in known:
        expected = dtype_by_name.get(col)
        if expected in ("date", "datetime", "timestamp"):
            parsed = parse_shanghai_series(out[col], errors="raise")
            out[col] = parsed.dt.strftime("%Y-%m-%d") if expected == "date" else parsed
        elif expected in ("float", "float64", "double"):
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")
    return out


def open_ingestion(root: str | Path, **kwargs: Any) -> IngestionService:
    return IngestionService(root, **kwargs)


__all__ = [
    "Granularity",
    "IngestionReceipt",
    "IngestionService",
    "TaskOutcome",
    "normalize_response",
    "open_ingestion",
]
