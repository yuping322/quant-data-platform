"""DuckDB metadata catalog with atomic snapshot publication."""
from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from qdata.core.lock import FileLock

from .schema import CATALOG_DDL

_DATE_PARTITION = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _json(value: Any) -> str:
    return json.dumps(value, default=str, ensure_ascii=False, sort_keys=True)


def is_date_partition(value: str) -> bool:
    """Only ``YYYY-MM-DD`` partitions can be pruned by lexicographic range."""
    return bool(_DATE_PARTITION.match(str(value)))


class Catalog:
    def __init__(self, root: str | Path, *, read_only: bool = False):
        self.root = Path(root)
        self.read_only = read_only
        self.catalog_dir = self.root / "catalog"
        self.path = self.catalog_dir / "qdata.duckdb"
        self.lock = FileLock(self.root / "locks" / "catalog.lock", allowed_base=self.root)
        # DuckDB's write handle takes an exclusive file lock: while it is open no
        # other connection -- in this process or any other -- can even read.  So
        # the handle is scoped to a batch rather than to this object's lifetime;
        # readers are locked out for one task, never for a whole run.
        self._batch_conn: Any = None
        if read_only and not self.path.exists():
            return
        self.catalog_dir.mkdir(parents=True, exist_ok=True)
        if read_only:
            return
        with self.lock:
            with self._connect() as conn:
                conn.execute(CATALOG_DDL)
                conn.execute(
                    "INSERT INTO current_snapshot(singleton, snapshot_id) VALUES (TRUE, NULL)"
                    " ON CONFLICT(singleton) DO NOTHING"
                )

    # ---------------------------------------------------------------- plumbing

    def _connect(self, read_only: bool = False):
        return duckdb.connect(str(self.path), read_only=read_only)

    @contextmanager
    def batch(self) -> Iterator[Catalog]:
        """Hold one write handle across many ledger writes.

        Without this, a run of a few hundred partitions spends most of its time
        opening DuckDB and re-taking the file lock.  Nesting is a no-op so
        callers can wrap freely.
        """
        if self.read_only:
            raise PermissionError("Catalog is read-only")
        if self._batch_conn is not None:
            yield self
            return
        with self.lock:
            self._batch_conn = self._connect()
            try:
                yield self
            finally:
                self._batch_conn.close()
                self._batch_conn = None

    @contextmanager
    def connect(self) -> Iterator[Any]:
        """Read-only connection for ad-hoc queries."""
        if not self.path.exists():
            raise FileNotFoundError(f"No catalog at {self.path}")
        if self._batch_conn is not None:
            # Our own batch holds the exclusive handle; reuse it instead of
            # deadlocking against ourselves.
            yield self._batch_conn
            return
        conn = self._connect(read_only=True)
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def write(self) -> Iterator[Any]:
        if self.read_only:
            raise PermissionError("Catalog is read-only")
        if self._batch_conn is not None:
            conn = self._batch_conn
            conn.execute("BEGIN TRANSACTION")
            try:
                yield conn
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            return
        with self.lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN TRANSACTION")
                yield conn
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def _rows(self, sql: str, params: list[Any] | None = None) -> list[tuple]:
        if not self.path.exists():
            return []
        with self.connect() as conn:
            return conn.execute(sql, params or []).fetchall()

    # -------------------------------------------------------------- registries

    def register_contract(self, contract: Any) -> None:
        payload = _json(contract.__dict__)
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO dataset_contracts VALUES (?, ?, ?, current_timestamp)",
                [contract.name, contract.version, payload],
            )

    def contract_count(self) -> int:
        rows = self._rows("SELECT count(*) FROM dataset_contracts")
        return int(rows[0][0]) if rows else 0

    def register_source(self, binding: Any) -> None:
        payload = _json(binding.__dict__)
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO source_endpoints VALUES (?, ?, ?, ?, ?, current_timestamp)",
                [binding.source_id, binding.provider_family, binding.upstream, binding.endpoint, payload],
            )
            c.execute(
                "INSERT OR REPLACE INTO provider_bindings VALUES (?, ?, ?, ?, ?)",
                [binding.source_id, binding.dataset, binding.role, binding.priority, payload],
            )

    def bindings_for(self, dataset: str) -> list[dict[str, Any]]:
        rows = self._rows(
            "SELECT source_id, role, priority, binding_json FROM provider_bindings"
            " WHERE dataset=? ORDER BY priority, source_id",
            [dataset],
        )
        return [
            {"source_id": r[0], "role": r[1], "priority": r[2], "binding": json.loads(r[3])}
            for r in rows
        ]

    # -------------------------------------------------------------- partitions

    def register_partition(
        self,
        *,
        version_id: str,
        dataset: str,
        partition_value: str,
        path: str,
        checksum: str,
        materialization_id: str,
        contract_version: str,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO canonical_versions"
                " VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp, ?)",
                [
                    version_id, dataset, partition_value, path, checksum,
                    materialization_id, contract_version, _json(metadata or {}),
                ],
            )
            c.execute(
                "INSERT OR REPLACE INTO canonical_partitions VALUES (?, ?, ?, TRUE)",
                [dataset, partition_value, version_id],
            )

    def active_partitions(self, dataset: str) -> list[dict[str, Any]]:
        rows = self._rows(
            "SELECT p.dataset, p.partition_value, p.version_id, v.path FROM canonical_partitions p"
            " JOIN canonical_versions v USING (version_id)"
            " WHERE p.dataset=? AND p.active ORDER BY p.partition_value",
            [dataset],
        )
        return [{"dataset": r[0], "partition_value": r[1], "version_id": r[2], "path": r[3]} for r in rows]

    # --------------------------------------------------------------- snapshots

    def create_snapshot(
        self,
        partitions: list[dict[str, Any]],
        snapshot_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        publish: bool = True,
        inherit_from: str | None = None,
    ) -> str:
        """Commit a snapshot.

        ``inherit_from`` carries forward every partition of a previous snapshot
        that this commit does not supersede, so an incremental run publishes a
        complete view rather than only the partitions it happened to touch.
        ``publish=False`` records the snapshot without moving the current
        pointer, which is what a verification or double-run needs.
        """
        stamp = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
        sid = snapshot_id or f"snap_{stamp}_{uuid.uuid4().hex[:10]}"
        merged: dict[tuple[str, str], dict[str, Any]] = {}
        if inherit_from:
            for part in self.snapshot_partitions(inherit_from):
                merged[(part["dataset"], str(part["partition_value"]))] = part
        for part in partitions:
            merged[(part["dataset"], str(part["partition_value"]))] = part
        with self.write() as c:
            c.execute(
                "INSERT INTO snapshots VALUES (?, current_timestamp, 'COMMITTED', ?)",
                [sid, _json(metadata or {})],
            )
            for p in merged.values():
                c.execute(
                    "INSERT INTO snapshot_partitions VALUES (?, ?, ?, ?, ?)",
                    [sid, p["dataset"], str(p["partition_value"]), p["version_id"], p["path"]],
                )
            if publish:
                c.execute(
                    "UPDATE current_snapshot SET snapshot_id=?, updated_at=current_timestamp"
                    " WHERE singleton=TRUE",
                    [sid],
                )
        (self.root / "snapshots").mkdir(parents=True, exist_ok=True)
        (self.root / "snapshots" / f"{sid}.json").write_text(
            _json({"snapshot_id": sid, "partitions": list(merged.values()), "metadata": metadata or {}}),
            encoding="utf-8",
        )
        return sid

    def publish(self, snapshot_id: str) -> None:
        if not self.snapshot_exists(snapshot_id):
            raise KeyError(snapshot_id)
        with self.write() as c:
            c.execute(
                "UPDATE current_snapshot SET snapshot_id=?, updated_at=current_timestamp"
                " WHERE singleton=TRUE",
                [snapshot_id],
            )

    def current_snapshot(self) -> str | None:
        rows = self._rows("SELECT snapshot_id FROM current_snapshot WHERE singleton=TRUE")
        return rows[0][0] if rows and rows[0][0] else None

    def resolve_snapshot(self, snapshot_id: str = "latest") -> str | None:
        return self.current_snapshot() if snapshot_id == "latest" else snapshot_id

    def snapshot_exists(self, snapshot_id: str) -> bool:
        rows = self._rows("SELECT count(*) FROM snapshots WHERE snapshot_id=?", [snapshot_id])
        return bool(rows and rows[0][0])

    def list_snapshots(self, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._rows(
            "SELECT s.snapshot_id, s.created_at, s.status, s.metadata_json,"
            " (SELECT count(*) FROM snapshot_partitions p WHERE p.snapshot_id=s.snapshot_id)"
            " FROM snapshots s ORDER BY s.created_at DESC LIMIT ?",
            [limit],
        )
        current = self.current_snapshot()
        return [
            {
                "snapshot_id": r[0],
                "created_at": str(r[1]),
                "status": r[2],
                "metadata": json.loads(r[3]) if r[3] else {},
                "partitions": int(r[4]),
                "current": r[0] == current,
            }
            for r in rows
        ]

    def snapshot_partitions(
        self,
        snapshot_id: str,
        dataset: str | None = None,
        *,
        partition_min: str | None = None,
        partition_max: str | None = None,
    ) -> list[dict[str, Any]]:
        """Partitions in a snapshot, optionally pruned by partition-value range.

        Pruning is applied only to ``YYYY-MM-DD`` partitions, where string order
        matches chronological order; any other partition scheme is returned whole
        so a non-date partition can never be silently dropped.
        """
        sql = "SELECT dataset, partition_value, version_id, path FROM snapshot_partitions WHERE snapshot_id=?"
        params: list[Any] = [snapshot_id]
        if dataset:
            sql += " AND dataset=?"
            params.append(dataset)
        if partition_min is not None:
            sql += (
                " AND (NOT regexp_matches(partition_value, '^\\d{4}-\\d{2}-\\d{2}$')"
                " OR partition_value >= ?)"
            )
            params.append(partition_min)
        if partition_max is not None:
            sql += (
                " AND (NOT regexp_matches(partition_value, '^\\d{4}-\\d{2}-\\d{2}$')"
                " OR partition_value <= ?)"
            )
            params.append(partition_max)
        sql += " ORDER BY dataset, partition_value"
        rows = self._rows(sql, params)
        return [{"dataset": r[0], "partition_value": r[1], "version_id": r[2], "path": r[3]} for r in rows]

    def snapshot_partition_values(self, snapshot_id: str, dataset: str) -> list[str]:
        rows = self._rows(
            "SELECT partition_value FROM snapshot_partitions WHERE snapshot_id=? AND dataset=?"
            " ORDER BY partition_value",
            [snapshot_id, dataset],
        )
        return [str(r[0]) for r in rows]

    def snapshot_datasets(self, snapshot_id: str) -> list[str]:
        rows = self._rows(
            "SELECT DISTINCT dataset FROM snapshot_partitions WHERE snapshot_id=? ORDER BY dataset",
            [snapshot_id],
        )
        return [r[0] for r in rows]

    # ----------------------------------------------------------------- ledgers

    def record_run(self, run_id: str, status: str, metadata: dict[str, Any] | None = None) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO ingestion_runs VALUES (?, ?,"
                " COALESCE((SELECT started_at FROM ingestion_runs WHERE run_id=?), current_timestamp),"
                " CASE WHEN ? IN ('SUCCEEDED','PARTIAL','FAILED','CANCELLED')"
                " THEN current_timestamp ELSE NULL END, ?)",
                [run_id, status, run_id, status, _json(metadata or {})],
            )

    def record_task(
        self,
        *,
        task_id: str,
        run_id: str,
        dataset: str,
        status: str,
        checkpoint: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
    ) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO ingestion_tasks VALUES (?, ?, ?, ?, ?, ?)",
                [task_id, run_id, dataset, status, _json(checkpoint or {}), _json(error) if error else None],
            )

    def record_attempt(
        self,
        *,
        attempt_id: str,
        task_id: str,
        source_id: str,
        status: str,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO source_attempts"
                " VALUES (?, ?, ?, ?, current_timestamp, current_timestamp, ?)",
                [attempt_id, task_id, source_id, status, _json(metadata or {})],
            )

    def record_conflict(
        self,
        *,
        dataset: str,
        partition_value: str | None,
        primary_key: dict[str, Any],
        fields: dict[str, Any],
    ) -> str:
        cid = uuid.uuid4().hex
        with self.write() as c:
            c.execute(
                "INSERT INTO conflicts VALUES (?, ?, ?, ?, ?, current_timestamp)",
                [cid, dataset, partition_value, _json(primary_key), _json(fields)],
            )
        return cid

    def record_quality(
        self,
        *,
        run_id: str,
        dataset: str,
        partition_value: str | None,
        layer: str,
        status: str,
        metrics: dict[str, Any],
    ) -> str:
        qid = uuid.uuid4().hex
        with self.write() as c:
            c.execute(
                "INSERT INTO quality_results VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp)",
                [qid, run_id, dataset, partition_value, layer, status, _json(metrics)],
            )
        return qid

    def register_raw_artifact(self, manifest: dict[str, Any]) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO raw_artifacts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE)",
                [
                    manifest.get("artifact_id"), manifest.get("request_id"), manifest.get("attempt_id"),
                    manifest.get("source_id"), manifest.get("dataset"), manifest.get("path"),
                    manifest.get("sha256"), manifest.get("row_count"), manifest.get("byte_size"),
                    manifest.get("schema_fingerprint"), manifest.get("observed_at"), _json(manifest),
                ],
            )

    def pin_raw(self, artifact_id: str, ref_type: str, ref_id: str) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO retention_refs VALUES (?, ?, ?, TRUE)",
                [artifact_id, ref_type, ref_id],
            )

    def is_raw_pinned(self, artifact_id: str) -> bool:
        rows = self._rows("SELECT count(*) FROM retention_refs WHERE artifact_id=?", [artifact_id])
        return bool(rows and rows[0][0])

    # ------------------------------------------------------------ observability

    def dataset_status(self, dataset: str) -> dict[str, Any]:
        """Persistent state panel for one dataset; never derived from process memory."""
        sid = self.current_snapshot()
        partitions = self.snapshot_partition_values(sid, dataset) if sid else []
        quality = self._rows(
            "SELECT layer, status, metrics_json, created_at FROM quality_results"
            " WHERE dataset=? ORDER BY created_at DESC LIMIT 5",
            [dataset],
        )
        runs = self._rows(
            "SELECT r.run_id, r.status, r.finished_at FROM ingestion_runs r"
            " JOIN ingestion_tasks t USING (run_id) WHERE t.dataset=?"
            " GROUP BY r.run_id, r.status, r.finished_at ORDER BY r.finished_at DESC LIMIT 5",
            [dataset],
        )
        conflicts = self._rows("SELECT count(*) FROM conflicts WHERE dataset=?", [dataset])
        attempts = self._rows(
            "SELECT a.source_id, a.status, count(*) FROM source_attempts a"
            " JOIN ingestion_tasks t USING (task_id) WHERE t.dataset=?"
            " GROUP BY a.source_id, a.status",
            [dataset],
        )
        sources: dict[str, dict[str, int]] = {}
        for source_id, status, count in attempts:
            sources.setdefault(source_id, {})[status] = int(count)
        return {
            "dataset": dataset,
            "snapshot_id": sid,
            "partitions": len(partitions),
            "latest_partition": partitions[-1] if partitions else None,
            "earliest_partition": partitions[0] if partitions else None,
            "conflicts": int(conflicts[0][0]) if conflicts else 0,
            "sources": sources,
            "recent_quality": [
                {"layer": r[0], "status": r[1], "metrics": json.loads(r[2]) if r[2] else {}, "at": str(r[3])}
                for r in quality
            ],
            "recent_runs": [{"run_id": r[0], "status": r[1], "finished_at": str(r[2])} for r in runs],
        }


__all__ = ["Catalog", "is_date_partition"]
