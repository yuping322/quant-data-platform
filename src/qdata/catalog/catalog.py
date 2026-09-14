"""DuckDB metadata catalog with atomic snapshot publication."""
from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb

from qdata.core.lock import FileLock

from .schema import CATALOG_DDL


def _json(value: Any) -> str:
    return json.dumps(value, default=str, ensure_ascii=False, sort_keys=True)


class Catalog:
    def __init__(self, root: str | Path, *, read_only: bool = False):
        self.root = Path(root)
        self.read_only = read_only
        self.catalog_dir = self.root / "catalog"
        self.path = self.catalog_dir / "qdata.duckdb"
        self.lock = FileLock(self.root / "locks" / "catalog.lock", allowed_base=self.root)
        if read_only and not self.path.exists():
            return
        self.catalog_dir.mkdir(parents=True, exist_ok=True)
        if read_only:
            return
        with self._connect() as conn:
            conn.execute(CATALOG_DDL)
            conn.execute("INSERT INTO current_snapshot(singleton, snapshot_id) VALUES (TRUE, NULL) ON CONFLICT(singleton) DO NOTHING")

    def _connect(self, read_only: bool = False):
        return duckdb.connect(str(self.path), read_only=read_only)

    @contextmanager
    def write(self) -> Iterator[Any]:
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

    def register_contract(self, contract: Any) -> None:
        payload = _json(contract.__dict__)
        with self.write() as c:
            c.execute("INSERT OR REPLACE INTO dataset_contracts VALUES (?, ?, ?, current_timestamp)", [contract.name, contract.version, payload])

    def contract_count(self) -> int:
        with self._connect(read_only=True) as c:
            return int(c.execute("SELECT count(*) FROM dataset_contracts").fetchone()[0])

    def register_source(self, binding: Any) -> None:
        payload = _json(binding.__dict__)
        with self.write() as c:
            c.execute("INSERT OR REPLACE INTO source_endpoints VALUES (?, ?, ?, ?, ?, current_timestamp)", [binding.source_id, binding.provider_family, binding.upstream, binding.endpoint, payload])
            c.execute("INSERT OR REPLACE INTO provider_bindings VALUES (?, ?, ?, ?, ?)", [binding.source_id, binding.dataset, binding.role, binding.priority, payload])

    def register_partition(self, *, version_id: str, dataset: str, partition_value: str, path: str, checksum: str, materialization_id: str, contract_version: str, metadata: dict[str, Any] | None = None) -> None:
        with self.write() as c:
            c.execute("INSERT OR REPLACE INTO canonical_versions VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp, ?)", [version_id, dataset, partition_value, path, checksum, materialization_id, contract_version, _json(metadata or {})])
            c.execute("INSERT OR REPLACE INTO canonical_partitions VALUES (?, ?, ?, TRUE)", [dataset, partition_value, version_id])

    def create_snapshot(self, partitions: list[dict[str, Any]], snapshot_id: str | None = None, metadata: dict[str, Any] | None = None) -> str:
        sid = snapshot_id or f"snap_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:10]}"
        with self.write() as c:
            c.execute("INSERT INTO snapshots VALUES (?, current_timestamp, 'COMMITTED', ?)", [sid, _json(metadata or {})])
            for p in partitions:
                c.execute("INSERT INTO snapshot_partitions VALUES (?, ?, ?, ?, ?)", [sid, p["dataset"], str(p["partition_value"]), p["version_id"], p["path"]])
            c.execute("UPDATE current_snapshot SET snapshot_id=?, updated_at=current_timestamp WHERE singleton=TRUE", [sid])
        (self.root / "snapshots").mkdir(parents=True, exist_ok=True)
        (self.root / "snapshots" / f"{sid}.json").write_text(_json({"snapshot_id": sid, "partitions": partitions, "metadata": metadata or {}}), encoding="utf-8")
        return sid

    def current_snapshot(self) -> str | None:
        if not self.path.exists():
            return None
        with self._connect(read_only=True) as c:
            row = c.execute("SELECT snapshot_id FROM current_snapshot WHERE singleton=TRUE").fetchone()
        return row[0] if row and row[0] else None

    def resolve_snapshot(self, snapshot_id: str = "latest") -> str | None:
        return self.current_snapshot() if snapshot_id == "latest" else snapshot_id

    def snapshot_exists(self, snapshot_id: str) -> bool:
        if not self.path.exists():
            return False
        with self._connect(read_only=True) as c:
            return c.execute("SELECT count(*) FROM snapshots WHERE snapshot_id=?", [snapshot_id]).fetchone()[0] > 0

    def snapshot_partitions(self, snapshot_id: str, dataset: str | None = None) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self._connect(read_only=True) as c:
            if dataset:
                rows = c.execute("SELECT dataset, partition_value, version_id, path FROM snapshot_partitions WHERE snapshot_id=? AND dataset=? ORDER BY partition_value", [snapshot_id, dataset]).fetchall()
            else:
                rows = c.execute("SELECT dataset, partition_value, version_id, path FROM snapshot_partitions WHERE snapshot_id=? ORDER BY dataset, partition_value", [snapshot_id]).fetchall()
        return [{"dataset": r[0], "partition_value": r[1], "version_id": r[2], "path": r[3]} for r in rows]

    def record_quality(self, *, run_id: str, dataset: str, partition_value: str | None, layer: str, status: str, metrics: dict[str, Any]) -> str:
        qid = uuid.uuid4().hex
        with self.write() as c:
            c.execute("INSERT INTO quality_results VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp)", [qid, run_id, dataset, partition_value, layer, status, _json(metrics)])
        return qid

    def register_raw_artifact(self, manifest: dict[str, Any]) -> None:
        with self.write() as c:
            c.execute("INSERT OR REPLACE INTO raw_artifacts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE)", [manifest.get("artifact_id"), manifest.get("request_id"), manifest.get("attempt_id"), manifest.get("source_id"), manifest.get("dataset"), manifest.get("path"), manifest.get("sha256"), manifest.get("row_count"), manifest.get("byte_size"), manifest.get("schema_fingerprint"), manifest.get("observed_at"), _json(manifest)])

    def pin_raw(self, artifact_id: str, ref_type: str, ref_id: str) -> None:
        with self.write() as c:
            c.execute("INSERT OR REPLACE INTO retention_refs VALUES (?, ?, ?, TRUE)", [artifact_id, ref_type, ref_id])

    def record_run(self, run_id: str, status: str, metadata: dict[str, Any] | None = None) -> None:
        with self.write() as c:
            c.execute("INSERT OR REPLACE INTO ingestion_runs VALUES (?, ?, COALESCE((SELECT started_at FROM ingestion_runs WHERE run_id=?), current_timestamp), CASE WHEN ? IN ('SUCCEEDED','PARTIAL','FAILED','CANCELLED') THEN current_timestamp ELSE NULL END, ?)", [run_id, status, run_id, status, _json(metadata or {})])


__all__ = ["Catalog"]
