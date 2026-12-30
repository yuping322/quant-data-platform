"""DuckDB metadata catalog with portable manifest-first snapshot publication."""

from __future__ import annotations

import json
import logging
import re
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from qdata.storage._io import normalize_root_path, write_text_atomic
from qdata.storage._lock import FileLock

from .schema import CATALOG_DDL

logger = logging.getLogger(__name__)

_DATE_PARTITION = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MONTH_PARTITION = re.compile(r"^\d{4}-\d{2}$")
_YEAR_PARTITION = re.compile(r"^\d{4}$")

CURRENT_POINTER_NAME = "CURRENT"


def _json(value: Any) -> str:
    return json.dumps(value, default=str, ensure_ascii=False, sort_keys=True, allow_nan=False)


def _write_text_atomic(path: Path, text: str) -> None:
    write_text_atomic(path, text)


def _is_safe_snapshot_id(snapshot_id: str) -> bool:
    sid = str(snapshot_id).strip()
    return bool(sid) and "/" not in sid and "\\" not in sid and ".." not in sid and sid not in {".", ".."}


def is_date_partition(value: str) -> bool:
    """Only ``YYYY-MM-DD`` partitions represent a single calendar day."""
    return bool(_DATE_PARTITION.match(str(value)))


def is_month_partition(value: str) -> bool:
    """Return True for ``YYYY-MM`` monthly coarse partitions."""
    return bool(_MONTH_PARTITION.match(str(value)))


def is_year_partition(value: str) -> bool:
    """Return True for ``YYYY`` yearly coarse partitions."""
    return bool(_YEAR_PARTITION.match(str(value)))


def is_temporal_partition(value: str) -> bool:
    """Return True for ``YYYY-MM-DD``, ``YYYY-MM``, or ``YYYY`` partitions."""
    s = str(value)
    return bool(_DATE_PARTITION.match(s) or _MONTH_PARTITION.match(s) or _YEAR_PARTITION.match(s))


def _partition_in_range(
    value: str, partition_min: str | None = None, partition_max: str | None = None
) -> bool:
    s = str(value)
    if _DATE_PARTITION.match(s):
        lo_ok = partition_min is None or s >= partition_min[:10]
        hi_ok = partition_max is None or s <= partition_max[:10]
        return lo_ok and hi_ok
    if _MONTH_PARTITION.match(s):
        lo_ok = partition_min is None or s >= partition_min[:7]
        hi_ok = partition_max is None or s <= partition_max[:7]
        return lo_ok and hi_ok
    if _YEAR_PARTITION.match(s):
        lo_ok = partition_min is None or s >= partition_min[:4]
        hi_ok = partition_max is None or s <= partition_max[:4]
        return lo_ok and hi_ok
    return True


class Catalog:
    def __init__(self, root: str | Path, *, read_only: bool = False):
        self.root = normalize_root_path(root)
        self.read_only = read_only
        self.catalog_dir = self.root / "catalog"
        self.path = self.catalog_dir / "qdata.duckdb"
        self.snapshots_dir = self.root / "snapshots"
        self.current_pointer = self.snapshots_dir / CURRENT_POINTER_NAME
        self.lock = FileLock(self.root / "locks" / "catalog.lock", allowed_base=self.root)
        # DuckDB's write handle takes an exclusive file lock: while it is open no
        # other connection -- in this process or any other -- can even read.  So
        # the handle is scoped to a batch rather than to this object's lifetime;
        # readers are locked out for one task, never for a whole run.
        self._batch_guard = threading.RLock()
        self._batch_conn: Any = None
        self._duckdb_usable: bool | None = None
        self._manifest_cache: dict[str, dict[str, Any]] = {}
        if read_only:
            # Strictly read-only: never create any directory or file.
            return
        self.catalog_dir.mkdir(parents=True, exist_ok=True)
        with self.lock, self._connect() as conn:
            conn.execute(CATALOG_DDL)
            self._upgrade_versions(conn)
            conn.execute(
                "INSERT INTO current_snapshot(singleton, snapshot_id) VALUES (TRUE, NULL)"
                " ON CONFLICT(singleton) DO NOTHING"
            )

    @staticmethod
    def _upgrade_versions(conn: Any) -> None:
        """Migrate the legacy global hash key without discarding any ledger tables."""
        keys = {r[1] for r in conn.execute("PRAGMA table_info('canonical_versions')").fetchall() if r[5]}
        if keys != {"version_id"}:
            return
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute("ALTER TABLE canonical_versions RENAME TO old_versions")
            conn.execute(CATALOG_DDL)
            conn.execute("INSERT INTO canonical_versions SELECT * FROM old_versions")
            # Recover paths overwritten by the old global hash key from the snapshot index.
            conn.execute("""
                INSERT OR IGNORE INTO canonical_versions
                SELECT version_id, dataset, partition_value, path, NULL, NULL, NULL, NULL, '{}'
                FROM snapshot_partitions
            """)
            conn.execute("""
                UPDATE canonical_partitions AS p SET active = (ranked.rn = 1)
                FROM (
                  SELECT dataset, partition_value, version_id, row_number() OVER (
                    PARTITION BY dataset, partition_value
                    ORDER BY published DESC, created_at DESC, version_id DESC
                  ) rn
                  FROM (
                    SELECT v.*, EXISTS (
                      SELECT 1 FROM snapshot_partitions sp JOIN current_snapshot cs USING (snapshot_id)
                      WHERE (sp.dataset,sp.partition_value,sp.version_id)
                           =(v.dataset,v.partition_value,v.version_id)
                    ) AS published
                    FROM canonical_versions v
                  ) recovered
                ) ranked
                WHERE (p.dataset,p.partition_value,p.version_id)
                    =(ranked.dataset,ranked.partition_value,ranked.version_id)
            """)
            conn.execute("DROP TABLE old_versions")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    # ------------------------------------------------------------ portability

    def _store_path(self, path: str | Path) -> str:
        """Convert a local path under ``self.root`` to a portable POSIX relative path."""
        candidate = Path(path)
        if not candidate.is_absolute():
            return str(path).replace("\\", "/")
        try:
            return candidate.resolve().relative_to(self.root.resolve()).as_posix()
        except ValueError:
            normalized = str(path).replace("\\", "/")
            marker = "/canonical/"
            if marker in normalized:
                return f"canonical/{normalized.split(marker, 1)[1]}"
            return str(path)

    def _resolve_path(self, stored: str | Path) -> str:
        """Resolve a stored relative (or moved absolute) path against ``self.root``."""
        candidate = Path(stored)
        if not candidate.is_absolute():
            return str(self.root / candidate)
        if candidate.exists():
            return str(candidate)
        normalized = str(stored).replace("\\", "/")
        marker = "/canonical/"
        if marker in normalized:
            return str(self.root / "canonical" / normalized.split(marker, 1)[1])
        return str(candidate)

    def _can_use_duckdb(self) -> bool:
        """Return True if ``qdata.duckdb`` exists and can be opened cleanly in read-only mode."""
        if not self.read_only:
            return True
        if self._duckdb_usable is not None:
            return self._duckdb_usable
        if not self.path.exists():
            self._duckdb_usable = False
            return False
        try:
            conn = self._connect(read_only=True)
            conn.execute("SELECT 1").fetchone()
            conn.close()
            self._duckdb_usable = True
        except (duckdb.Error, OSError) as exc:
            logger.warning("DuckDB catalog unavailable at %s; falling back to manifests: %s", self.path, exc)
            self._duckdb_usable = False
        return self._duckdb_usable

    def _read_manifest(self, snapshot_id: str) -> dict[str, Any] | None:
        if not _is_safe_snapshot_id(snapshot_id):
            return None
        if snapshot_id in self._manifest_cache:
            return self._manifest_cache[snapshot_id]
        path = self.snapshots_dir / f"{snapshot_id}.json"
        if not path.is_file():
            return None
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("Failed to parse snapshot manifest %s: %s", path, exc)
            return None
        if not isinstance(payload, dict):
            return None
        self._manifest_cache[snapshot_id] = payload
        return payload

    def _current_from_pointer(self) -> str | None:
        if self.current_pointer.is_file():
            try:
                sid = self.current_pointer.read_text(encoding="utf-8").strip()
            except OSError as exc:
                logger.warning("Failed to read CURRENT snapshot pointer %s: %s", self.current_pointer, exc)
                sid = ""
            if _is_safe_snapshot_id(sid) and (self.snapshots_dir / f"{sid}.json").is_file():
                return sid
        # A verified draft can have a manifest but no CURRENT. Never expose it
        # to a latest reader, even during a writer's first publication.
        return None

    # ---------------------------------------------------------------- plumbing

    def _connect(self, read_only: bool = False) -> Any:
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
        with self._batch_guard:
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
        with self._batch_guard:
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
        with self.batch():
            conn = self._batch_conn
            conn.execute("BEGIN TRANSACTION")
            try:
                yield conn
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def _rows(self, sql: str, params: list[Any] | None = None) -> list[tuple[Any, ...]]:
        if not self.path.exists():
            return []
        with self.connect() as conn:
            return list(conn.execute(sql, params or []).fetchall())

    # -------------------------------------------------------------- registries

    def register_contract(self, contract: Any) -> None:
        payload = _json(contract.__dict__)
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO dataset_contracts VALUES (?, ?, ?, current_timestamp)",
                [contract.name, contract.version, payload],
            )

    def contract_count(self) -> int:
        if self.read_only and not self._can_use_duckdb():
            return 0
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
        if self.read_only and not self._can_use_duckdb():
            return []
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
        stored_path = self._store_path(path)
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO canonical_versions"
                " VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp, ?)",
                [
                    version_id,
                    dataset,
                    partition_value,
                    stored_path,
                    checksum,
                    materialization_id,
                    contract_version,
                    _json(metadata or {}),
                ],
            )
            c.execute(
                "UPDATE canonical_partitions SET active=FALSE WHERE dataset=? AND partition_value=?"
                " AND active AND version_id<>?",
                [dataset, partition_value, version_id],
            )
            c.execute(
                "INSERT OR REPLACE INTO canonical_partitions VALUES (?, ?, ?, TRUE)",
                [dataset, partition_value, version_id],
            )

    def active_partitions(self, dataset: str) -> list[dict[str, Any]]:
        if self.read_only and not self._can_use_duckdb():
            sid = self.current_snapshot()
            return self.snapshot_partitions(sid, dataset) if sid else []
        rows = self._rows(
            "SELECT p.dataset, p.partition_value, p.version_id, v.path FROM canonical_partitions p"
            " JOIN canonical_versions v USING (dataset, partition_value, version_id)"
            " WHERE p.dataset=? AND p.active ORDER BY p.partition_value",
            [dataset],
        )
        return [
            {
                "dataset": r[0],
                "partition_value": r[1],
                "version_id": r[2],
                "path": self._resolve_path(r[3]),
            }
            for r in rows
        ]

    # --------------------------------------------------------------- snapshots

    def create_snapshot(
        self,
        partitions: list[dict[str, Any]],
        snapshot_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        *,
        publish: bool = True,
        inherit_from: str | None = None,
        expected_current: str | None = "latest",
    ) -> str:
        """Commit a snapshot with portable relative paths and atomic manifest files.

        ``inherit_from`` carries forward every partition of a previous snapshot
        that this commit does not supersede, so an incremental run publishes a
        complete view rather than only the partitions it happened to touch.
        ``publish=False`` records the snapshot without moving the current
        pointer, which is what a verification or double-run needs.
        For read-modify-write operations pass expected_current too,
        including None for an initially empty store, to reject stale merges.
        """
        with self.batch():
            if snapshot_id is not None:
                if not _is_safe_snapshot_id(snapshot_id) or snapshot_id == "latest":
                    raise ValueError("Invalid snapshot id")
                if self.snapshot_exists(snapshot_id):
                    raise FileExistsError(f"Snapshot already exists: {snapshot_id}")
            if expected_current != "latest" and self.current_snapshot() != expected_current:
                raise ValueError("Snapshot baseline moved, retry against CURRENT")
            if inherit_from == "latest":
                inherit_from = self.current_snapshot()
            elif inherit_from:
                if not self.snapshot_exists(inherit_from):
                    raise KeyError(inherit_from)
                if publish and inherit_from != self.current_snapshot():
                    raise ValueError("Snapshot baseline moved, retry against CURRENT")
            now_utc = datetime.now(timezone.utc)
            stamp = now_utc.strftime("%Y%m%d%H%M%S")
            sid = snapshot_id or f"snap_{stamp}_{uuid.uuid4().hex[:10]}"
            merged: dict[tuple[str, str], dict[str, Any]] = {}
            if inherit_from:
                for part in self.snapshot_partitions(inherit_from):
                    merged[(part["dataset"], str(part["partition_value"]))] = {
                        **part,
                        "path": self._store_path(part["path"]),
                    }
            for part in partitions:
                merged[(part["dataset"], str(part["partition_value"]))] = {
                    "dataset": part["dataset"],
                    "partition_value": str(part["partition_value"]),
                    "version_id": part["version_id"],
                    "path": self._store_path(part["path"]),
                }
            stored_parts = [merged[k] for k in sorted(merged)]
            manifest_payload = {
                "snapshot_id": sid,
                "created_at": now_utc.isoformat(),
                "status": "COMMITTED",
                "partitions": stored_parts,
                "metadata": metadata or {},
            }
            # Manifest-First write order: immutable manifest first, rebuildable DuckDB index second,
            # atomic CURRENT pointer strictly LAST.
            _write_text_atomic(self.snapshots_dir / f"{sid}.json", _json(manifest_payload))
            self._manifest_cache[sid] = manifest_payload
            with self.write() as c:
                c.execute(
                    "INSERT INTO snapshots VALUES (?, ?, 'COMMITTED', ?)",
                    [sid, now_utc, _json(metadata or {})],
                )
                for p in stored_parts:
                    c.execute(
                        "INSERT INTO snapshot_partitions VALUES (?, ?, ?, ?, ?)",
                        [sid, p["dataset"], str(p["partition_value"]), p["version_id"], p["path"]],
                    )
                if publish:
                    self._activate_snapshot(c, sid)
                    c.execute(
                        "UPDATE current_snapshot SET snapshot_id=?, updated_at=current_timestamp"
                        " WHERE singleton=TRUE",
                        [sid],
                    )
            if publish:
                _write_text_atomic(self.current_pointer, f"{sid}\n")
            return sid

    @staticmethod
    def _activate_snapshot(conn: Any, snapshot_id: str) -> None:
        conn.execute("""
            UPDATE canonical_partitions p SET active=EXISTS (
                SELECT 1 FROM snapshot_partitions s WHERE s.snapshot_id=?
                AND (s.dataset,s.partition_value,s.version_id)=(p.dataset,p.partition_value,p.version_id)
            )
        """, [snapshot_id])

    def publish(self, snapshot_id: str) -> None:
        with self.batch():
            if not self.snapshot_exists(snapshot_id):
                raise KeyError(snapshot_id)
            with self.write() as c:
                self._activate_snapshot(c, snapshot_id)
                c.execute(
                    "UPDATE current_snapshot SET snapshot_id=?, updated_at=current_timestamp"
                    " WHERE singleton=TRUE",
                    [snapshot_id],
                )
            _write_text_atomic(self.current_pointer, f"{snapshot_id}\n")

    def current_snapshot(self) -> str | None:
        # Manifest-First authority: when snapshots/CURRENT exists, it is the single
        # source of truth regardless of whether DuckDB is present or stale.
        if self.current_pointer.exists() or self.snapshots_dir.is_dir():
            return self._current_from_pointer()
        if self.read_only and not self._can_use_duckdb():
            return self._current_from_pointer()
        rows = self._rows("SELECT snapshot_id FROM current_snapshot WHERE singleton=TRUE")
        sid = rows[0][0] if rows and rows[0][0] else None
        return sid or self._current_from_pointer()

    def resolve_snapshot(self, snapshot_id: str = "latest") -> str | None:
        sid = str(snapshot_id).strip()
        if not sid:
            return None
        return self.current_snapshot() if sid == "latest" else sid

    def snapshot_exists(self, snapshot_id: str) -> bool:
        if not _is_safe_snapshot_id(snapshot_id):
            return False
        if self.snapshots_dir.is_dir():
            return (self.snapshots_dir / f"{snapshot_id}.json").is_file()
        if self.read_only and not self._can_use_duckdb():
            return False
        rows = self._rows("SELECT count(*) FROM snapshots WHERE snapshot_id=?", [snapshot_id])
        return bool(rows and rows[0][0])

    def list_snapshots(self, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(0, int(limit))
        if self.read_only and (self.snapshots_dir.is_dir() or not self._can_use_duckdb()):
            current = self.current_snapshot()
            entries: list[dict[str, Any]] = []
            if self.snapshots_dir.is_dir():
                for path in self.snapshots_dir.glob("*.json"):
                    payload = self._read_manifest(path.stem)
                    if not payload:
                        continue
                    entries.append(
                        {
                            "snapshot_id": payload.get("snapshot_id", path.stem),
                            "created_at": str(payload.get("created_at") or ""),
                            "status": str(payload.get("status") or "COMMITTED"),
                            "metadata": payload.get("metadata") or {},
                            "partitions": len(payload.get("partitions") or ()),
                            "current": payload.get("snapshot_id", path.stem) == current,
                        }
                    )
            entries.sort(key=lambda e: (e["created_at"], e["snapshot_id"]), reverse=True)
            return entries[:limit]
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
        """Partitions in a snapshot, optionally pruned by temporal range.

        Supports ``YYYY-MM-DD``, ``YYYY-MM``, and ``YYYY`` partitions; non-temporal
        partitions (e.g. ``"all"``) are always returned whole.
        """
        manifest = self._read_manifest(snapshot_id)
        if manifest is not None:
            parts = []
            for p in manifest.get("partitions") or ():
                if dataset and p["dataset"] != dataset:
                    continue
                pv = str(p["partition_value"])
                if (partition_min is not None or partition_max is not None) and not _partition_in_range(
                    pv, partition_min, partition_max
                ):
                    continue
                parts.append(
                    {
                        "dataset": p["dataset"],
                        "partition_value": pv,
                        "version_id": p["version_id"],
                        "path": self._resolve_path(p["path"]),
                    }
                )
            parts.sort(key=lambda r: (r["dataset"], r["partition_value"]))
            return parts
        if self.read_only and not self._can_use_duckdb():
            return []

        sql = "SELECT dataset, partition_value, version_id, path FROM snapshot_partitions WHERE snapshot_id=?"
        params: list[Any] = [snapshot_id]
        if dataset:
            sql += " AND dataset=?"
            params.append(dataset)
        sql += " ORDER BY dataset, partition_value"
        rows = self._rows(sql, params)
        out: list[dict[str, Any]] = []
        for r in rows:
            pv = str(r[1])
            if (partition_min is not None or partition_max is not None) and not _partition_in_range(
                pv, partition_min, partition_max
            ):
                continue
            out.append(
                {
                    "dataset": r[0],
                    "partition_value": pv,
                    "version_id": r[2],
                    "path": self._resolve_path(r[3]),
                }
            )
        return out

    def snapshot_partition_values(self, snapshot_id: str, dataset: str) -> list[str]:
        return [str(p["partition_value"]) for p in self.snapshot_partitions(snapshot_id, dataset)]

    def snapshot_datasets(self, snapshot_id: str) -> list[str]:
        return sorted({str(p["dataset"]) for p in self.snapshot_partitions(snapshot_id)})

    def rebuild_from_snapshots(self) -> dict[str, Any]:
        """Rebuild ``qdata.duckdb`` purely from committed JSON manifests under ``snapshots/``."""
        if self.read_only:
            raise PermissionError("Catalog is read-only")
        from qdata.contracts import DEFAULT_CONTRACTS

        snap_count = 0
        part_count = 0
        with self.batch():
            current = self._current_from_pointer()
            with self.write() as c:
                c.execute("DELETE FROM snapshot_partitions")
                c.execute("DELETE FROM snapshots")
                c.execute("DELETE FROM canonical_partitions")
                c.execute("DELETE FROM canonical_versions")
                c.execute(
                    "UPDATE current_snapshot SET snapshot_id=NULL, updated_at=current_timestamp"
                    " WHERE singleton=TRUE"
                )
            self._manifest_cache.clear()
            for contract in DEFAULT_CONTRACTS.list():
                self.register_contract(contract)
            if self.snapshots_dir.is_dir():
                for path in sorted(self.snapshots_dir.glob("*.json")):
                    payload = self._read_manifest(path.stem)
                    if not payload:
                        continue
                    sid = str(payload.get("snapshot_id") or path.stem)
                    meta = payload.get("metadata") or {}
                    status = str(payload.get("status") or "COMMITTED")
                    created_at_raw = payload.get("created_at")
                    created_at: Any = None
                    if created_at_raw:
                        try:
                            created_at = datetime.fromisoformat(str(created_at_raw))
                        except ValueError:
                            created_at = None
                    parts = payload.get("partitions") or []
                    with self.write() as c:
                        if created_at is not None:
                            c.execute(
                                "INSERT OR REPLACE INTO snapshots VALUES (?, ?, ?, ?)",
                                [sid, created_at, status, _json(meta)],
                            )
                        else:
                            c.execute(
                                "INSERT OR REPLACE INTO snapshots VALUES (?, current_timestamp, ?, ?)",
                                [sid, status, _json(meta)],
                            )
                        for p in parts:
                            stored_path = self._store_path(p["path"])
                            c.execute(
                                "INSERT OR REPLACE INTO snapshot_partitions VALUES (?, ?, ?, ?, ?)",
                                [sid, p["dataset"], str(p["partition_value"]), p["version_id"], stored_path],
                            )
                            resolved = Path(self._resolve_path(stored_path))
                            checksum = ""
                            mat_id = ""
                            cver = "1.0.0"
                            prov_path = resolved / "provenance.json"
                            if prov_path.is_file():
                                try:
                                    prov = json.loads(prov_path.read_text(encoding="utf-8"))
                                    checksum = str(prov.get("checksum") or "")
                                    mat_id = str(prov.get("materialization_id") or "")
                                    cver = str(prov.get("contract_version") or "1.0.0")
                                except (OSError, ValueError) as exc:
                                    logger.warning(
                                        "Failed to read provenance metadata at %s: %s", prov_path, exc
                                    )
                            c.execute(
                                "INSERT OR REPLACE INTO canonical_versions"
                                " VALUES (?, ?, ?, ?, ?, ?, ?, current_timestamp, ?)",
                                [
                                    p["version_id"],
                                    p["dataset"],
                                    str(p["partition_value"]),
                                    stored_path,
                                    checksum,
                                    mat_id,
                                    cver,
                                    _json({"rebuilt_from": sid}),
                                ],
                            )
                            c.execute(
                                "INSERT OR REPLACE INTO canonical_partitions VALUES (?, ?, ?, FALSE)",
                                [p["dataset"], str(p["partition_value"]), p["version_id"]],
                            )
                            part_count += 1
                    snap_count += 1
            if current:
                with self.write() as c:
                    self._activate_snapshot(c, current)
                    c.execute(
                        "UPDATE current_snapshot SET snapshot_id=?, updated_at=current_timestamp"
                        " WHERE singleton=TRUE",
                        [current],
                    )
        return {"snapshots": snap_count, "partitions": part_count, "current_snapshot": current}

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
                "INSERT OR REPLACE INTO raw_artifacts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
                " ? OR COALESCE((SELECT disputed FROM raw_artifacts WHERE artifact_id=?), FALSE))",
                [
                    manifest.get("artifact_id"),
                    manifest.get("request_id"),
                    manifest.get("attempt_id"),
                    manifest.get("source_id"),
                    manifest.get("dataset"),
                    manifest.get("path"),
                    manifest.get("sha256"),
                    manifest.get("row_count"),
                    manifest.get("byte_size"),
                    manifest.get("schema_fingerprint"),
                    manifest.get("observed_at"),
                    _json(manifest),
                    bool(manifest.get("disputed")),
                    manifest.get("artifact_id"),
                ],
            )

    def pin_raw(self, artifact_id: str, ref_type: str, ref_id: str) -> None:
        with self.write() as c:
            c.execute(
                "INSERT OR REPLACE INTO retention_refs VALUES (?, ?, ?, TRUE)",
                [artifact_id, ref_type, ref_id],
            )

    def is_raw_pinned(self, artifact_id: str) -> bool:
        rows = self._rows(
            "SELECT EXISTS(SELECT 1 FROM retention_refs WHERE artifact_id=? AND pinned)"
            " OR EXISTS(SELECT 1 FROM raw_artifacts WHERE artifact_id=? AND disputed)",
            [artifact_id, artifact_id],
        )
        return bool(rows and rows[0][0])

    # ------------------------------------------------------------ observability

    def dataset_status(self, dataset: str) -> dict[str, Any]:
        """Persistent state panel for one dataset; never derived from process memory."""
        sid = self.current_snapshot()
        partitions = self.snapshot_partition_values(sid, dataset) if sid else []
        if self.read_only and not self._can_use_duckdb():
            return {
                "dataset": dataset,
                "snapshot_id": sid,
                "partitions": len(partitions),
                "latest_partition": partitions[-1] if partitions else None,
                "earliest_partition": partitions[0] if partitions else None,
                "conflicts": 0,
                "sources": {},
                "recent_quality": [],
                "recent_runs": [],
            }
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


__all__ = [
    "CURRENT_POINTER_NAME",
    "Catalog",
    "is_date_partition",
    "is_month_partition",
    "is_temporal_partition",
    "is_year_partition",
]
