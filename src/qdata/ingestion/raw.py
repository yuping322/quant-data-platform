"""Append-only raw artifact capture with redacted manifests."""
from __future__ import annotations

import hashlib
import json
import logging
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pandas as pd

from qdata.storage._io import write_gzip_atomic, write_text_atomic
from qdata.time_utils import json_dumps_strict

logger = logging.getLogger(__name__)

_SECRET_KEYS = {
    "token",
    "access_token",
    "api_key",
    "apikey",
    "x-api-key",
    "password",
    "passphrase",
    "secret",
    "client_secret",
    "private_key",
    "tushare_token",
    "qdata_tushare_token",
    "analysis_tushare_token",
    "cookie",
    "authorization",
    "headers",
    "session_id",
}

_INLINE_SECRET_RE = re.compile(
    r"""(?i)(token|access_token|api_key|apikey|password|secret|client_secret|tushare_token)(\s*[=:]\s*)([^\s&;,'"]+)"""
)
_BEARER_RE = re.compile(r"(?i)\b(bearer\s+)([A-Za-z0-9\-._~+/]+=*)")


def redact_text(text: str) -> str:
    redacted = _BEARER_RE.sub(r"\1<redacted>", text)
    redacted = _INLINE_SECRET_RE.sub(r"\1\2<redacted>", redacted)
    return redacted


def redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: "<redacted>" if str(k).lower() in _SECRET_KEYS else redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return redact_text(value)
    return value


class RawArtifactStore:
    def __init__(self, root: str | Path):
        self.root = Path(root) / "raw"

    def capture(
        self,
        *,
        source_id: str,
        dataset: str,
        request_id: str,
        attempt_id: str | None = None,
        request_params: dict[str, Any] | None = None,
        response: Any = None,
        error: str | None = None,
        endpoint: str | None = None,
        sdk_version: str | None = None,
    ) -> dict[str, Any]:
        attempt_id = attempt_id or uuid.uuid4().hex
        # Preserve the exact identifiers in the manifest. Escape separators
        # and colons on disk so opaque IDs are portable and collision-free.
        def segment(value: str) -> str:
            return quote(value, safe="").replace(".", "%2E") if value.endswith(".") else quote(value, safe="")

        base = (self.root / f"source={segment(source_id)}" / f"dataset={segment(dataset)}"
                / f"request_id={segment(request_id)}")
        attempt = segment(attempt_id)
        base.mkdir(parents=True, exist_ok=True)
        if isinstance(response, pd.DataFrame):
            from qdata.storage._parquet import write_atomic_parquet

            payload = base / f"attempt={attempt}.parquet"
            write_atomic_parquet(response, payload)
            row_count = len(response)
            schema = ",".join(f"{c}:{response[c].dtype}" for c in response.columns)
        else:
            payload = base / f"attempt={attempt}.bin.gz"
            raw = (
                response
                if isinstance(response, bytes)
                else json_dumps_strict(response, default=str).encode("utf-8")
            )
            write_gzip_atomic(payload, raw)
            row_count = None
            schema = "bytes"
        digest = hashlib.sha256(payload.read_bytes()).hexdigest()
        observed_at = datetime.now(timezone.utc).isoformat()
        try:
            stored_path = payload.resolve().relative_to(self.root.parent.resolve()).as_posix()
        except ValueError:
            stored_path = str(payload)
        manifest = {
            "artifact_id": uuid.uuid4().hex,
            "request_id": request_id,
            "attempt_id": attempt_id,
            "source_id": source_id,
            "dataset": dataset,
            "endpoint": endpoint,
            "request_params": redact(request_params or {}),
            "path": stored_path,
            "row_count": row_count,
            "byte_size": payload.stat().st_size,
            "sha256": digest,
            "schema_fingerprint": hashlib.sha256(schema.encode()).hexdigest(),
            "sdk_version": sdk_version,
            "started_at": observed_at,
            "observed_at": observed_at,
            "error": redact_text(error) if isinstance(error, str) else error,
        }
        write_text_atomic(
            base / f"attempt={attempt}.manifest.json",
            json_dumps_strict(manifest, default=str, sort_keys=True),
        )
        return manifest

    def gc(self, *, catalog: Any = None, now: datetime | None = None, retention_days: int = 90) -> list[str]:
        """Remove unreferenced ordinary artifacts older than the retention window."""
        ref_now = now or datetime.now(timezone.utc)
        if ref_now.tzinfo is None:
            ref_now = ref_now.replace(tzinfo=timezone.utc)
        else:
            ref_now = ref_now.astimezone(timezone.utc)
        cutoff = ref_now - timedelta(days=retention_days)
        removed: list[str] = []
        for manifest_path in self.root.glob("source=*/dataset=*/request_id=*/attempt=*.manifest.json"):
            try:
                payload = json.loads(manifest_path.read_text(encoding="utf-8"))
                raw_observed = str(payload["observed_at"]).strip()
                if raw_observed.endswith(("Z", "z")):
                    raw_observed = raw_observed[:-1] + "+00:00"
                observed = datetime.fromisoformat(raw_observed)
                if observed.tzinfo is None:
                    observed = observed.replace(tzinfo=timezone.utc)
                if observed >= cutoff or payload.get("disputed"):
                    continue
                artifact_id = payload.get("artifact_id")
                # An artifact a published snapshot still points at is evidence,
                # not garbage: without it that snapshot stops being rebuildable.
                if catalog is not None and catalog.is_raw_pinned(artifact_id):
                    continue
                raw_path = Path(payload["path"])
                data_path = raw_path if raw_path.is_absolute() else (self.root.parent / raw_path)
                if (data_path.resolve().parent != manifest_path.resolve().parent
                        or not data_path.resolve().is_relative_to(self.root.resolve())
                        or not data_path.name.startswith(manifest_path.name.removesuffix("manifest.json"))):
                    raise ValueError("Invalid raw payload path")
                for path in (data_path, manifest_path):
                    if path.exists():
                        path.unlink()
                        removed.append(str(path))
            except (OSError, KeyError, ValueError, TypeError) as exc:
                logger.warning("Skipping raw artifact manifest %s during gc: %s", manifest_path, exc)
                continue
        return removed


__all__ = ["RawArtifactStore", "redact"]
