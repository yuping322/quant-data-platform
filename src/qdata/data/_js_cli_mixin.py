"""Mixin for Node.js CLI-based data adapters."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import time
from abc import abstractmethod
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


class JsCliAdapterMixin:
    """Mixin for adapters that call a Node.js CLI for data.

    Subclasses define _CLI_ENV_VAR, _CLI_DEFAULT_SUBDIR, _CLI_FILENAME.
    Override _build_cmd / _inject_env for per-adapter differences.
    """

    @property
    @abstractmethod
    def _CLI_ENV_VAR(self) -> str:  # noqa: N802
        """Env var name for CLI path, e.g. ANALYSIS_BIGQUANT_CLI_PATH."""
        ...

    @property
    @abstractmethod
    def _CLI_DEFAULT_SUBDIR(self) -> str:  # noqa: N802
        """Default subdirectory under webcli/data_source/, e.g. bigquant."""
        ...

    @property
    @abstractmethod
    def _CLI_FILENAME(self) -> str:  # noqa: N802
        """JS filename, e.g. bigquant_data_cli.js."""
        ...

    def _get_cli_path(self) -> Path:
        env_val = os.getenv(self._CLI_ENV_VAR, "")
        if env_val:
            p = Path(env_val)
            if p.exists():
                return p
        default = (
            Path(__file__).resolve().parent.parent.parent
            / "webcli"
            / "data_source"
            / self._CLI_DEFAULT_SUBDIR
            / self._CLI_FILENAME
        )
        if default.exists():
            return default
        msg = (
            f"CLI script not found. Set {self._CLI_ENV_VAR} "
            f"or ensure webcli/data_source/{self._CLI_DEFAULT_SUBDIR}/"
            f"{self._CLI_FILENAME} exists."
        )
        raise FileNotFoundError(msg)

    def _build_cmd(self, cli_path: Path, function_name: str,
                   kwargs: dict) -> list[str]:
        """Build subprocess command. Override for different arg formats."""
        return [
            "node",
            str(cli_path),
            function_name,
            json.dumps(kwargs, ensure_ascii=False),
        ]

    def _inject_env(self, env: dict) -> None:
        """Override to inject session file / notebook URL env vars."""

    def _run_cli(self, function_name: str, kwargs: dict | None = None,
                 timeout: int = 180) -> dict:
        cli_path = self._get_cli_path()
        cmd = self._build_cmd(cli_path, function_name, kwargs or {})
        env = os.environ.copy()
        self._inject_env(env)
        try:
            result = subprocess.run(  # noqa: S603
                cmd, check=False, capture_output=True, text=True,
                timeout=timeout, env=env,
            )
            if result.returncode != 0:
                logger.error("CLI error: %s", result.stderr[:500])
                return {"error": result.stderr.strip(), "function": function_name}
            output = result.stdout.strip()
            if not output:
                return {"error": "No output from CLI", "function": function_name}
            return json.loads(output)
        except subprocess.TimeoutExpired:
            timeout_msg = f"CLI timeout ({timeout}s)"
            return {"error": timeout_msg, "function": function_name}
        except Exception as e:
            return {"error": str(e), "function": function_name}

    def _parse_result(self, result: dict, index_col: str = "date") -> pd.DataFrame:
        if "error" in result:
            logger.warning("CLI failed: %s", result["error"])
            return pd.DataFrame()
        data = result.get("data", [])
        if not data:
            return pd.DataFrame()
        df = pd.DataFrame(data)
        columns = result.get("columns", [])
        if columns and len(columns) == len(df.columns):
            df.columns = columns
        if index_col and index_col in df.columns:
            df[index_col] = pd.to_datetime(df[index_col])
            df = df.set_index(index_col)
        return df.sort_index()

    def _check_cli_available(self) -> bool:
        try:
            return self._get_cli_path().exists()
        except Exception:
            return False

    def _probe(self) -> bool:
        """L2 探头：实际调一次 CLI 验证连通性"""
        try:
            result = self._run_cli(
                "get_trading_calendar",
                {"count": 1},
                timeout=10,
            )
            return "error" not in result and result.get("data") is not None
        except Exception:  # noqa: BLE001
            return False

    def is_available(self) -> bool:
        if not getattr(self, "_available", False):
            return False
        _probe_ok = getattr(self, "_probe_ok", None)
        _probe_last_time = getattr(self, "_probe_last_time", 0.0)
        _probe_ttl = getattr(self, "_probe_ttl", 30.0)
        now = time.time()
        if _probe_ok is not None and (now - _probe_last_time) < _probe_ttl:
            return _probe_ok
        ok = self._probe()
        self._probe_ok = ok
        self._probe_last_time = now
        return ok

    def _require_available(self):
        if not self.is_available():
            msg = (
                f"{type(self).__name__} 数据源未初始化。"
                f"请配置 {self._CLI_ENV_VAR} 环境变量。"
            )
            raise RuntimeError(msg)
