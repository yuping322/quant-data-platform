"""py_mini_racer Python 3.12+ ARM macOS compatibility shim.

Upstream issue: dlsym mr_eval_context symbol not found.
This module patches py_mini_racer.MiniRacer with a safe wrapper
that gracefully handles the AttributeError crash on affected platforms.

Usage::

    from qdata.data._compat.py_mini_racer import patch_mini_racer
    patch_mini_racer()  # call once at module init
"""

from __future__ import annotations

import logging
import warnings

from qdata.data._error import API_EXCEPTIONS, _MUST_RERAISE

logger = logging.getLogger(__name__)

_orig_MiniRacer: type | None = None


class _SafeMiniRacer:
    def __init__(self, *args, **kwargs):
        self._impl = None
        if _orig_MiniRacer is not None:
            try:
                self._impl = _orig_MiniRacer(*args, **kwargs)
            except AttributeError:
                logger.debug(
                    "py_mini_racer.MiniRacer() failed (dlsym), using stub",
                    exc_info=True,
                )

    def eval(self, *args, **kwargs):
        if self._impl is None:
            return None
        try:
            return self._impl.eval(*args, **kwargs)
        except AttributeError:
            return None

    def call(self, *args, **kwargs):
        if self._impl is None:
            return None
        try:
            return self._impl.call(*args, **kwargs)
        except AttributeError:
            return None

    def __del__(self):
        if self._impl is not None and _orig_MiniRacer is not None:
            try:
                _orig_MiniRacer.__del__(self._impl)
            except API_EXCEPTIONS as e:
                if isinstance(e, _MUST_RERAISE):
                    raise
                pass


def patch_mini_racer() -> None:
    """Patch py_mini_racer.MiniRacer with _SafeMiniRacer if available."""
    global _orig_MiniRacer
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=UserWarning, module="py_mini_racer")
        warnings.filterwarnings("ignore", message=".*pkg_resources.*deprecated.*")
        try:
            import py_mini_racer

            try:
                _orig_MiniRacer = py_mini_racer.MiniRacer
            except AttributeError:
                _orig_MiniRacer = None

            if _orig_MiniRacer is not None:
                py_mini_racer.MiniRacer = _SafeMiniRacer
        except ImportError:
            pass
