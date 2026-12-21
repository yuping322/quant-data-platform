"""Shared terminal & text formatting helpers for `qdata.data_quality`."""

from __future__ import annotations

_ANSI_COLORS: dict[str, str] = {
    "green": "\033[92m",
    "yellow": "\033[93m",
    "red": "\033[91m",
    "cyan": "\033[96m",
    "bold": "\033[1m",
    "dim": "\033[2m",
}
_ANSI_RESET = "\033[0m"


def colorize(val: str, color: str) -> str:
    """Wrap text in ANSI color escapes when a known color name is provided."""
    code = _ANSI_COLORS.get(color, "")
    return f"{code}{val}{_ANSI_RESET}" if code else val


__all__ = ["colorize"]
