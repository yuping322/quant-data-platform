"""Command-line entry point for the extracted data subsystem.

The migration baseline intentionally keeps the command surface identical to the
existing downloader.  This module is a thin package-level shim so ``qdata`` and
``python -m qdata.data_download.cli`` execute the same implementation.
"""

from __future__ import annotations


def main() -> int:
    """Run the migrated downloader CLI and return its exit status."""

    from qdata.data_download.cli import main as downloader_main

    result = downloader_main()
    return 0 if result is None else int(result)


__all__ = ["main"]
