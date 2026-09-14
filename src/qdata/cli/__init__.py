"""Command-line entry point.

Help, listing and describe paths deliberately avoid importing heavy provider
SDKs or the legacy schema registry, so ``qdata --help`` works in an environment
where the data layer itself is broken.
"""

from __future__ import annotations

from .main import EXIT_FAILED, EXIT_OK, EXIT_PARTIAL, EXIT_USAGE, build_parser, main

__all__ = ["EXIT_FAILED", "EXIT_OK", "EXIT_PARTIAL", "EXIT_USAGE", "build_parser", "main"]
