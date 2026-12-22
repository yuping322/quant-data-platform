"""Allow ``python -m qdata.cli`` to invoke the package CLI."""

from __future__ import annotations

from .main import main

if __name__ == "__main__":
    raise SystemExit(main())
