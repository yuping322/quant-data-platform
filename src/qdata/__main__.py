"""Allow ``python -m qdata`` to invoke the package CLI."""

from __future__ import annotations

from qdata.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
