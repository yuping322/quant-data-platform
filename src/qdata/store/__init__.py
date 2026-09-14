"""Public storage facade for the migration baseline.

Implementation still lives in :mod:`qdata.core.store` to preserve the source
layout during extraction.  The facade gives new consumers a stable import path
without changing storage behavior.
"""

from qdata.core.store import *  # noqa: F403
from qdata.core.store import __all__

