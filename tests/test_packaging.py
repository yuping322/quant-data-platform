"""Packaging invariants.

`pip install -e .` must produce an importable package.  A module-level import
of an undeclared third-party library breaks that, and it is invisible in any
environment that happens to have the library installed for other reasons.
"""
from __future__ import annotations

import ast
import pathlib
import sys

try:  # tomllib is stdlib from 3.11; the project supports 3.10
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - exercised on 3.10 only
    import tomli as tomllib

SRC = pathlib.Path(__file__).resolve().parent.parent / "src" / "qdata"
PYPROJECT = pathlib.Path(__file__).resolve().parent.parent / "pyproject.toml"

# Distribution name -> importable module name, where they differ.
_IMPORT_NAMES = {
    "pydantic-settings": "pydantic_settings",
    "python-dotenv": "dotenv",
    "pyyaml": "yaml",
    "pytest-cov": "pytest_cov",
}


def _declared() -> set[str]:
    data = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    project = data["project"]
    names = set()
    specs = [
        *project["dependencies"],
        *(v for group in project["optional-dependencies"].values() for v in group),
    ]
    for spec in specs:
        # Strip the environment marker before the version, or a marker-only spec
        # such as `foo; python_version < "3.11"` would be read as a package named
        # `foo; python_version < "3.11"`.
        dist = spec.split(";")[0]
        for separator in (">=", "==", "~=", ">", "<", "["):
            dist = dist.split(separator)[0]
        names.add(_IMPORT_NAMES.get(dist.strip().lower(), dist.strip().lower().replace("-", "_")))
    return names


def _module_level_imports(path: pathlib.Path) -> set[str]:
    """Only top-level imports matter: a deferred import is an optional dependency."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (SyntaxError, UnicodeDecodeError):
        return set()
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            names |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.add(node.module.split(".")[0])
    return names


def test_every_module_level_import_is_declared():
    declared = _declared() | set(sys.stdlib_module_names) | {"qdata"}
    undeclared: dict[str, str] = {}
    for path in sorted(SRC.rglob("*.py")):
        for name in _module_level_imports(path):
            if name not in declared and not name.startswith("_"):
                undeclared.setdefault(name, str(path.relative_to(SRC.parent.parent)))
    assert not undeclared, f"imported at module scope but not declared in pyproject.toml: {undeclared}"


def test_package_version_matches_pyproject():
    import qdata

    expected = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]["version"]
    assert qdata.__version__ == expected
