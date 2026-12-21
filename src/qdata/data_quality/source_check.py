"""Data source availability check — thin compatibility wrapper over `availability.check_sources`.

Usage:
    from qdata.data_quality.source_check import check_availability, to_table
    result = check_availability()
    print(to_table(result))
"""

from __future__ import annotations

from .availability import check_sources
from .source_registry import registry as source_registry


def check_availability(
    sources: list[str] | None = None,
    per_source_timeout: float = 30.0,
    max_workers: int = 4,
) -> dict[str, dict]:
    """Check each data source's availability via unified `availability.check_sources`.

    Returns:
        {source_name: {available: bool, error: str | None, elapsed: float}}
    """
    resolved = sorted(source_registry.SOURCES.keys()) if sources is None else list(sources)
    if not resolved:
        return {}
    statuses = check_sources(
        resolved,
        per_source_timeout=per_source_timeout,
        max_workers=max_workers,
        fetch_test=False,
    )
    return {
        name: {
            "available": st.available,
            "error": st.error,
            "elapsed": st.elapsed,
        }
        for name, st in sorted(statuses.items())
    }


def _fmt(available: bool) -> str:
    return "OK" if available else "✗"


def to_table(results: dict[str, dict]) -> str:
    """Render availability results as a text table."""
    lines: list[str] = []
    p = lines.append

    p("Data source availability check")
    p("")
    ok_count = sum(1 for info in results.values() if info["available"])

    p(f"{'Source':<20} {'Available':<12} {'Elapsed':<10} Note")
    p(f"{'------':<20} {'---------':<12} {'-------':<10} ----")
    for name, info in results.items():
        avail = info["available"]
        err = info.get("error") or ""
        p(f"{name:<20} {_fmt(avail):<12} {info.get('elapsed', 0):<8.1f}s  {err}")
    p("")
    total = len(results)
    p(f"Summary: {ok_count}/{total} available")
    return "\n".join(lines)


__all__ = ["check_availability", "to_table"]
