"""Condensed source health and retry decisions. Do not log provider payloads or credentials."""

import json
import sys
from datetime import timedelta
from pathlib import Path


def scheduled_mode(mode, today, previous):
    """Catch missed Saturday and first-Saturday passes even when GitHub queues them late."""
    saturday = today - timedelta(days=(today.weekday() - 5) % 7)
    first = saturday.replace(day=1)
    first += timedelta(days=(5 - first.weekday()) % 7)
    # New manifests replay only the affected branches. Preserve legacy wide retries.
    wide = previous.get("wide_retry") and "retry_windows" not in previous
    pending = previous.get("retry_mode") if wide else None
    if (previous.get("retry_windows") or previous.get("disclosures")) and "retry_windows" in previous:
        # A completed weekend run may already have recorded the new weekly / monthly checkpoint.
        mode = "daily"
    if (
        previous.get("monthly", "") < first.isoformat()
        or (mode == "weekly" and first == saturday)
        or pending == "monthly"
    ):
        return "monthly"
    if wide or mode == "weekly" or previous.get("weekly", "") < saturday.isoformat():
        return "weekly"
    return "daily"


def classify(items):
    missing, retry, review, fallback = [], [], [], []
    for name, item in sorted(items.items()):
        if not item["rows"]:
            missing.append(name)
        if item.get("primary_error"):
            fallback.append(name)
        state = item["state"]
        if (
            state in {"unavailable", "failed", "deferred", "partial", "blocked"}
            or (state == "empty" and not item["rows"])
            or (item.get("freshness") in {"unknown", "stale"} and state not in {"cached", "not_due"})
        ):
            retry.append(name)
        if (
            not item["rows"]
            or item.get("benchmark_lag")
            or state not in {"ok", "cached", "checked", "not_due"}
            or item.get("freshness") in {"unknown", "stale"}
        ):
            review.append(name)
    # A missing release timestamp or access right needs review. Do not keep
    # re-running the same API on the overnight retry if a prior snapshot exists.
    held = {
        n
        for n, item in items.items()
        if item["rows"] and (item.get("error") == "permission" or item["state"] in {"unverified", "conflict"})
    }
    while True:
        children = {
            n
            for n, item in items.items()
            if item["rows"] and item.get("blocked_by") and set(item["blocked_by"]) <= held
        }
        if children <= held:
            break
        held |= children
    return {
        "missing": missing,
        "retry": [n for n in retry if n not in held],
        "review": review,
        "fallback": fallback,
    }


def describe(report):
    items = report["coverage"]
    health = classify(items)
    missing = health["missing"]
    lines = [
        f"### FullA · {report['daily']['through']} · {report['snapshot']}",
        f"Cached {len(items) - len(missing)} of {len(items)} · {len(health['review'])} requiring review",
        "Retry required · " + (", ".join(health["retry"]) or "None"),
        "Backup sources used · " + (", ".join(health["fallback"]) or "None"),
        "",
        "|Dataset|State|Last observation|Reason / scope|",
        "|---|---|---|---|",
    ]
    for name in sorted(set(health["review"] + health["fallback"])):
        item = items[name]
        reason = (
            item.get("error") or item.get("warning") or item.get("primary_error") or item.get("freshness", "")
        )
        if item.get("blocked_by"):
            reason = "blocked by " + ", ".join(item["blocked_by"])
        elif item.get("existing_key_changes"):
            reason = f"{item['existing_key_changes']} changed rows held in {item['review_file']}"
        scope = item.get("scope", "")
        if item.get("benchmark_lag"):
            scope += " · pending publication for " + ", ".join(item["benchmark_lag"])
        lines.append(f"|{name}|{item['state']}|{item.get('latest', '-')}|{reason} {scope}|")
    lines.extend(["", "Missing from snapshot", ", ".join(missing) or "None", ""])
    return "\n".join(lines)


def check(report):
    health = classify(report["coverage"])
    for name in health["review"]:
        print(f"::warning::{name} {report['coverage'][name]['state']}")
    pending = sorted(set(health["retry"] + health["missing"]))
    if pending:
        raise SystemExit("Incomplete refresh, retry needed for " + ", ".join(pending))


def published_mode(manifest, sid, mode, today=None):
    from qdata.time_utils import shanghai_today

    doc = json.loads(Path(manifest).read_text())
    state = doc.get("routine", {})
    if state.get("snapshot") != sid:
        state = {}
    return scheduled_mode(mode, today or shanghai_today(), state)


if __name__ == "__main__":
    if sys.argv[1] == "--schedule":
        print(published_mode(*sys.argv[2:]))
    elif sys.argv[1] == "--check":
        check(json.loads(Path(sys.argv[2]).read_text()))
    else:
        print(describe(json.loads(Path(sys.argv[1]).read_text())))
