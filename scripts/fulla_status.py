"""Aggregate monitoring summary. Never include provider payloads or credentials."""

import json
import sys
from pathlib import Path


def describe(report):
    items = report["coverage"]
    missing = []
    issues = []
    for name, item in sorted(items.items()):
        if not item["rows"]:
            missing.append(name)
        if item["state"] in {"failed", "deferred", "unavailable", "conflict"} or item.get("freshness") in {
            "unknown",
            "stale",
        }:
            issues.append((name, item))
    lines = [
        f"### FullA · {report['daily']['through']} · {report['snapshot']}",
        f"Cached {len(items) - len(missing)} of {len(items)} · {len(issues)} requiring review",
        "",
        "|Dataset|State|Last observation|Reason|",
        "|---|---|---|---|",
    ]
    for name, item in issues:
        reason = item.get("error") or item.get("warning") or item.get("freshness", "")
        lines.append(f"|{name}|{item['state']}|{item.get('latest', '-')}|{reason}|")
    lines.extend(["", "Missing from snapshot", ", ".join(missing) or "None", ""])
    return "\n".join(lines)


if __name__ == "__main__":
    print(describe(json.loads(Path(sys.argv[1]).read_text())))
