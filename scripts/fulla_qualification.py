"""Test each routine mode against one download. Never reuse a prior mode's changes."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts import fulla_cycle, fulla_release, fulla_snapshot, fulla_status


def qualify(root, temp, lake, report):
    base = fulla_release.sid((temp / "base-pointer").read_bytes())
    fulla_snapshot.verify(root, root / "market_data")
    results = {}
    failures = []
    for mode in ("daily", "weekly", "monthly"):
        print(f"Verifying {mode} against {base}", flush=True)
        try:
            with TemporaryDirectory(dir=temp) as tmp:
                work = Path(tmp)
                # Only immutable files are linked. The catalog, manifests and
                # pending review data must be independent between runs.
                for name in ("canonical", "market_data"):
                    shutil.copytree(root / name, work / name, copy_function=os.link)
                for name in ("snapshots", "disclosure_review"):
                    if (root / name).is_dir():
                        shutil.copytree(root / name, work / name)
                shutil.copyfile(root / "manifest.json", work / "manifest.json")
                result = fulla_cycle.run(work, mode, None, False)
                if result["source_snapshot"] != base or result["mode"] != mode:
                    raise ValueError("Qualification baseline changed")
                if (work / "catalog").exists():
                    (work / "catalog").rename(work / "local-index")
                fulla_snapshot.verify(work, work / "market_data")
                fulla_release.stage(work, lake, None, temp, preview=True)
                results[mode] = result
                health = fulla_status.classify(result["coverage"])
                if health["missing"] or health["retry"]:
                    failures.append(mode)
                print(f"Qualification {mode} {result['snapshot']} {health}", flush=True)
        except Exception as exc:
            import traceback

            failure = traceback.extract_tb(exc.__traceback__)[-1]
            results[mode] = {"failure": type(exc).__name__, "location": f"{failure.name}@{failure.lineno}"}
            print(f"::error::{mode} {results[mode]}")
            failures.append(mode)
        finally:
            report.write_text(
                json.dumps(
                    {"sha": os.environ.get("GITHUB_SHA"), "base": base, "modes": results, "failed": failures},
                    allow_nan=False,
                )
            )
        fulla_snapshot.verify(root, root / "market_data")
    fulla_release.check_base(
        lake, (temp / "base-pointer").read_bytes(), (temp / "base-manifest.json").read_bytes()
    )
    if failures:
        raise ValueError(f"Candidate has incomplete modes: {failures}")


if __name__ == "__main__":
    env = os.environ
    qualify(
        Path(env["LOCAL_LAKE_DIR"]),
        Path(env["RUNNER_TEMP"]),
        env["GDRIVE_LAKE_PATH"],
        Path(env["REPORT_JSON"]),
    )
