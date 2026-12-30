import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from scripts import fulla_review as review

DAY = date(2026, 12, 29)
POINTER = b"snap_20261230153655_dff317db53"
REL = "option_stats/" + "a" * 64 + ".parquet"


def test_archive_checks_every_claim_and_every_identity():
    incoming = pd.DataFrame({"date": DAY, "underlying_code": ["A", "B"], "call_volume": [1, 3]})
    assert review.reconciled("option_stats", incoming, incoming.iloc[::-1])
    for bad in (
        incoming.iloc[:1],
        incoming.assign(call_volume=[1, None]),
        incoming.assign(call_volume=[1, 4]),
        pd.concat([incoming, incoming]),
    ):
        assert not review.reconciled("option_stats", incoming, bad)
    assert not review.reconciled("option_stats", incoming.assign(extra=123), incoming)
    assert not review.reconciled("option_stats", incoming.assign(date=None), incoming)


def test_broker_monthly_identity_ignores_only_collection_day():
    data = pd.DataFrame({"month": ["202612"], "date": DAY, "broker": "B", "symbol": "S", "name": "A"})
    assert review.reconciled("broker_recommend", data, data.assign(date=date(2026, 12, 30)))
    assert not review.reconciled("broker_recommend", data, data.assign(name="C"))
    assert not review.reconciled("broker_recommend", data, data.assign(month="202611"))


@pytest.mark.parametrize("referenced", [True, False])
def test_archive_preserves_evidence_and_rejects_stale_or_unsafe_inputs(tmp_path, monkeypatch, referenced):
    local = tmp_path / "candidate"
    local.write_bytes(b"record")
    src = f"lake/{review.BASE}/{REL}"
    files = {src: b"record", "lake/snapshots/CURRENT": POINTER}

    def remote(command, path, *args):
        if command == "cat":
            return files[path]
        assert command == ("copyto" if referenced else "moveto")
        assert "--immutable" in args and "--checksum" in args
        files[args[0]] = files[path] if referenced else files.pop(path)

    monkeypatch.setattr(review, "remote", remote)
    receipt = json.dumps({"link": REL if referenced else None}).encode()
    with pytest.raises(ValueError, match="eligible"):
        review.archive("lake", local, "../" + REL, POINTER, receipt)
    with pytest.raises(ValueError, match="changed"):
        review.archive("lake", local, REL, POINTER + b"\n", receipt)
    assert src in files
    review.archive("lake", local, REL, POINTER, receipt)
    assert (src in files) == referenced
    assert files[f"lake/_backup/resolved/{POINTER.decode()}/{review.BASE}/{REL}"] == local.read_bytes()


def test_review_workflow_is_read_only_by_default_and_serializes_archive():
    path = Path(__file__).parents[1] / ".github/workflows/fulla-review.yml"
    wf = yaml.safe_load(path.read_text())
    assert wf[True]["workflow_dispatch"]["inputs"]["archive"]["default"] is False
    assert wf["concurrency"]["group"].startswith("${{ inputs.archive && 'routine-data-lake-update'")
    assert wf["concurrency"]["cancel-in-progress"] is False
