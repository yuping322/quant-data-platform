import json

import pytest

from qdata.api.publication import publication


def test_publication_is_pinned_and_committed(tmp_path, monkeypatch):
    monkeypatch.delenv("QDATA_SNAPSHOT_ID", raising=False)
    assert publication(tmp_path) is None
    root = tmp_path / "snapshots"
    root.mkdir()
    (root / "CURRENT").write_text("r1")
    target = root / "r1.json"
    manifest = {"snapshot_id": "r1", "status": "COMMITTED", "partitions": ["one"]}
    target.write_text(json.dumps(manifest))
    assert publication(root) == target
    monkeypatch.setenv("QDATA_SNAPSHOT_ID", "../bad")
    with pytest.raises(ValueError):
        publication(tmp_path)
    assert publication(tmp_path / "market_data", "r1") == target
    for change in ({"partitions": []}, {"status": "DRAFT"}, {"snapshot_id": "r2"}):
        target.write_text(json.dumps(dict(manifest, **change)))
        with pytest.raises(ValueError):
            publication(root, "r1")


def test_client_gets_explicit_token_without_persisting_it(monkeypatch):
    import sys
    from types import SimpleNamespace

    from qdata.providers.daily_refresh import tushare_client

    monkeypatch.setitem(
        sys.modules, "tushare", SimpleNamespace(pro_api=lambda token, timeout: (token, timeout))
    )
    assert tushare_client("example", timeout=15) == ("example", 15)
