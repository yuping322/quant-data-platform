import pandas as pd

from qdata.ingestion import RawArtifactStore


def test_raw_manifest_redacts_secrets(tmp_path):
    manifest = RawArtifactStore(tmp_path).capture(
        source_id="test.endpoint",
        dataset="stock_daily",
        request_id="r1",
        request_params={"token": "secret", "symbol": "A"},
        response=pd.DataFrame({"x": [1]}),
    )
    assert manifest["request_params"]["token"] == "<redacted>"
    assert manifest["sha256"]
