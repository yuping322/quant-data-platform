"""Offline integrity and failure-injection cases for ETF bundle publication."""


import pandas as pd
import pytest
import yaml

from qdata.export import etf_bundle as bundle
from qdata.providers.spi import ProviderResponse


class Source:
    def fetch(self, req):
        if req.dataset == "fund_nav":
            return ProviderResponse(
                data=pd.DataFrame(
                    {
                        "date": ["2026-01-02", "2026-01-03"],
                        "ann_date": [None, "2026-01-06"],
                        "fund_code": "510300.SH",
                        "nav": [2.5, 2.6],
                    }
                )
            )
        if req.dataset == "bond_yield":
            return ProviderResponse(
                data=pd.DataFrame(
                    {
                        "date": ["2026-01-02"],
                        "yield_us_10y": [4.3],
                    }
                )
            )
        return ProviderResponse(data=pd.DataFrame())


@pytest.fixture
def previous(tmp_path):
    root = tmp_path / "bundle_2026-01-07"
    return bundle.export_etf_pit_bundle(
        root,
        symbols=["510300.SH"],
        start="2026-01-01",
        end="2026-01-07",
        tencent_provider=Source(),
        eastmoney_provider=Source(),
    )


def test_partial_yields_keep_other_tenors(tmp_path):
    target = tmp_path / "macro_bond_yield.parquet"
    pd.DataFrame(
        {
            "trade_date": ["2026-01-01", "2026-01-02"],
            "cn_10y": [1.6, 1.7],
            "cn_2y": [1.1, 1.2],
            "us_2y": [3.1, 3.2],
            "us_10y": [4.1, 4.2],
            "known_at": ["2026-01-02 08:00:00+08:00", "2026-01-03 08:00:00+08:00"],
        }
    ).to_parquet(target)
    bundle.sync_orthogonal_datasets_to_bundle(
        tmp_path, include_macro=True, skip_options=True, tushare_provider=Source()
    )
    frame = pd.read_parquet(target)
    assert frame.cn_10y.tolist() == [1.6, 1.7]
    assert frame.cn_2y.tolist() == [1.1, 1.2]
    assert frame.us_2y.tolist() == [3.1, 3.2]
    assert frame.us_10y.tolist() == [4.1, 4.3]


@pytest.mark.parametrize(
    "field,value",
    [
        ("file_sha256", ""),
        ("file_sha256", None),
        ("relative_path", "../bundle_2026-01-07/instrument_master.parquet"),
        ("relative_path", "/other.parquet"),
        ("relative_path", "..\\external.parquet"),
    ],
)
def test_manifest_fails_closed(previous, field, value):
    path = previous / "bundle_manifest.yaml"
    payload = yaml.safe_load(path.read_text())
    payload["tables"][0][field] = value
    path.write_text(yaml.safe_dump(payload))
    assert bundle.verify_etf_bundle_manifest(previous)["status"] == "BLOCK"


def test_manifest_rejects_symlink_even_with_correct_hash(previous):
    path = previous / "instrument_master.parquet"
    other = path.rename(previous.parent / "other.parquet")
    path.symlink_to(other)
    assert bundle.verify_etf_bundle_manifest(previous)["status"] == "BLOCK"


def test_incremental_publication_and_rollback(previous, tmp_path, monkeypatch):
    path = previous / "nav_iopv.parquet"
    frame = pd.read_parquet(path)
    assert frame.known_at.tolist() == [
        pd.Timestamp("2026-01-03 08:00:00+08:00"),
        pd.Timestamp("2026-01-07 08:00:00+08:00"),
    ]
    frame.loc[0, "known_at"] = pd.Timestamp("2026-01-02 15:00:00+08:00")
    frame.to_parquet(path)
    bundle.write_etf_bundle_manifest(previous)
    pointer = tmp_path / "ACTIVE"

    def run(skip_nav=True):
        return bundle.update_etf_pit_bundle(
            previous,
            tmp_path,
            "2026-01-08",
            skip_nav=skip_nav,
            pointer=pointer,
            tencent_provider=Source(),
            eastmoney_provider=Source(),
        )

    first = run()
    assert pd.read_parquet(first / "nav_iopv.parquet").known_at.iloc[0] == pd.Timestamp(
        "2026-01-03 08:00+08:00"
    )
    again = run(False)
    assert first != again and bundle.verify_etf_bundle_manifest(first)["ok"]
    assert pointer.read_text().strip() == str(again)
    assert yaml.safe_load((again / "bundle_manifest.yaml").read_text())["bundle_id"] == again.name
    before = sorted(tmp_path.iterdir())

    def fail(*args, **kwargs):
        raise OSError("write failed")

    for hook in ("_write_pointer_no_regress", "_write_parquet_atomic", "write_etf_bundle_manifest"):
        with monkeypatch.context() as m:
            m.setattr(bundle, hook, fail)
            with pytest.raises(OSError, match="write failed"):
                run()
        assert sorted(tmp_path.iterdir()) == before
        assert pointer.read_text().strip() == str(again)
        assert bundle.verify_etf_bundle_manifest(again)["ok"]
