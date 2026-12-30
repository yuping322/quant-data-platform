import hashlib
from zipfile import ZipFile

import pytest

from scripts import fulla_page_archive as bundle


def filename(data):
    return "aa/" + "a" * 64 + "." + hashlib.sha256(data).hexdigest() + ".parquet"


def test_progressive_bundle_round_trip_and_legacy_collision(tmp_path):
    folder, archive, other = (tmp_path / name for name in ("pages", "bundle", "next"))
    data = b"verified"
    source = folder / filename(data)
    source.parent.mkdir(parents=True)
    source.write_bytes(data)
    assert bundle.pack(folder, archive) == 1
    assert bundle.unpack(other, archive) == 1
    assert bundle.unpack(other, archive) == 1
    assert source.read_bytes() == (other / filename(data)).read_bytes()
    (other / filename(b"changed")).write_bytes(b"changed")
    with pytest.raises(ValueError, match="Conflicting"):
        bundle.unpack(other, archive)
    next(archive.glob("*.zip")).write_bytes(b"truncated")
    with pytest.raises(ValueError, match="Corrupt private bundle"):
        bundle.unpack(folder, archive)


@pytest.mark.parametrize("name", ["../bad.parquet", filename(b"different")])
def test_reject_untrusted_page_paths_and_content(tmp_path, name):
    path = tmp_path / "bundle"
    with ZipFile(path, "w") as z:
        z.writestr(name, b"data")
    path.rename(tmp_path / (bundle.digest(path) + ".zip"))
    with pytest.raises(ValueError):
        bundle.unpack(tmp_path / "pages", tmp_path)
    assert not list(tmp_path.rglob("*.parquet"))


def test_sealed_retry_requires_complete_days_and_real_page_keys(tmp_path):
    from datetime import date
    from types import SimpleNamespace

    import pandas as pd

    from scripts.fulla_backfill import TushareBackfillClient

    pages, archive, new = (tmp_path / name for name in ("pages", "archive", "new"))

    def source(trade_date, limit, offset):
        n = limit if not offset else 10
        return pd.DataFrame({"trade_date": [trade_date] * n})

    client = TushareBackfillClient(
        pro=SimpleNamespace(daily_basic=source), checkpoint_dir=pages, min_interval_sec=0
    )
    for stamp, offset in [("20210104", 0), ("20210104", 5000), ("20210105", 0)]:
        client.call("daily_basic", trade_date=stamp, offset=offset, limit=5000)
    bundle.pack(pages, archive)
    assert bundle.import_complete_days(new, archive, date(2021, 1, 4), date(2021, 1, 5)) == 2
    client.checkpoint_dir = new
    assert len(client.call("daily_basic", trade_date="20210104", offset=0, limit=5000)) == 5000
    assert client.hits == 1 and len(list(new.rglob("*.parquet"))) == 2


def test_incremental_archive_skips_verified_pages_only(tmp_path):
    pages, bundles, restored = (tmp_path / name for name in ("pages", "zips", "restored"))
    old = pages / filename(b"first")
    old.parent.mkdir(parents=True)
    old.write_bytes(b"first")
    assert bundle.pack(pages, bundles) == 1
    baseline = tmp_path / "baseline"
    baseline.write_text(filename(b"first") + "\n")
    original = set(bundles.glob("*.zip"))
    assert bundle.pack(pages, bundles, baseline=baseline) == 0
    new = pages / filename(b"second").replace("a" * 64, "aa" + "b" * 62)
    new.write_bytes(b"second")
    assert bundle.pack(pages, bundles, baseline=baseline) == 1
    with ZipFile(next(iter(set(bundles.glob("*.zip")) - original))) as delta:
        assert delta.namelist() == [new.relative_to(pages).as_posix()]
    assert bundle.unpack(restored, bundles) == 2
    old.write_bytes(b"changed")
    with pytest.raises(ValueError, match="Corrupt"):
        bundle.pack(pages, bundles, baseline=baseline)
