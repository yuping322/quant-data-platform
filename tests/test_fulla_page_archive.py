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
