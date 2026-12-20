import hashlib

import pytest

from simulator.criteo.download import download

CONTENT = b"criteo"
DIGEST = hashlib.sha256(CONTENT).hexdigest()


@pytest.fixture
def url(tmp_path):
    source = tmp_path / "source.gz"
    source.write_bytes(CONTENT)
    return source.as_uri()


def test_download_then_skip(url, tmp_path, capsys):
    target = tmp_path / "target.gz"
    download(target, url, DIGEST)
    assert target.read_bytes() == CONTENT
    download(target, "file:///missing", DIGEST)
    assert "Already downloaded" in capsys.readouterr().out


def test_wrong_hash_never_becomes_the_target(url, tmp_path):
    target = tmp_path / "target.gz"
    with pytest.raises(ValueError, match="sha256"):
        download(target, url, "0" * 64)
    assert not target.exists()
