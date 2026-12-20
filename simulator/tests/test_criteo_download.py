import hashlib

import duckdb
import pytest

from simulator.criteo.download import COLUMNS, download, to_parquet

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


def test_to_parquet_keeps_types_and_order(tmp_path):
    tsv, parquet = tmp_path / "in.tsv", tmp_path / "out.parquet"
    rows = [[str(i)] * len(COLUMNS) for i in (3, 1, 2)]
    tsv.write_text("\n".join("\t".join(row) for row in [COLUMNS, *rows]))
    to_parquet(tsv, str(parquet))
    result = duckdb.sql(f"SELECT timestamp, cost FROM '{parquet}'")
    assert [str(t) for t in result.types] == ["BIGINT", "DOUBLE"]
    assert result.fetchall() == [(3, 3.0), (1, 1.0), (2, 2.0)]
    assert [p.name for p in tmp_path.iterdir() if p.suffix == ".part"] == []
