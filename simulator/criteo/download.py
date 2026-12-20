"""Download the Criteo attribution dataset (CC BY-NC-SA 4.0) and convert it to Parquet."""

from __future__ import annotations

import argparse
import hashlib
import urllib.request
from pathlib import Path

import duckdb

REVISION = "904188a63cbad78bee43cd26ff5ee4ac77903986"
URL = (
    "https://huggingface.co/datasets/criteo/criteo-attribution-dataset"
    f"/resolve/{REVISION}/criteo_attribution_dataset.tsv.gz"
)
SHA256 = "94ac7a465564349bc7ba008602211d5990a3c53cc133abc0aadef61ea2391a98"
DOUBLE_COLUMNS = {"cost", "cpo"}
COLUMNS = (
    "timestamp uid campaign conversion conversion_timestamp conversion_id attribution click click_pos click_nb "
    "cost cpo time_since_last_click cat1 cat2 cat3 cat4 cat5 cat6 cat7 cat8 cat9"
).split()


def sha256(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def download(target: Path, url: str = URL, expected_sha256: str = SHA256) -> None:
    """Skip a file that is already there and intact. A failed download leaves only `*.part`."""
    if target.exists() and sha256(target) == expected_sha256:
        print(f"Already downloaded: {target}")
        return
    part = target.with_name(target.name + ".part")
    print(f"Downloading {url}")
    with urllib.request.urlopen(url) as response, part.open("wb") as f:
        while chunk := response.read(1 << 20):
            f.write(chunk)
    actual = sha256(part)
    if actual != expected_sha256:
        raise ValueError(f"{part}: sha256 is {actual}, expected {expected_sha256}")
    part.rename(target)


def to_parquet(tsv: Path, parquet: Path) -> None:
    types = {name: "DOUBLE" if name in DOUBLE_COLUMNS else "BIGINT" for name in COLUMNS}
    part = parquet.with_name(parquet.name + ".part")
    # The TSV is sorted by timestamp; keeping that order lets split.py read one day at a time.
    duckdb.connect().execute(
        f"COPY (SELECT * FROM read_csv('{tsv}', delim = '\t', header = true, columns = {types})) "
        f"TO '{part}' (FORMAT parquet, COMPRESSION zstd)"
    )
    part.rename(parquet)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, default=Path("data/criteo"))
    args = parser.parse_args()

    args.dir.mkdir(parents=True, exist_ok=True)
    tsv = args.dir / "criteo_attribution_dataset.tsv.gz"
    parquet = args.dir / "criteo.parquet"
    download(tsv)
    to_parquet(tsv, parquet)
    print(f"Ready: {parquet}")


if __name__ == "__main__":
    main()
