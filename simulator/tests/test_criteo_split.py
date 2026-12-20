import uuid
from datetime import date

import duckdb
import pytest

from simulator.criteo import split
from simulator.criteo.download import COLUMNS, DOUBLE_COLUMNS

DAY = split.DAY_SECONDS
JAN_1, JAN_2 = date(2024, 1, 1), date(2024, 1, 2)
NO_CONVERSION = {"conversion": 0, "conversion_timestamp": -1, "conversion_id": -1, "attribution": 0}


def row(timestamp, uid, campaign=7, click=0, **values):
    return {**dict.fromkeys(COLUMNS, 0), **NO_CONVERSION, "timestamp": timestamp, "uid": uid, "campaign": campaign} | {
        "click": click,
        **values,
    }


def converted(at, conversion_id, attribution=1):
    return {
        "click": 1,
        "conversion": 1,
        "conversion_timestamp": at,
        "conversion_id": conversion_id,
        "attribution": attribution,
    }


ROWS = [
    row(5, uid=1),
    row(10, uid=1, **converted(DAY + 60, conversion_id=100)),
    row(20, uid=1, **converted(DAY + 60, conversion_id=100)),
    # Another user's conversion with the same conversion_id.
    row(30, uid=2, **converted(DAY + 90, conversion_id=100, attribution=0)),
    row(DAY, uid=3, click=1),
]


@pytest.fixture
def connect(tmp_path):
    def _connect(rows):
        source = tmp_path / "criteo.parquet"
        columns = ", ".join(f'"{c}" {"DOUBLE" if c in DOUBLE_COLUMNS else "BIGINT"}' for c in COLUMNS)
        con = duckdb.connect()
        con.execute(f"CREATE TABLE t ({columns})")
        con.executemany(
            f"INSERT INTO t VALUES ({', '.join('?' * len(COLUMNS))})", [[r[c] for c in COLUMNS] for r in rows]
        )
        con.execute(f"COPY t TO '{source}' (FORMAT parquet)")
        return split.connect(str(source))

    return _connect


def read(con, path, columns="*"):
    return con.execute(f"SELECT {columns} FROM '{path}'").fetchall()


def test_uuid5_matches_the_standard(connect):
    con = connect(ROWS)
    names = [f"{i}:{i * 31}:{i * 7}" for i in range(200)]
    actual = [con.execute("SELECT uuid5(?)", [name]).fetchall()[0][0] for name in names]
    assert actual == [str(uuid.uuid5(split.ID_NAMESPACE, name)) for name in names]


def test_rows_go_to_the_day_they_happened(connect, tmp_path):
    con = connect(ROWS)
    assert split.split_day(con, str(tmp_path), JAN_1) == {"impressions": 4, "clicks": 3, "conversions": 0}
    assert split.split_day(con, str(tmp_path), JAN_2) == {"impressions": 1, "clicks": 1, "conversions": 2}

    times = read(con, tmp_path / "impressions/dt=2024-01-02/part-0.parquet", "event_ts::VARCHAR")
    assert times == [("2024-01-02 00:00:00+00",)]


def test_one_conversion_per_user_even_when_the_id_is_shared(connect, tmp_path):
    con = connect(ROWS)
    split.split_day(con, str(tmp_path), JAN_2)
    path = tmp_path / "conversions/dt=2024-01-02/conversions.parquet"
    assert read(con, path, "conversion_id, user_id, criteo_attributed") == [(100, 1, 1), (100, 2, 0)]


def test_impressions_and_clicks_do_not_reveal_conversions(connect, tmp_path):
    con = connect(ROWS)
    split.split_day(con, str(tmp_path), JAN_1)
    for table in ("impressions", "clicks"):
        path = tmp_path / table / "dt=2024-01-01/part-0.parquet"
        columns = {name for name, *_ in con.execute(f"DESCRIBE SELECT * FROM '{path}'").fetchall()}
        assert not columns & {
            "conversion",
            "conversion_id",
            "conversion_timestamp",
            "attribution",
            "click_pos",
            "click_nb",
        }


def test_clicks_point_to_their_impression(connect, tmp_path):
    con = connect(ROWS)
    split.split_day(con, str(tmp_path), JAN_1)
    impressions = {i for (i,) in read(con, tmp_path / "impressions/dt=2024-01-01/part-0.parquet", "impression_id")}
    clicks = read(con, tmp_path / "clicks/dt=2024-01-01/part-0.parquet", "click_id, impression_id")
    assert len({click_id for click_id, _ in clicks}) == 3
    assert {impression_id for _, impression_id in clicks} <= impressions


def test_rerun_replaces_the_same_files(connect, tmp_path):
    con = connect(ROWS)
    split.split_day(con, str(tmp_path / "out"), JAN_1)
    first = {p: p.read_bytes() for p in (tmp_path / "out").rglob("*") if p.is_file()}
    split.split_day(con, str(tmp_path / "out"), JAN_1)
    assert {p: p.read_bytes() for p in (tmp_path / "out").rglob("*") if p.is_file()} == first


def test_days_without_ads_are_complete_but_empty(connect, tmp_path):
    con = connect(ROWS)
    split.split_day(con, str(tmp_path), date(2024, 2, 1))
    files = sorted(p.name for p in (tmp_path / "impressions/dt=2024-02-01").iterdir())
    assert files == ["_SUCCESS"]
    assert (tmp_path / "impressions/dt=2024-02-01/_SUCCESS").read_bytes() == b""


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (row(5, uid=1), "same"),
        (row(40, uid=1, **converted(DAY + 61, conversion_id=100)), "conflicting"),
        (row(31 * DAY, uid=9), "outside"),
    ],
)
def test_check_source_rejects_broken_assumptions(connect, extra, message):
    split.check_source(connect(ROWS))
    with pytest.raises(ValueError, match=message):
        split.check_source(connect([*ROWS, extra]))
