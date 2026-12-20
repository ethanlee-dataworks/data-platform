import pytest
from pyspark.sql.types import LongType, StringType, StructField, StructType

from spark.apps.ad_attribution.bronze_ingest.landing import read_day

SCHEMA = StructType([StructField("click_id", StringType()), StructField("user_id", LongType())])
MARKER = "_SUCCESS"


@pytest.fixture
def day(spark_session, tmp_path):
    """Write one landing day. Spark adds the _SUCCESS file itself."""

    def _day(rows, schema="click_id STRING, user_id BIGINT"):
        path = tmp_path / "dt=2024-01-01"
        spark_session.createDataFrame(rows, schema).write.parquet(str(path))
        return path

    return _day


def test_reads_a_complete_day(spark_session, day):
    rows = read_day(spark_session, str(day([("a", 1), ("b", 2)])), SCHEMA, MARKER).collect()
    assert sorted(tuple(row) for row in rows) == [("a", 1), ("b", 2)]


def test_day_with_only_the_marker_is_empty(spark_session, tmp_path):
    (tmp_path / MARKER).touch()
    assert read_day(spark_session, str(tmp_path), SCHEMA, MARKER).collect() == []


def test_incomplete_day_fails(spark_session, day):
    path = day([("a", 1)])
    (path / MARKER).unlink()
    with pytest.raises(FileNotFoundError, match="not complete"):
        read_day(spark_session, str(path), SCHEMA, MARKER)


def test_missing_day_fails(spark_session, tmp_path):
    with pytest.raises(FileNotFoundError, match="not complete"):
        read_day(spark_session, str(tmp_path / "dt=2024-01-02"), SCHEMA, MARKER)


@pytest.mark.parametrize(
    ("rows", "schema", "message"),
    [
        ([("a",)], "click_id STRING", "only in table .*user_id"),
        ([("a", 1, 2)], "click_id STRING, user_id BIGINT, extra BIGINT", "only in files .*extra"),
        ([("a", "1")], "click_id STRING, user_id STRING", "user_id"),
    ],
)
def test_different_columns_fail(spark_session, day, rows, schema, message):
    with pytest.raises(ValueError, match=message):
        read_day(spark_session, str(day(rows, schema)), SCHEMA, MARKER)
