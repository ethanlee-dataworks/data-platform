"""Read one day of landing files, only when the day is complete and has the expected columns."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def read_day(spark: SparkSession, path: str, schema: StructType, complete_marker: str) -> DataFrame:
    names = _list(spark, path)
    if complete_marker not in names:
        raise FileNotFoundError(f"{path} is not complete: no {complete_marker}")

    # A day without events has only the marker. Spark cannot infer a schema from that.
    if any(not name.startswith(("_", ".")) for name in names):
        _check_columns(path, actual=spark.read.parquet(path).schema, expected=schema)
    return spark.read.schema(schema).parquet(path)


def _check_columns(path: str, actual: StructType, expected: StructType) -> None:
    """Reading with a schema turns a missing column into NULLs and drops a new one, both silently."""
    in_files = {(field.name, field.dataType.simpleString()) for field in actual}
    in_table = {(field.name, field.dataType.simpleString()) for field in expected}
    if in_files != in_table:
        raise ValueError(
            f"{path} does not match the table: "
            f"only in files {sorted(in_files - in_table)}, only in table {sorted(in_table - in_files)}"
        )


def _list(spark: SparkSession, path: str) -> set[str]:
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(hadoop_path):
        return set()
    return {status.getPath().getName() for status in fs.listStatus(hadoop_path)}
