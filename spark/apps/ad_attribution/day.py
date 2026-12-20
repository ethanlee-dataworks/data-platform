"""One UTC day of a silver table: the filter to read it and the overwrite to replace it."""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def in_days(column: str, ymd: str, lookback: int = 0) -> Column:
    """`column` falls on `ymd` or the `lookback` days before it."""
    last = date.fromisoformat(ymd)
    start, end = last - timedelta(days=lookback), last + timedelta(days=1)
    return (F.col(column) >= F.lit(str(start)).cast("timestamp")) & (F.col(column) < F.lit(str(end)).cast("timestamp"))


def replace_day(rows: DataFrame, table: str, ts_column: str, ymd: str) -> None:
    """Replace the day even when `rows` is empty, which overwritePartitions() would not do."""
    rows.writeTo(table).overwrite(in_days(ts_column, ymd))
