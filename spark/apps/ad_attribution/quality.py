"""Checks that stop a run before it writes bad rows."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


class QualityError(ValueError):
    pass


def require_unique(rows: DataFrame, *key: str) -> None:
    _require_empty(rows.groupBy(*key).count().where("count > 1"), f"duplicate {', '.join(key)}")


def require_all(rows: DataFrame, condition: Column, what: str) -> None:
    """Fail when the condition is false or NULL for any row."""
    _require_empty(rows.where(~F.coalesce(condition, F.lit(False))), what)


def require_not_null(rows: DataFrame, *columns: str) -> None:
    for column in columns:
        _require_empty(rows.where(F.col(column).isNull()), f"NULL {column}")


def _require_empty(bad: DataFrame, what: str) -> None:
    count = bad.count()
    if count:
        raise QualityError(f"{count} rows with {what}, e.g. {bad.first().asDict()}")
