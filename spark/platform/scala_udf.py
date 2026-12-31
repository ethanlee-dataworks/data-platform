"""Use a Scala UDF from spark/udf/ in a PySpark app."""

from collections.abc import Callable

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

SCALA_PACKAGE = "io.revelly.udf"


def scala_udf(spark: SparkSession, class_name: str, return_type: str) -> Callable[..., Column]:
    """Register the class under its own name, for SQL too, and return a function that takes columns.

    `return_type` must match what the class returns: a wrong one only fails when the job runs.
    """
    spark.udf.registerJavaFunction(class_name, f"{SCALA_PACKAGE}.{class_name}", return_type)
    return lambda *columns: F.call_function(class_name, *columns)
