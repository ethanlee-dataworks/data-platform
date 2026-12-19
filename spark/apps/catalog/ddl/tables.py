"""Read a table definition from a DDL file (Spark's own parser) or from the catalog.

Both sides come from Spark's JVM API because PySpark exposes neither the parsed
CREATE TABLE nor a table's partition transforms.
"""

from __future__ import annotations

import json

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from spark.apps.catalog.ddl.diff import TableDef


def parse_ddl(spark: SparkSession, sql: str, expected_name: str) -> TableDef:
    """Parse one CREATE TABLE without running it. Spark rejects a second statement."""
    plan = spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
    if plan.getClass().getSimpleName() != "CreateTable":
        raise ValueError("file must hold a single CREATE TABLE (no ALTER, no AS SELECT)")

    name = plan.name().nameParts().mkString(".")
    if name != expected_name:
        raise ValueError(f"file defines {name}, but its path says {expected_name}")

    spec = plan.tableSpec()
    provider = spec.provider().get() if spec.provider().isDefined() else ""
    if provider.lower() != "iceberg":
        raise ValueError("table must be USING ICEBERG")

    transforms = plan.partitioning()
    to_java = spark._jvm.scala.jdk.javaapi.CollectionConverters.asJava
    return TableDef(
        name=name,
        schema=_schema(plan.tableSchema()),
        partitioning=tuple(transforms.apply(i).toString() for i in range(transforms.size())),
        properties=dict(to_java(spec.properties())),
    )


def load_table(spark: SparkSession, name: str) -> TableDef | None:
    """The table as the catalog has it now, or None if it does not exist."""
    if not spark.catalog.tableExists(name):
        return None

    layer, domain, table = name.split(".")
    namespace = spark.sparkContext._gateway.new_array(spark._jvm.java.lang.String, 1)
    namespace[0] = domain
    identifier = spark._jvm.org.apache.spark.sql.connector.catalog.Identifier.of(namespace, table)
    loaded = spark._jsparkSession.sessionState().catalogManager().catalog(layer).loadTable(identifier)
    return TableDef(
        name=name,
        schema=_schema(loaded.schema()),
        partitioning=tuple(transform.toString() for transform in loaded.partitioning()),
        properties=dict(loaded.properties()),
    )


def _schema(java_schema) -> StructType:
    return StructType.fromJson(json.loads(java_schema.json()))
