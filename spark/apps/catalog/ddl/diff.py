"""Compare a declared table with the one in the catalog. Pure logic, no Spark session."""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from pyspark.sql.types import (
    ByteType,
    CharType,
    DataType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StructField,
    StructType,
    VarcharType,
)

# Iceberg silently stores these as another type, so the file would never match the table.
STORED_AS = {ByteType: "INT", ShortType: "INT", CharType: "STRING", VarcharType: "STRING"}


@dataclass(frozen=True)
class TableDef:
    name: str
    schema: StructType
    partitioning: tuple[str, ...] = ()
    properties: dict[str, str] = field(default_factory=dict)


@dataclass
class TablePlan:
    """Statements to run, and differences that are only reported (warnings) or stop the run (errors)."""

    name: str
    statements: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def plan_table(declared: TableDef, actual: TableDef | None, create_sql: str) -> TablePlan:
    plan = TablePlan(declared.name)
    for column in declared.schema:
        stored_as = STORED_AS.get(type(column.dataType))
        if stored_as:
            plan.errors.append(
                f"{column.name}: Iceberg stores {column.dataType.simpleString()} as {stored_as}, declare {stored_as}"
            )

    if actual is None:
        namespace = declared.name.rpartition(".")[0]
        plan.statements = [f"CREATE NAMESPACE IF NOT EXISTS {namespace}", create_sql]
        return plan

    _plan_columns(plan, declared, actual)

    if _normalized(declared.partitioning) != _normalized(actual.partitioning):
        plan.errors.append(
            f"partitioning: table has {list(actual.partitioning)}, file has {list(declared.partitioning)} (not automatic)"
        )
    for key, value in declared.properties.items():
        if actual.properties.get(key) != value:
            plan.errors.append(
                f"property {key}: table has {actual.properties.get(key)!r}, file has {value!r} (not automatic)"
            )
    return plan


def _plan_columns(plan: TablePlan, declared: TableDef, actual: TableDef) -> None:
    existing = {column.name.lower(): column for column in actual.schema}
    previous: str | None = None
    for column in declared.schema:
        current = existing.pop(column.name.lower(), None)
        if current is None:
            _plan_new_column(plan, column, previous)
        else:
            _plan_existing_column(plan, column, current)
        previous = column.name

    for column in existing.values():
        plan.warnings.append(f"{column.name}: in the table but not in the file, kept")


def _plan_new_column(plan: TablePlan, column: StructField, previous: str | None) -> None:
    if not column.nullable:
        plan.errors.append(f"{column.name}: a column added to an existing table cannot be NOT NULL")
        return
    # Keep the file's order, so positional INSERTs mean the same on new and altered tables.
    position = f"AFTER `{previous}`" if previous else "FIRST"
    comment = _comment(column)
    comment_sql = f" COMMENT '{_escape(comment)}'" if comment else ""
    plan.statements.append(
        f"ALTER TABLE {plan.name} ADD COLUMN `{column.name}` {column.dataType.simpleString()}{comment_sql} {position}"
    )


def _plan_existing_column(plan: TablePlan, column: StructField, current: StructField) -> None:
    if column.dataType != current.dataType:
        if is_widening(current.dataType, column.dataType):
            plan.statements.append(
                f"ALTER TABLE {plan.name} ALTER COLUMN `{current.name}` TYPE {column.dataType.simpleString()}"
            )
        else:
            plan.errors.append(
                f"{column.name}: cannot change {current.dataType.simpleString()} to {column.dataType.simpleString()}, "
                "add a new column instead"
            )
    if column.nullable != current.nullable:
        plan.errors.append(f"{column.name}: NOT NULL differs between table and file (not automatic)")
    if _comment(column) != _comment(current):
        plan.warnings.append(f"{column.name}: comment differs between table and file, not applied")


def is_widening(old: DataType, new: DataType) -> bool:
    """The type changes Iceberg allows without rewriting data."""
    if isinstance(old, DecimalType) and isinstance(new, DecimalType):
        return new.scale == old.scale and new.precision > old.precision
    return (type(old), type(new)) in {(IntegerType, LongType), (FloatType, DoubleType)}


def _normalized(partitioning: tuple[str, ...]) -> list[str]:
    """DAY(ts), days(ts) and Days(TS) are the same transform; Iceberg reports days(ts)."""
    return [re.sub(r"^(year|month|day|hour)\(", r"\1s(", transform.lower()) for transform in partitioning]


def _comment(column: StructField) -> str:
    return (column.metadata or {}).get("comment", "")


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("'", "\\'")
