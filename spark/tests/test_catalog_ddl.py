from unittest.mock import MagicMock

import pytest
from pyspark.sql.types import StructType

from spark.apps.catalog.ddl import app as ddl_app
from spark.apps.catalog.ddl.app import CatalogDdlApp
from spark.apps.catalog.ddl.diff import TableDef, plan_table

NAME = "bronze.sample.orders"
CREATE_SQL = f"CREATE TABLE IF NOT EXISTS {NAME} (...)"


def table(*columns: tuple, **kwargs) -> TableDef:
    """Columns as (name, type) or (name, type, nullable) or (name, type, nullable, comment)."""
    schema = StructType()
    for name, data_type, *rest in columns:
        nullable, comment = (*rest, *(True, "")[len(rest) :])
        schema.add(name, data_type, nullable, {"comment": comment} if comment else {})
    return TableDef(NAME, schema, **kwargs)


def test_missing_table_is_created_with_its_namespace():
    plan = plan_table(table(("id", "long")), None, CREATE_SQL)

    assert plan.statements == ["CREATE NAMESPACE IF NOT EXISTS bronze.sample", CREATE_SQL]


def test_same_table_needs_nothing():
    plan = plan_table(table(("id", "long")), table(("ID", "long"), properties={"owner": "x"}), CREATE_SQL)

    assert (plan.statements, plan.warnings, plan.errors) == ([], [], [])


def test_partition_transforms_match_however_they_are_spelled():
    declared = table(("ts", "timestamp"), partitioning=("DAY(ts)", "bucket(4, TS)"))
    actual = table(("ts", "timestamp"), partitioning=("days(ts)", "bucket(4, ts)"))

    assert plan_table(declared, actual, CREATE_SQL).errors == []


def test_new_columns_keep_the_file_order():
    declared = table(("first", "date"), ("id", "long"), ("a", "string", True, "it's"), ("b", "decimal(10,2)"))

    plan = plan_table(declared, table(("id", "long")), CREATE_SQL)

    assert plan.statements == [
        f"ALTER TABLE {NAME} ADD COLUMN `first` date FIRST",
        f"ALTER TABLE {NAME} ADD COLUMN `a` string COMMENT 'it\\'s' AFTER `id`",
        f"ALTER TABLE {NAME} ADD COLUMN `b` decimal(10,2) AFTER `a`",
    ]
    assert plan.errors == []


@pytest.mark.parametrize(("old", "new"), [("integer", "long"), ("float", "double"), ("decimal(10,2)", "decimal(12,2)")])
def test_wider_type_is_applied_and_narrower_is_an_error(old, new):
    widened = plan_table(table(("c", new)), table(("c", old)), CREATE_SQL)
    narrowed = plan_table(table(("c", old)), table(("c", new)), CREATE_SQL)

    assert len(widened.statements) == 1 and widened.errors == []
    assert narrowed.statements == [] and len(narrowed.errors) == 1


def test_column_missing_from_the_file_is_kept_with_a_warning():
    plan = plan_table(table(("id", "long")), table(("id", "long"), ("old", "string")), CREATE_SQL)

    assert plan.statements == [] and plan.errors == []
    assert plan.warnings == ["old: in the table but not in the file, kept"]


@pytest.mark.parametrize(
    ("declared", "actual"),
    [
        (table(("id", "long"), ("n", "string", False)), table(("id", "long"))),
        (table(("id", "long", False)), table(("id", "long"))),
        (table(("id", "long"), partitioning=("identity(id)",)), table(("id", "long"))),
        (table(("id", "long"), properties={"format-version": "3"}), table(("id", "long"))),
        (table(("id", "short")), None),
    ],
    ids=["new-not-null", "nullability", "partitioning", "property", "type-iceberg-rewrites"],
)
def test_changes_that_are_not_automatic_are_errors(declared, actual):
    assert len(plan_table(declared, actual, CREATE_SQL).errors) == 1


@pytest.fixture
def run_app(tmp_path, monkeypatch):
    """Runs the app on two DDL files with parsing and catalog reads stubbed; returns executed SQL."""
    for name in ("orders", "refunds"):
        path = tmp_path / "bronze" / "sample" / f"{name}.sql"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"CREATE {name}")
    monkeypatch.setattr(ddl_app, "DDL_ROOT", tmp_path)
    monkeypatch.setattr(ddl_app, "load_table", lambda spark, name: None)

    def fake_parse(spark, sql, name):
        if name in fake_parse.broken:
            raise ValueError("bad file")
        return TableDef(name, StructType().add("id", "long"))

    fake_parse.broken = set()
    monkeypatch.setattr(ddl_app, "parse_ddl", fake_parse)

    def run(*, broken=(), **extra_args):
        fake_parse.broken = set(broken)
        spark = MagicMock()
        app = CatalogDdlApp(app_name="catalog.ddl", env="local", config={}, extra_args=extra_args)
        try:
            app.run(spark)
        finally:
            run.executed = [call.args[0] for call in spark.sql.call_args_list]
        return run.executed

    return run


def test_run_applies_every_file_and_treats_empty_args_as_unset(run_app):
    executed = run_app(layer="", domain="", table="", dry_run="False")

    assert executed[1::2] == ["CREATE orders", "CREATE refunds"]


def test_run_narrows_to_one_table(run_app):
    assert run_app(layer="bronze", domain="sample", table="orders")[1:] == ["CREATE orders"]


def test_dry_run_changes_nothing(run_app):
    assert run_app(dry_run="True") == []


def test_one_bad_file_stops_the_whole_run_before_any_change(run_app):
    with pytest.raises(ValueError, match="nothing applied: bronze.sample.refunds"):
        run_app(broken=["bronze.sample.refunds"])

    assert run_app.executed == []


def test_drop_needs_a_full_name(run_app):
    assert run_app(layer="bronze", domain="sample", table="orders", drop="true") == [f"DROP TABLE IF EXISTS {NAME}"]
    with pytest.raises(ValueError, match="--drop requires"):
        run_app(drop="true")


@pytest.mark.parametrize(
    ("extra_args", "error"),
    [({"layer": "refined"}, ValueError), ({"domain": "sample"}, ValueError), ({"layer": "gold"}, FileNotFoundError)],
)
def test_bad_scope_is_rejected(run_app, extra_args, error):
    with pytest.raises(error):
        run_app(**extra_args)
