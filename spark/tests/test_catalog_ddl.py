from unittest.mock import MagicMock

import pytest

from spark.apps.catalog.ddl import app as ddl_app
from spark.apps.catalog.ddl.app import CatalogDdlApp


@pytest.fixture
def ddl_root(tmp_path, monkeypatch):
    root = tmp_path / "ddl"
    (root / "bronze" / "sample").mkdir(parents=True)
    (root / "bronze" / "sample" / "orders.sql").write_text(
        "CREATE TABLE IF NOT EXISTS ${layer}.${domain}.${table} (id bigint) USING iceberg;"
    )
    monkeypatch.setattr(ddl_app, "DDL_ROOT", root)
    return root


def test_run_applies_ddl(ddl_root):
    app = CatalogDdlApp(
        app_name="catalog.ddl",
        env="local",
        config={},
        extra_args={"layer": "bronze", "domain": "sample", "table": "orders"},
    )
    spark = MagicMock()

    app.run(spark)

    executed = [call.args[0] for call in spark.sql.call_args_list]
    assert executed[0] == "CREATE NAMESPACE IF NOT EXISTS bronze.sample"
    assert any(stmt.startswith("CREATE TABLE IF NOT EXISTS bronze.sample.orders") for stmt in executed)


def test_run_drops_table(ddl_root):
    app = CatalogDdlApp(
        app_name="catalog.ddl",
        env="local",
        config={},
        extra_args={"layer": "bronze", "domain": "sample", "table": "orders", "drop": "true"},
    )
    spark = MagicMock()

    app.run(spark)

    spark.sql.assert_called_once_with("DROP TABLE IF EXISTS bronze.sample.orders")


def test_run_drop_requires_table(ddl_root):
    app = CatalogDdlApp(
        app_name="catalog.ddl",
        env="local",
        config={},
        extra_args={"drop": "true"},
    )
    spark = MagicMock()

    with pytest.raises(ValueError, match="--drop requires"):
        app.run(spark)


def test_run_rejects_unknown_layer(ddl_root):
    app = CatalogDdlApp(app_name="catalog.ddl", env="local", config={}, extra_args={"layer": "refined"})

    with pytest.raises(ValueError, match="layer must be one of"):
        app.run(MagicMock())
