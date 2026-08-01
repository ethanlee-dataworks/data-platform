from unittest.mock import MagicMock

from pyspark.sql import SparkSession

from spark_app.common.spark_session import build_spark_session


def test_build_spark_session_applies_all_configs(monkeypatch):
    builder = MagicMock()
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    monkeypatch.setattr(SparkSession, "builder", builder)

    config = {
        "spark.master": "local[*]",
        "spark.sql.shuffle.partitions": "4",
    }

    build_spark_session("test", config)

    builder.config.assert_any_call("spark.master", "local[*]")
    builder.config.assert_any_call("spark.sql.shuffle.partitions", "4")
    builder.master.assert_not_called()


def test_build_spark_session_defaults_master_when_missing(monkeypatch):
    builder = MagicMock()
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    monkeypatch.setattr(SparkSession, "builder", builder)

    build_spark_session("test", {"spark.sql.shuffle.partitions": "4"})

    builder.master.assert_called_once_with("local[*]")
