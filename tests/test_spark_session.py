from unittest.mock import MagicMock

from pyspark.sql import SparkSession

from spark_app.common.spark_session import build_spark_session


def test_build_spark_session_joins_list_configs(monkeypatch):
    builder = MagicMock()
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    monkeypatch.setattr(SparkSession, "builder", builder)

    config = {
        "spark": {
            "master": "local[*]",
            "configs": {
                "spark.jars.packages": ["a:b:1", "c:d:2"],
                "spark.sql.shuffle.partitions": "4",
            },
        }
    }

    build_spark_session("test", config)

    builder.config.assert_any_call("spark.jars.packages", "a:b:1,c:d:2")
    builder.config.assert_any_call("spark.sql.shuffle.partitions", "4")
