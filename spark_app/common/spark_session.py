from pyspark.sql import SparkSession


def build_spark_session(app_name: str, config: dict) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if "spark.master" not in config:
        builder = builder.master("local[*]")
    for key, value in config.items():
        builder = builder.config(key, str(value))

    return builder.getOrCreate()
