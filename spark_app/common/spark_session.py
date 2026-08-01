from pyspark.sql import SparkSession


def _stringify(value: object) -> str:
    # Spark configs that take multiple values (spark.jars.packages, spark.jars, ...) are
    # comma-separated strings on the wire — writing them as a yaml list is easier to read
    # and diff, so join here rather than forcing one long comma-joined line in yaml.
    if isinstance(value, list):
        return ",".join(str(item) for item in value)
    return str(value)


def build_spark_session(app_name: str, config: dict) -> SparkSession:
    spark_config = config.get("spark", {})
    master = spark_config.get("master", "local[*]")
    configs = spark_config.get("configs") or {}

    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in configs.items():
        builder = builder.config(key, _stringify(value))

    return builder.getOrCreate()
