# Scala UDFs

Apps are written in PySpark. Built-in Spark functions come first. When a per-row calculation cannot be expressed well with them, write it in Scala: the function runs inside the executor's JVM, so rows are never sent to a Python process.

```
spark/udf/
├── build.sbt                    # Scala and Spark versions, same as pyspark in pyproject.toml
├── project/build.properties     # sbt version
└── src/main/scala/io/revelly/udf/
    └── Tokens.scala             # the logic, and one class per UDF
```

## Write one

Keep the logic in a plain function and add a small class that Spark can call. Use boxed types such as `Integer` so that null can go in and out.

```scala
class TokenLcs extends UDF2[String, String, Integer] {
  override def call(a: String, b: String): Integer =
    if (a == null || b == null) null else Tokens.lcs(a, b)
}
```

## Use it

```python
from spark.platform.scala_udf import scala_udf

token_lcs = scala_udf(spark, "TokenLcs", "int")
df.withColumn("similarity", token_lcs("query_tokens", "title_tokens"))
```

`scala_udf` registers the class with `spark.udf.registerJavaFunction`, so `TokenLcs(...)` also works in SQL. The return type is not checked against the class when it is registered: a wrong one fails later, while the job runs (`FAILED_EXECUTE_UDF`).

## How the JAR gets to Spark

| Where   | JAR                                                                                             |
| ------- | ----------------------------------------------------------------------------------------------- |
| local   | `mise run udf:build` writes `spark/udf/target/data-platform-udf.jar`; `spark.jars` points to it |
| homelab | A build stage in `docker/spark/Dockerfile` makes it and copies it to `$SPARK_HOME/jars`         |

`mise run spark-app`, `mise run test` and `mise run setup` build it first, and skip that when no source changed. Without the JAR, only apps that call `scala_udf` fail.

## Test it

`spark/tests/test_scala_udf.py` calls the UDFs through PySpark, so one test covers the logic, null handling, registration and the return type.
