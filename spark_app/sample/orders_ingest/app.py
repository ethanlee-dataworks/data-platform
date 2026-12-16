from pyspark.sql import SparkSession

from spark_app.common.bases.batch import SparkBatchAppBase


class OrdersIngestApp(SparkBatchAppBase):
    """Read the sample orders parquet from landing and append it to bronze.sample.orders."""

    def run(self, spark: SparkSession) -> None:
        orders = spark.read.parquet(self.input().landing("sample/orders/orders.parquet"))
        row_count = orders.count()
        orders.writeTo("bronze.sample.orders").append()
        self.logger.info("Ingested orders | rows=%s → bronze.sample.orders", row_count)
