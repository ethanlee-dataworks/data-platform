from pyspark.sql import SparkSession

from spark_app.common.bases.batch import SparkBatchAppBase


class OrdersIngestApp(SparkBatchAppBase):
    """Read raw seed parquet from MinIO and append to refined Iceberg table."""

    def run(self, spark: SparkSession) -> None:
        orders = spark.read.parquet(f"s3a://{self.env}/raw/sample/orders/orders.parquet")
        row_count = orders.count()
        orders.writeTo(f"{self.env}.refined.sample.orders").append()
        self.logger.info("Ingested orders | rows=%s → refined.sample.orders", row_count)
