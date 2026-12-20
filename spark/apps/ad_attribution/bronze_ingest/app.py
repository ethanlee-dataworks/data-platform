from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from spark.apps.ad_attribution.bronze_ingest.landing import read_day
from spark.platform.bases.batch import SparkBatchAppBase

# The file that says a day has fully arrived. The advertiser sends one file a day, so that file is enough.
COMPLETE_MARKERS = {
    "impressions": "_SUCCESS",
    "clicks": "_SUCCESS",
    "conversions": "conversions.parquet",
}
ADDED_COLUMNS = ("dt", "_source_file", "_ingested_at")


class BronzeIngestApp(SparkBatchAppBase):
    """Copy one day (--ymd) of landing files to bronze.criteo.<--table>, values unchanged."""

    def run(self, spark: SparkSession) -> None:
        table = self.extra_args.get("table")
        if table not in COMPLETE_MARKERS:
            raise ValueError(f"--table must be one of {', '.join(COMPLETE_MARKERS)}, got {table}")

        target = f"bronze.criteo.{table}"
        path = self.input().landing(f"criteo/{table}/dt={self.ymd}")
        landing_schema = StructType([f for f in spark.table(target).schema if f.name not in ADDED_COLUMNS])

        rows = read_day(spark, path, landing_schema, COMPLETE_MARKERS[table]).select(
            *landing_schema.names,
            F.lit(self.ymd).cast("date").alias("dt"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )
        # Not overwritePartitions(): that leaves old rows in place when the day is now empty.
        rows.writeTo(target).overwrite(F.col("dt") == F.lit(self.ymd).cast("date"))

        count = spark.table(target).where(F.col("dt") == F.lit(self.ymd).cast("date")).count()
        self.logger.info("Ingested %s → %s | dt=%s rows=%s", path, target, self.ymd, count)
