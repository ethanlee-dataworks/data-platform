from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.apps.ad_attribution.day import in_days, replace_day
from spark.apps.ad_attribution.quality import require_all, require_unique
from spark.apps.ad_attribution.silver_attribution.transforms import (
    LOOKBACK_DAYS,
    attribute,
    build_journeys,
    with_journey_start,
)
from spark.platform.bases.batch import SparkBatchAppBase


class SilverAttributionApp(SparkBatchAppBase):
    """Build the journeys and credits of one day's conversions. Needs 30 earlier days in silver."""

    def run(self, spark: SparkSession) -> None:
        def silver(table: str, ts_column: str):
            rows = spark.table(self.input().table(f"silver.criteo.{table}"))
            return rows.where(in_days(ts_column, self.ymd, lookback=LOOKBACK_DAYS))

        history = with_journey_start(silver("conversions", "conversion_ts"))
        conversions = history.where(in_days("conversion_ts", self.ymd)).persist()
        journeys = build_journeys(
            conversions, silver("impressions", "event_ts"), silver("clicks", "event_ts")
        ).persist()
        attribution = attribute(journeys).persist()

        require_unique(journeys, "conversion_key", "touch_id")
        totals = attribution.groupBy("conversion_key", "model").agg(F.sum("credit").alias("credit"))
        require_all(totals, F.abs(F.col("credit") - 1) < 1e-9, "credits that do not add up to 1")

        replace_day(journeys, "silver.criteo.user_journeys", "conversion_ts", self.ymd)
        replace_day(attribution, "silver.criteo.attribution", "conversion_ts", self.ymd)

        total = conversions.count()
        credited = totals.select("conversion_key").distinct().count()
        self.logger.info("Attribution | day=%s conversions=%s without_click=%s", self.ymd, total, total - credited)
