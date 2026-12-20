from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.apps.ad_attribution.day import in_days, replace_day
from spark.apps.ad_attribution.quality import require_all, require_not_null, require_unique
from spark.apps.ad_attribution.silver_events.transforms import clean_clicks, clean_impressions
from spark.platform.bases.batch import SparkBatchAppBase


class SilverEventsApp(SparkBatchAppBase):
    """Clean one day of impressions and clicks into silver.criteo."""

    def run(self, spark: SparkSession) -> None:
        def bronze(table: str):
            return spark.table(self.input().table(f"bronze.criteo.{table}")).where(F.col("dt") == self.ymd)

        clicks = clean_clicks(bronze("clicks")).persist()
        impressions = clean_impressions(bronze("impressions"), clicks).persist()

        for rows, key in ((impressions, "impression_id"), (clicks, "click_id")):
            require_unique(rows, key)
            require_not_null(rows, key, "user_id", "campaign_id")
            require_all(rows, in_days("event_ts", self.ymd), f"event_ts outside {self.ymd}")
        require_all(impressions, F.col("cost") >= 0, "negative cost")

        clicked = impressions.where("is_clicked").count()
        if clicked != clicks.count():
            raise ValueError(f"{clicks.count()} clicks, but only {clicked} have their impression")

        replace_day(impressions, "silver.criteo.impressions", "event_ts", self.ymd)
        replace_day(clicks, "silver.criteo.clicks", "event_ts", self.ymd)
        self.logger.info("Silver events | day=%s impressions=%s clicks=%s", self.ymd, impressions.count(), clicked)
