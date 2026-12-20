from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.apps.ad_attribution.day import in_days, replace_day
from spark.apps.ad_attribution.quality import require_all, require_not_null, require_unique
from spark.apps.ad_attribution.silver_conversions.transforms import clean_conversions
from spark.platform.bases.batch import SparkBatchAppBase


class SilverConversionsApp(SparkBatchAppBase):
    """Clean one day of conversions into silver.criteo.conversions."""

    def run(self, spark: SparkSession) -> None:
        bronze = spark.table(self.input().table("bronze.criteo.conversions")).where(F.col("dt") == self.ymd)
        conversions = clean_conversions(bronze).persist()

        # Two rows left for one key means the advertiser sent conflicting values.
        require_unique(conversions, "conversion_key")
        require_not_null(conversions, "conversion_id", "user_id", "campaign_id", "criteo_attributed")
        require_all(conversions, in_days("conversion_ts", self.ymd), f"conversion_ts outside {self.ymd}")

        replace_day(conversions, "silver.criteo.conversions", "conversion_ts", self.ymd)
        self.logger.info("Silver conversions | day=%s rows=%s", self.ymd, conversions.count())
