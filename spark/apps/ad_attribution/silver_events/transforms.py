from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATEGORIES = [f"cat{i}" for i in range(1, 10)]


def clean_clicks(clicks: DataFrame) -> DataFrame:
    return clicks.select("click_id", "impression_id", "event_ts", "user_id", "campaign_id", "_ingested_at")


def clean_impressions(impressions: DataFrame, clicks: DataFrame) -> DataFrame:
    """`clicks` is the same day: a click has the time of its impression."""
    clicked = clicks.select("impression_id", F.lit(True).alias("is_clicked")).distinct()
    return impressions.join(clicked, "impression_id", "left").select(
        "impression_id",
        "event_ts",
        "user_id",
        "campaign_id",
        "cost",
        "cpo",
        F.expr("nullif(time_since_last_click, -1)").alias("time_since_last_click_s"),
        F.coalesce("is_clicked", F.lit(False)).alias("is_clicked"),
        *CATEGORIES,
        "_ingested_at",
    )
