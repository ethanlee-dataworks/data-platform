"""Connect conversions to the ads seen before them, and share each conversion among its clicks."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

LOOKBACK_DAYS = 30
HALF_LIFE_S = 7 * 86_400


def with_journey_start(conversions: DataFrame) -> DataFrame:
    """A journey starts 30 days before the conversion, or at the user's previous one for the campaign.

    `conversions` must cover the lookback, or an earlier conversion is missed.
    """
    history = Window.partitionBy("user_id", "campaign_id").orderBy("conversion_ts", "conversion_key")
    return conversions.withColumn(
        "journey_start_ts",
        F.greatest(
            F.col("conversion_ts") - F.make_dt_interval(F.lit(LOOKBACK_DAYS)),
            F.lag("conversion_ts").over(history),
        ),
    )


def build_journeys(conversions: DataFrame, impressions: DataFrame, clicks: DataFrame) -> DataFrame:
    """One row per conversion and touch. A conversion without any touch has no row."""
    keys = ["user_id", "campaign_id"]
    touches = clicks.select(
        *keys,
        F.col("click_id").alias("touch_id"),
        F.lit("click").alias("touch_type"),
        "impression_id",
        F.col("event_ts").alias("touch_ts"),
    ).unionByName(
        impressions.where("NOT is_clicked").select(
            *keys,
            F.col("impression_id").alias("touch_id"),
            F.lit("view").alias("touch_type"),
            "impression_id",
            F.col("event_ts").alias("touch_ts"),
        )
    )

    # A day has at most about 13k conversions, against 31 days of touches.
    matched = touches.join(F.broadcast(conversions), keys).where(
        "touch_ts > journey_start_ts AND touch_ts <= conversion_ts"
    )
    journey = Window.partitionBy("conversion_key")
    is_click = F.col("touch_type") == "click"
    order = Window.partitionBy("conversion_key", "touch_type").orderBy("touch_ts", "touch_id")
    return matched.select(
        "conversion_key",
        "touch_id",
        "touch_type",
        "impression_id",
        "touch_ts",
        (F.unix_timestamp("conversion_ts") - F.unix_timestamp("touch_ts")).alias("lag_s"),
        F.when(is_click, F.row_number().over(order)).alias("click_seq"),
        F.count_if(is_click).over(journey).cast("int").alias("clicks_in_journey"),
        F.count_if(~is_click).over(journey).cast("int").alias("views_in_journey"),
        "journey_start_ts",
        "conversion_ts",
        *keys,
        "criteo_attributed",
    )


def attribute(journeys: DataFrame) -> DataFrame:
    """One row per conversion, click and model, leaving out clicks that get no credit."""
    clicks = journeys.where("touch_type = 'click'")
    weight = F.pow(F.lit(2.0), -F.col("lag_s") / F.lit(HALF_LIFE_S))
    is_last = F.col("click_seq") == F.col("clicks_in_journey")

    models: dict[str, Column] = {
        "last_click": is_last.cast("double"),
        "first_click": (F.col("click_seq") == 1).cast("double"),
        "linear": 1 / F.col("clicks_in_journey"),
        "time_decay_7d": weight / F.sum(weight).over(Window.partitionBy("conversion_key")),
    }
    credits = F.array(
        *(F.struct(F.lit(name).alias("model"), credit.alias("credit")) for name, credit in models.items())
    )
    return (
        clicks.withColumn("credits", credits)
        .select("*", F.inline("credits"))
        .where("credit > 0")
        .select(
            "conversion_key",
            F.col("touch_id").alias("click_id"),
            "model",
            "credit",
            "touch_ts",
            F.to_date("touch_ts").alias("touch_date"),
            "lag_s",
            "conversion_ts",
            "user_id",
            "campaign_id",
            "criteo_attributed",
        )
    )
