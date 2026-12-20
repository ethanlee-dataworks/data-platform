from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_conversions(conversions: DataFrame) -> DataFrame:
    """Different users share a conversion_id, so the key is conversion_id and user_id together."""
    sent = ["conversion_id", "user_id", "campaign_id", "conversion_ts", "criteo_attributed"]
    return conversions.dropDuplicates(sent).select(
        F.concat_ws(":", "conversion_id", "user_id").alias("conversion_key"),
        "conversion_id",
        "user_id",
        "campaign_id",
        "conversion_ts",
        (F.col("criteo_attributed") == 1).alias("criteo_attributed"),
        "_source_file",
        "_ingested_at",
    )
