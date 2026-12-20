"""Turn one day of landing files into bronze, silver and gold.

Catchup replays the dataset's 61 days in order. Each table is written by one run at a time:
attribution needs the 30 days before it, and parallel commits to one Iceberg table conflict.
A day that has not fully landed fails in bronze. Clear a run to redo its day.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from common.pod import image_pod
from common.spark import spark_app

ONE_DAY_AT_A_TIME = {"max_active_tis_per_dag": 1, "depends_on_past": True}

with DAG(
    dag_id="ad_attribution_daily",
    description="Criteo: landing → bronze → silver → gold",
    doc_md=__doc__,
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2024, 3, 1, tz="UTC"),
    catchup=True,
    # Each Spark task is three pods. These two limits keep them inside the compute quota.
    max_active_runs=2,
    max_active_tasks=2,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["ad_attribution"],
):

    def app(name: str, task_id: str, **args: str):
        return spark_app(
            f"ad_attribution.{name}",
            task_id=task_id,
            args={"ymd": "{{ ds }}", "hms": "000000", **args},
            **ONE_DAY_AT_A_TIME,
        )

    bronze = {
        table: app("bronze_ingest", f"bronze_{table}", table=table)
        for table in ("impressions", "clicks", "conversions")
    }
    silver_events = app("silver_events", "silver_events")
    silver_conversions = app("silver_conversions", "silver_conversions")
    silver_attribution = app("silver_attribution", "silver_attribution")
    gold = image_pod(
        "dbt",
        ["dbt", "build", "--target", "homelab", "--vars", "{ymd: '{{ ds }}'}"],
        task_id="gold",
        secret="dbt-env",
        memory="2Gi",
        **ONE_DAY_AT_A_TIME,
    )

    [bronze["impressions"], bronze["clicks"]] >> silver_events
    bronze["conversions"] >> silver_conversions
    [silver_events, silver_conversions] >> silver_attribution >> gold
