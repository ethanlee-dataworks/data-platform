"""Make homelab's Iceberg tables match the CREATE TABLE files under catalog/ddl/.

Trigger it after a DDL change is merged and its Spark image is built. New columns and wider
types are applied, anything else fails the run. The plan is in the driver log (Grafana).
"""

from airflow.sdk import DAG, Param
from common.spark import spark_app

with DAG(
    dag_id="catalog_ddl",
    description="Apply catalog/ddl/ to the Iceberg catalogs",
    doc_md=__doc__,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["catalog"],
    params={
        "layer": Param(None, type=["null", "string"], enum=[None, "bronze", "silver", "gold"]),
        "domain": Param(None, type=["null", "string"], description="Needs layer"),
        "table": Param(None, type=["null", "string"], description="Needs layer and domain"),
        "dry_run": Param(False, type="boolean", description="Only log the plan"),
    },
):
    spark_app(
        "catalog.ddl",
        task_id="apply",
        args={
            "layer": "{{ params.layer or '' }}",
            "domain": "{{ params.domain or '' }}",
            "table": "{{ params.table or '' }}",
            "dry_run": "{{ params.dry_run }}",
        },
    )
