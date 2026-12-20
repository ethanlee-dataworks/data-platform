"""Put Criteo data into the landing bucket, the way an ad server and an advertiser would send it.

Not part of the platform: it stands in for the outside world, so it is started by hand and has
its own bucket and key. The original dataset is uploaded once, to a bucket that Spark cannot
read, because it already says which clicks led to a conversion.
"""

from airflow.sdk import DAG, Param
from common.pod import image_pod

SOURCE = "s3://dataworks-homelab-source/criteo/criteo.parquet"
LANDING = "s3://dataworks-homelab-landing/criteo"

with DAG(
    dag_id="criteo_source",
    description="Simulated ad server and advertiser: fill landing with Criteo data",
    doc_md=__doc__,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["ad_attribution", "simulator"],
    params={
        "start": Param("2024-01-01", type="string", format="date", description="First day to send"),
        "end": Param("2024-03-01", type="string", format="date", description="Last day to send"),
    },
):
    common = {"secret": "simulator-env", "env": {"S3_ENDPOINT": "s3-homelab.revelly.io"}, "memory": "3Gi"}

    upload_original = image_pod(
        "simulator",
        ["python", "-m", "simulator.criteo.download", "--dir", "/tmp/criteo", "--parquet", SOURCE],
        task_id="upload_original",
        **common,
    )
    send = image_pod(
        "simulator",
        ["python", "-m", "simulator.criteo.split", "--source", SOURCE, "--out", LANDING]
        + ["--start", "{{ params.start }}", "--end", "{{ params.end }}"],
        task_id="send",
        **common,
    )
    upload_original >> send
