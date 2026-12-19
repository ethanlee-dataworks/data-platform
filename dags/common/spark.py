"""Run a data-platform Spark app on homelab from a DAG."""

import re
import sys
from collections.abc import Iterator
from pathlib import Path

from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# git-sync checks out the whole repo, so DAGs read the same submit settings as submit.py.
sys.path.append(str(Path(__file__).resolve().parents[2]))

from spark.platform.submit import HOMELAB_ENTRYPOINT_PATH, submit_properties  # noqa: E402


class SparkAppOperator(SparkSubmitOperator):
    """SparkSubmitOperator that finds the driver pod in any namespace.

    Spark provider 6.4.0 only recognizes "submission ID spark:<pod>", where `spark` is the
    namespace, so tracking fails right after the submit in any other one.
    """

    def _get_hook(self) -> SparkSubmitHook:
        hook = super()._get_hook()
        process_log = hook._process_spark_submit_log

        def find_driver_pod(lines: Iterator[str]) -> Iterator[str]:
            for line in lines:
                if match := re.search(r"submission ID [\w-]+:(\S+-driver)\b", line):
                    hook._kubernetes_driver_pod_name = match.group(1)
                yield line

        hook._process_spark_submit_log = lambda lines: process_log(find_driver_pod(lines))
        return hook


def spark_app(app_name: str, *, args: dict[str, str] | None = None, **kwargs) -> SparkAppOperator:
    """Submit `app_name` in cluster mode and follow its driver pod.

    The task fails when the driver fails (spark-submit alone would exit 0). Driver logs are
    in Grafana, not in the task log.
    """
    conf = submit_properties(app_name, "homelab")
    # The connection holds the in-cluster API address and the deploy mode.
    for key in ("spark.master", "spark.submit.deployMode"):
        conf.pop(key)

    application_args = ["--app_name", app_name, "--env", "homelab"]
    for key, value in (args or {}).items():
        application_args += [f"--{key}", value]

    return SparkAppOperator(
        conn_id="spark_k8s",
        name=app_name.replace(".", "-").replace("_", "-"),
        application=HOMELAB_ENTRYPOINT_PATH,
        application_args=application_args,
        conf=conf,
        track_driver_via_k8s_api=True,
        **kwargs,
    )
