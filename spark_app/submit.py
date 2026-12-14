"""Dispatcher: decide --env local vs --env homelab once, then delegate to a subprocess.
The single entry point mise tasks (and a future Airflow KubernetesPodOperator DAG task)
should invoke identically. entrypoint.py stays context-agnostic; this file makes the
"which command do I run" decision a single in-process entrypoint structurally cannot.

Deliberately blind to app classes / --ymd/--hms semantics — that's AppFactory's job
(spark_app/common/app_factory.py), which requires --ymd/--hms for SparkBatchAppBase
apps. This file just forwards whatever it's handed, unchanged.
"""

import argparse
import subprocess
import sys
from pathlib import Path

from spark_app.common.config.loader import ConfigLoader, add_app_env_args

ENTRYPOINT_MODULE = "spark_app.entrypoint"
HOMELAB_ENTRYPOINT_PATH = "local:///opt/app/spark_app/entrypoint.py"
HOMELAB_MASTER = "k8s://https://k8s.revelly.io"
HOMELAB_IMAGE = "ghcr.io/ethanlee-dataworks/data-platform/spark:main-latest"
HOMELAB_NAMESPACE = "compute"
HOMELAB_SERVICE_ACCOUNT = "spark-operator-spark"

# Resolve venv-relative executables from sys.executable rather than trusting inherited
# PATH, so this behaves the same under `uv run`, a manually-activated venv, or a future
# non-mise/non-uv caller (e.g. an Airflow pod).
SPARK_SUBMIT = str(Path(sys.executable).parent / "spark-submit")


def _parse_args(argv: list[str] | None):
    parser = argparse.ArgumentParser()
    add_app_env_args(parser)
    return parser.parse_known_args(argv)


def _local_command(app_name: str, env: str, forwarded: list[str]) -> list[str]:
    return [sys.executable, "-m", ENTRYPOINT_MODULE, "--app_name", app_name, "--env", env, *forwarded]


def _homelab_command(app_name: str, forwarded: list[str]) -> list[str]:
    cmd = [
        SPARK_SUBMIT,
        "--master",
        HOMELAB_MASTER,
        "--deploy-mode",
        "cluster",
        "--conf",
        f"spark.kubernetes.container.image={HOMELAB_IMAGE}",
        "--conf",
        "spark.kubernetes.container.image.pullPolicy=Always",
        "--conf",
        f"spark.kubernetes.namespace={HOMELAB_NAMESPACE}",
        "--conf",
        f"spark.kubernetes.authenticate.driver.serviceAccountName={HOMELAB_SERVICE_ACCOUNT}",
    ]

    # Driver pod resources (spark.driver.memory, spark.kubernetes.driver.request/limit.cores)
    # and secretKeyRef entries come from the app's own app.conf, not CLI flags — see each
    # app's app.conf to tune them.
    app_conf_path = ConfigLoader.app_dir(app_name) / ConfigLoader.CONFIG_FILE
    if app_conf_path.is_file():
        cmd += ["--properties-file", str(app_conf_path)]

    cmd += [HOMELAB_ENTRYPOINT_PATH, "--app_name", app_name, "--env", "homelab", *forwarded]
    return cmd


def main(argv: list[str] | None = None) -> None:
    known, forwarded = _parse_args(argv)

    if known.env == "aws":
        raise NotImplementedError("--env aws is not implemented yet")

    if known.env == "local":
        cmd = _local_command(known.app_name, known.env, forwarded)
    else:
        cmd = _homelab_command(known.app_name, forwarded)

    subprocess.run(cmd, check=True)


if __name__ == "__main__":
    main()
