"""Run an app: in-process for --env local, spark-submit --deploy-mode cluster for --env homelab.

Same entry point for mise tasks and future callers such as an Airflow task. Args are
forwarded unchanged; AppFactory checks them (e.g. --ymd/--hms for batch apps).
"""

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from spark.platform.config.loader import ConfigLoader, add_app_env_args
from spark.platform.config.merge import deep_merge, load_properties

ENTRYPOINT_MODULE = "spark.platform.entrypoint"
HOMELAB_ENTRYPOINT_PATH = "local:///opt/app/spark/platform/entrypoint.py"
SUBMIT_CONFIG_FILE = "submit.conf"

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


def submit_properties(app_name: str, env: str) -> dict[str, str]:
    """The env's submit.conf (master, image, Secret refs) under the app's app.conf (driver pod size)."""
    properties = load_properties(ConfigLoader.GLOBAL_CONFIG_ROOT / env / SUBMIT_CONFIG_FILE)
    app_conf_path = ConfigLoader.app_dir(app_name) / ConfigLoader.CONFIG_FILE
    if app_conf_path.is_file():
        properties = deep_merge(properties, load_properties(app_conf_path))
    return properties


def _homelab_command(app_name: str, properties_file: str, forwarded: list[str]) -> list[str]:
    return [
        SPARK_SUBMIT,
        "--properties-file",
        properties_file,
        HOMELAB_ENTRYPOINT_PATH,
        "--app_name",
        app_name,
        "--env",
        "homelab",
        *forwarded,
    ]


def _run_homelab(app_name: str, forwarded: list[str]) -> None:
    fd, path = tempfile.mkstemp(prefix="spark-submit-", suffix=".conf")
    try:
        with os.fdopen(fd, "w") as f:
            f.writelines(f"{key} {value}\n" for key, value in submit_properties(app_name, "homelab").items())
        subprocess.run(_homelab_command(app_name, path, forwarded), check=True)
    finally:
        os.unlink(path)


def main(argv: list[str] | None = None) -> None:
    known, forwarded = _parse_args(argv)

    if known.env == "aws":
        raise NotImplementedError("--env aws is not implemented yet")

    if known.env == "local":
        subprocess.run(_local_command(known.app_name, known.env, forwarded), check=True)
    else:
        _run_homelab(known.app_name, forwarded)


if __name__ == "__main__":
    main()
