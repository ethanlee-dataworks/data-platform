"""Submit a Spark app to homelab via SparkApplication CR (Spark Operator, cluster mode).

Renders sparkapplication.yaml.tmpl and `kubectl apply`s it to the `compute` namespace.
This script never decides dev vs prod — the caller passes --branch explicitly:

    # local dev, testing the real k8s submission path
    uv run python infra/homelab/submit.py --app_name sample.orders_summary \
        --branch $(git rev-parse --abbrev-ref HEAD) --ymd 2026-08-01 --hms 120000

    # production (Airflow), --branch omitted -> defaults to main
    uv run python infra/homelab/submit.py --app_name sample.orders_summary \
        --ymd 2026-08-01 --hms 120000

Requires: kubectl pointed at the homelab cluster (KUBECONFIG env var, ~/.kube/config, or
--kubeconfig), and .env.homelab present (its values are synced into a k8s Secret that the
SparkApplication CR references — see infra/homelab/sparkapplication.yaml.tmpl).
"""

from __future__ import annotations

import argparse
import re
import subprocess
from pathlib import Path
from string import Template

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_PATH = Path(__file__).resolve().parent / "sparkapplication.yaml.tmpl"
NAMESPACE = "compute"
SECRET_NAME = "spark-homelab-env"
IMAGE_REPO = "ghcr.io/revelly-io/data-platform/spark"


def _slugify(value: str) -> str:
    return re.sub(r"[^a-z0-9-]+", "-", value.lower()).strip("-")


def _kubectl(kubeconfig: str | None) -> list[str]:
    cmd = ["kubectl"]
    if kubeconfig:
        cmd += ["--kubeconfig", kubeconfig]
    return cmd


def _sync_secret(kubeconfig: str | None) -> None:
    """Mirror .env.homelab into a k8s Secret the driver/executor pods read via envFrom."""
    env_file = REPO_ROOT / ".env.homelab"
    if not env_file.is_file():
        raise FileNotFoundError(f"Missing {env_file} (copy .env.homelab.example -> .env.homelab)")

    render_cmd = _kubectl(kubeconfig) + [
        "create",
        "secret",
        "generic",
        SECRET_NAME,
        "--from-env-file",
        str(env_file),
        "-n",
        NAMESPACE,
        "--dry-run=client",
        "-o",
        "yaml",
    ]
    manifest = subprocess.run(render_cmd, check=True, capture_output=True, text=True).stdout
    subprocess.run(_kubectl(kubeconfig) + ["apply", "-f", "-"], input=manifest, check=True, text=True)


def _render_manifest(app_name: str, branch: str, ymd: str, hms: str) -> str:
    branch_slug = _slugify(branch)
    app_name_slug = _slugify(app_name.replace(".", "-"))
    cr_name = f"{app_name_slug}-{ymd}-{hms}"[:253]
    # Branch goes in the tag, not the path — a path segment (data-platform/spark/<branch>)
    # would make GHCR create a separate package per branch, each needing its own
    # public/private visibility toggle. One tag-per-branch keeps it a single package.
    image = f"{IMAGE_REPO}:{branch_slug}-latest"

    template = Template(TEMPLATE_PATH.read_text(encoding="utf-8"))
    return template.substitute(
        cr_name=cr_name,
        app_name_slug=app_name_slug,
        image=image,
        app_name=app_name,
        ymd=ymd,
        hms=hms,
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--app_name", required=True)
    parser.add_argument("--branch", default="main", help="Selects the image tag: <branch-slug>:latest")
    parser.add_argument("--ymd", required=True)
    parser.add_argument("--hms", required=True)
    parser.add_argument("--kubeconfig", default=None, help="Defaults to kubectl's own resolution")
    args = parser.parse_args(argv)

    _sync_secret(args.kubeconfig)
    manifest = _render_manifest(args.app_name, args.branch, args.ymd, args.hms)
    subprocess.run(
        _kubectl(args.kubeconfig) + ["apply", "-n", NAMESPACE, "-f", "-"],
        input=manifest,
        check=True,
        text=True,
    )


if __name__ == "__main__":
    main()
