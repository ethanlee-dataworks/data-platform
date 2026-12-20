"""Run one of data-platform's non-Spark images (docker/<image>/) on homelab from a DAG."""

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

REGISTRY = "ghcr.io/ethanlee-dataworks/data-platform"


def image_pod(
    image: str, command: list[str], *, secret: str, memory: str, env: dict[str, str] | None = None, **kwargs
) -> KubernetesPodOperator:
    """`secret` is a Secret in the compute namespace (platform-infra secrets:sync), loaded as env vars."""
    return KubernetesPodOperator(
        namespace="compute",
        name=f"{image}-{kwargs['task_id']}".replace("_", "-"),
        image=f"{REGISTRY}/{image}:main-latest",
        image_pull_policy="Always",
        cmds=command,
        env_vars=env or {},
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=secret))],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "200m", "memory": memory}, limits={"cpu": "2", "memory": memory}
        ),
        automount_service_account_token=False,
        in_cluster=True,
        startup_timeout_seconds=300,
        **kwargs,
    )
