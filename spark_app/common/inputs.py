"""Resolve which env an input is read from: the running env, or a role such as "prod"."""

from __future__ import annotations

ROLE_KEY = "spark.dataworks.{role}"
LANDING_KEY = "spark.dataworks.landing.{env}"


class Input:
    """Table names and landing paths for one source env."""

    def __init__(self, config: dict, env: str, role: str | None = None) -> None:
        self._config = config
        self._env = env
        self._source = env if role is None else self._require(ROLE_KEY.format(role=role))

    @property
    def source(self) -> str:
        """The env this input is read from."""
        return self._source

    def table(self, name: str) -> str:
        """Other envs' catalogs are registered as `<env>_<layer>`, e.g. `homelab_bronze.ads.clicks`."""
        if self._source == self._env:
            return name
        return f"{self._source}_{name}"

    def landing(self, relative: str) -> str:
        """URI in the source env's landing bucket."""
        root = self._require(LANDING_KEY.format(env=self._source))
        return f"{root.rstrip('/')}/{relative.lstrip('/')}"

    def _require(self, key: str) -> str:
        value = self._config.get(key)
        if not value:
            raise KeyError(f"{key} is not set in spark_app/config/{self._env}/spark.conf")
        return value
