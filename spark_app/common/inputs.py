"""Resolve which environment an input is read from.

App code names a role, not a place: `self.input()` is the env the app runs in,
`self.input("prod")` is whatever `spark.dataworks.prod` names for that env (local reads
homelab's real data, homelab and aws read their own). Writes never go through here: an
app always writes to the env it runs in.
"""

from __future__ import annotations

ROLE_KEY = "spark.dataworks.{role}"
LANDING_KEY = "spark.dataworks.landing.{env}"


class Input:
    """Turns a table name or landing path into the one to read for the chosen env."""

    def __init__(self, config: dict, env: str, role: str | None = None) -> None:
        self._config = config
        self._env = env
        self._source = env if role is None else self._require(ROLE_KEY.format(role=role))

    @property
    def source(self) -> str:
        """The env this input is read from."""
        return self._source

    def table(self, name: str) -> str:
        """`bronze.ads.clicks` in the running env, `homelab_bronze.ads.clicks` when read from homelab.

        Other envs' catalogs are registered in the running env's spark.conf as `<env>_<layer>`,
        each with a read-only principal.
        """
        if self._source == self._env:
            return name
        return f"{self._source}_{name}"

    def landing(self, relative: str) -> str:
        """URI of a file in the source env's landing bucket. Iceberg tables are read with table(), never by path."""
        root = self._require(LANDING_KEY.format(env=self._source))
        return f"{root.rstrip('/')}/{relative.lstrip('/')}"

    def _require(self, key: str) -> str:
        value = self._config.get(key)
        if not value:
            raise KeyError(f"{key} is not set in spark_app/config/{self._env}/spark.conf")
        return value
