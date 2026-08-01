from spark_app.common.bases.base import SparkAppBase
from spark_app.common.bases.logging import log_batch_startup
from spark_app.common.config.loader import ConfigLoader
from spark_app.common.config.merge import load_properties


class SparkBatchAppBase(SparkAppBase):
    """Base for ETL batch apps: ymd/hms-partitioned, requires app.conf."""

    def __init__(
        self,
        app_name: str,
        env: str,
        ymd: str,
        hms: str,
        config: dict | None = None,
        extra_args: dict | None = None,
    ) -> None:
        self._ymd = ymd
        self._hms = hms
        super().__init__(app_name, env, config=config, extra_args=extra_args)

    @property
    def ymd(self) -> str:
        return self._ymd

    @property
    def hms(self) -> str:
        return self._hms

    def load_overlay_config(self) -> dict:
        app_config_path = ConfigLoader.app_dir(self.app_name) / ConfigLoader.CONFIG_FILE
        if not app_config_path.is_file():
            raise FileNotFoundError(
                f"Missing required file: {app_config_path} (each app must provide {ConfigLoader.CONFIG_FILE})"
            )
        return load_properties(app_config_path)

    def _log_startup(self) -> None:
        log_batch_startup(self)
