from spark_app.common.bases.base import SparkAppBase
from spark_app.common.bases.logging import log_ops_startup
from spark_app.common.config.loader import ConfigLoader
from spark_app.common.config.merge import load_properties


class SparkOpsAppBase(SparkAppBase):
    """Base for ops/maintenance apps: no ymd/hms, app.conf optional.

    Sibling of SparkBatchAppBase. Used for one-off or maintenance-style Spark apps
    (catalog DDL apply, Iceberg compaction, ...) that don't operate over a
    ymd/hms-partitioned dataset.
    """

    def load_overlay_config(self) -> dict:
        app_config_path = ConfigLoader.app_dir(self.app_name) / ConfigLoader.CONFIG_FILE
        return load_properties(app_config_path) if app_config_path.is_file() else {}

    def _log_startup(self) -> None:
        log_ops_startup(self)
