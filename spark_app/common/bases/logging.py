from __future__ import annotations

import json
import logging
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from spark_app.common.bases.base import SparkAppBase
    from spark_app.common.bases.batch import SparkBatchAppBase

logger = logging.getLogger(__name__)

# Config keys whose values must never reach logs (driver pod logs persist on the cluster).
_SECRET_KEY_PATTERN = re.compile(r"secret|credential|password|token|access[.-]key", re.IGNORECASE)
REDACTED = "***"


def redact_config(config: dict) -> dict:
    return {k: REDACTED if _SECRET_KEY_PATTERN.search(k) else v for k, v in config.items()}


def _json(data: object) -> str:
    return json.dumps(data, ensure_ascii=False)


def log_batch_startup(app: SparkBatchAppBase) -> None:
    logger.info(
        "Spark app | [%s] %s (ymd=%s, hms=%s)",
        app.env,
        app.app_name,
        app.ymd,
        app.hms,
    )
    logger.info("Extra args | %s", _json(app.extra_args))
    logger.info("Config | %s", _json(redact_config(app.config)))


def log_ops_startup(app: SparkAppBase) -> None:
    logger.info("Spark app | [%s] %s", app.env, app.app_name)
    logger.info("Extra args | %s", _json(app.extra_args))
    logger.info("Config | %s", _json(redact_config(app.config)))
