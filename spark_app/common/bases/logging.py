from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from spark_app.common.bases.base import SparkAppBase
    from spark_app.common.bases.batch import SparkBatchAppBase

logger = logging.getLogger(__name__)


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
    logger.info("Config | %s", _json(app.config))


def log_ops_startup(app: SparkAppBase) -> None:
    logger.info("Spark app | [%s] %s", app.env, app.app_name)
    logger.info("Extra args | %s", _json(app.extra_args))
    logger.info("Config | %s", _json(app.config))
