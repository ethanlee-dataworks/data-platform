from unittest.mock import MagicMock, patch

import pytest


def test_execute_runs_lifecycle(test_app):
    mock_spark = MagicMock()

    with (
        patch.object(test_app, "_build_spark", return_value=mock_spark),
        patch("spark_app.common.bases.batch.log_batch_startup") as log_startup,
        patch.object(test_app, "run") as run,
    ):
        test_app.execute()

    log_startup.assert_called_once_with(test_app)
    run.assert_called_once_with(mock_spark)
    mock_spark.stop.assert_called_once()


def test_landing_path_joins_configured_bucket(stub_spark_app_class, test_app_name, test_env, test_ymd, test_hms):
    app = stub_spark_app_class(
        app_name=test_app_name,
        env=test_env,
        ymd=test_ymd,
        hms=test_hms,
        config={"spark.dataworks.landing": "s3a://dataworks-local-landing/"},
    )

    assert app.landing_path("/sample/orders.parquet") == "s3a://dataworks-local-landing/sample/orders.parquet"


def test_landing_path_requires_config(test_app):
    with pytest.raises(KeyError, match="spark.dataworks.landing"):
        test_app.landing_path("sample/orders.parquet")
