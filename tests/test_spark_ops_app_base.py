from unittest.mock import MagicMock, patch

from spark_app.common.config.loader import ConfigLoader


def test_load_overlay_config_defaults_to_empty(stub_spark_ops_app_class, global_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigLoader, "SPARK_APP_ROOT", tmp_path)
    app = stub_spark_ops_app_class(app_name="ops.no_conf", env="local", config=global_config)

    assert app.load_overlay_config() == {}
    assert app.config == global_config


def test_load_overlay_config_reads_app_conf_when_present(
    stub_spark_ops_app_class, global_config, tmp_path, monkeypatch
):
    monkeypatch.setattr(ConfigLoader, "SPARK_APP_ROOT", tmp_path)
    app_dir = tmp_path / "ops" / "with_conf"
    app_dir.mkdir(parents=True)
    (app_dir / "app.conf").write_text("spark.master local[*]\n")
    app = stub_spark_ops_app_class(app_name="ops.with_conf", env="local", config=global_config)

    assert app.load_overlay_config() == {"spark.master": "local[*]"}


def test_execute_runs_lifecycle(stub_spark_ops_app_class, global_config):
    app = stub_spark_ops_app_class(
        app_name="catalog.ddl",
        env="local",
        config=global_config,
        extra_args={"layer": "bronze"},
    )
    mock_spark = MagicMock()

    with (
        patch.object(app, "_build_spark", return_value=mock_spark),
        patch("spark_app.common.bases.ops.log_ops_startup") as log_startup,
        patch.object(app, "run") as run,
    ):
        app.execute()

    log_startup.assert_called_once_with(app)
    run.assert_called_once_with(mock_spark)
    mock_spark.stop.assert_called_once()
