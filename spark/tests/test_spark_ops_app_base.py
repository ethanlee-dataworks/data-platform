from unittest.mock import MagicMock, patch

from spark.platform.config.loader import ConfigLoader


def test_load_overlay_config_defaults_to_empty(stub_spark_ops_app_class, global_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigLoader, "APPS_ROOT", tmp_path)
    app = stub_spark_ops_app_class(app_name="ops.no_conf", env="local", config=global_config)

    assert app.load_overlay_config() == {}
    assert app.config == global_config


def test_load_overlay_config_reads_app_conf_when_present(
    stub_spark_ops_app_class, global_config, tmp_path, monkeypatch
):
    monkeypatch.setattr(ConfigLoader, "APPS_ROOT", tmp_path)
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
        patch("spark.platform.bases.ops.log_ops_startup") as log_startup,
        patch.object(app, "run") as run,
    ):
        app.execute()

    log_startup.assert_called_once_with(app)
    run.assert_called_once_with(mock_spark)
    mock_spark.stop.assert_called_once()


def test_app_conf_driver_memory_does_not_shrink_local_driver(stub_spark_ops_app_class, tmp_path, monkeypatch):
    monkeypatch.setattr(ConfigLoader, "APPS_ROOT", tmp_path)
    monkeypatch.setattr(ConfigLoader, "load_global", lambda env: {"spark.driver.memory": "4g"})
    app_dir = tmp_path / "ops" / "with_conf"
    app_dir.mkdir(parents=True)
    (app_dir / "app.conf").write_text("spark.driver.memory 512m\nspark.sql.shuffle.partitions 2\n")
    app = stub_spark_ops_app_class(app_name="ops.with_conf", env="local")

    assert app.config == {"spark.driver.memory": "4g", "spark.sql.shuffle.partitions": "2"}
