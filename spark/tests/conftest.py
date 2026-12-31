from copy import deepcopy
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from spark.platform.app_factory import AppFactory
from spark.platform.bases.base import SparkAppBase
from spark.platform.bases.batch import SparkBatchAppBase
from spark.platform.bases.ops import SparkOpsAppBase
from spark.platform.config.loader import ConfigLoader
from spark.platform.config.merge import deep_merge

TEST_APP_NAME = "sample.test_app"
TEST_ENV = "local"
TEST_YMD = "2026-07-01"
TEST_HMS = "121212"


@pytest.fixture
def test_app_name() -> str:
    return TEST_APP_NAME


@pytest.fixture
def test_env() -> str:
    return TEST_ENV


@pytest.fixture
def test_ymd() -> str:
    return TEST_YMD


@pytest.fixture
def test_hms() -> str:
    return TEST_HMS


@pytest.fixture
def spark() -> MagicMock:
    return MagicMock()


@pytest.fixture(scope="session")
def spark_session():
    """Real local Spark (needs Java), for logic a mock cannot check. No catalogs or S3."""
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", str(ConfigLoader.REPO_ROOT / "spark/udf/target/data-platform-udf.jar"))
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def global_config() -> dict:
    return {
        "spark.master": "local[*]",
        "spark.sql.shuffle.partitions": "4",
    }


@pytest.fixture
def app_config() -> dict:
    return {
        "spark.sql.shuffle.partitions": "1",
    }


@pytest.fixture
def merged_config(global_config: dict, app_config: dict) -> dict:
    return deep_merge(global_config, app_config)


@pytest.fixture
def app_factory_argv() -> list[str]:
    return [
        "--app_name",
        TEST_APP_NAME,
        "--env",
        TEST_ENV,
        "--ymd",
        TEST_YMD,
        "--hms",
        TEST_HMS,
        "--foo",
        "bar",
    ]


@pytest.fixture
def stub_spark_app_class():
    class StubSparkApp(SparkBatchAppBase):
        def run(self, spark) -> None:
            pass

    return StubSparkApp


@pytest.fixture
def stub_spark_ops_app_class():
    class StubSparkOpsApp(SparkOpsAppBase):
        def run(self, spark) -> None:
            pass

    return StubSparkOpsApp


@pytest.fixture
def test_app(stub_spark_app_class, merged_config: dict) -> SparkAppBase:
    return stub_spark_app_class(
        app_name=TEST_APP_NAME,
        env=TEST_ENV,
        ymd=TEST_YMD,
        hms=TEST_HMS,
        config=merged_config,
        extra_args={"foo": "bar"},
    )


def _dump_properties(config: dict) -> str:
    return "\n".join(f"{key} {value}" for key, value in config.items())


@pytest.fixture
def config_loader_root(tmp_path, global_config: dict, app_config: dict, monkeypatch):
    global_dir = tmp_path / "config" / TEST_ENV
    global_dir.mkdir(parents=True)
    (global_dir / ConfigLoader.GLOBAL_CONFIG_FILE).write_text(_dump_properties(global_config))

    app_dir = tmp_path.joinpath(*TEST_APP_NAME.split("."))
    app_dir.mkdir(parents=True)
    (app_dir / ConfigLoader.CONFIG_FILE).write_text(_dump_properties(app_config))
    (app_dir / "app.py").write_text("# stub app module for layout validation\n")

    monkeypatch.setattr(ConfigLoader, "APPS_ROOT", tmp_path)
    monkeypatch.setattr(ConfigLoader, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(ConfigLoader, "GLOBAL_CONFIG_ROOT", tmp_path / "config")
    (tmp_path / f".env.{TEST_ENV}").write_text("# test env\n", encoding="utf-8")
    return tmp_path


@pytest.fixture
def app_factory(app_factory_argv: list[str], config_loader_root, stub_spark_app_class, monkeypatch) -> AppFactory:
    monkeypatch.setattr(AppFactory, "_load_app_class", lambda self, app_name: stub_spark_app_class)
    return AppFactory(app_factory_argv)


def copy_config(config: dict) -> dict:
    return deepcopy(config)


@pytest.fixture
def copy_config_fn():
    return copy_config
