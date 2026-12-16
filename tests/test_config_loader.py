import pytest

from spark_app.common.config.loader import ConfigLoader


def test_load_global_returns_global_config(config_loader_root, global_config, test_env):
    config = ConfigLoader.load_global(test_env)

    assert config == global_config


def test_load_global_resolves_env_placeholders(config_loader_root, test_env, monkeypatch):
    monkeypatch.setenv("S3A_ACCESS_KEY", "from-env")
    global_path = config_loader_root / "config" / test_env / ConfigLoader.GLOBAL_CONFIG_FILE
    global_path.write_text("spark.hadoop.fs.s3a.access.key ${S3A_ACCESS_KEY}\n")

    config = ConfigLoader.load_global(test_env)

    assert config["spark.hadoop.fs.s3a.access.key"] == "from-env"


def test_load_global_without_env_file(config_loader_root, global_config, test_env):
    (config_loader_root / f".env.{test_env}").unlink()

    assert ConfigLoader.load_global(test_env) == global_config


def test_load_merges_global_and_app_config(config_loader_root, merged_config, test_app_name, test_env):
    config = ConfigLoader.load(test_app_name, env=test_env)

    assert config == merged_config


def test_load_missing_app_raises(config_loader_root, test_env):
    with pytest.raises(FileNotFoundError, match="each app must provide app.conf"):
        ConfigLoader.load("sample.no_such_app", env=test_env)


def test_load_missing_env_variable_raises(config_loader_root, test_app_name, monkeypatch):
    monkeypatch.delenv("MISSING_VAR", raising=False)
    global_path = config_loader_root / "config" / "local" / ConfigLoader.GLOBAL_CONFIG_FILE
    global_path.write_text("spark.hadoop.fs.s3a.secret.key ${MISSING_VAR}\n")

    with pytest.raises(ValueError, match="Missing environment variable: MISSING_VAR"):
        ConfigLoader.load(test_app_name, env="local")


def test_load_resolves_env_placeholders(config_loader_root, test_app_name, monkeypatch):
    monkeypatch.setenv("S3A_ACCESS_KEY", "from-env")
    global_path = config_loader_root / "config" / "local" / ConfigLoader.GLOBAL_CONFIG_FILE
    global_path.write_text("spark.hadoop.fs.s3a.access.key ${S3A_ACCESS_KEY}\n")

    config = ConfigLoader.load(test_app_name, env="local")

    assert config["spark.hadoop.fs.s3a.access.key"] == "from-env"


def test_load_uses_default_for_unset_placeholder(config_loader_root, test_app_name, monkeypatch):
    monkeypatch.delenv("UNSET_VAR", raising=False)
    monkeypatch.setenv("SET_VAR", "from-env")
    global_path = config_loader_root / "config" / "local" / ConfigLoader.GLOBAL_CONFIG_FILE
    global_path.write_text("a ${UNSET_VAR:-fallback}\nb ${UNSET_VAR:-}\nc ${SET_VAR:-fallback}\n")

    config = ConfigLoader.load(test_app_name, env="local")

    assert (config["a"], config["b"], config["c"]) == ("fallback", "", "from-env")
