import subprocess
import sys
from pathlib import Path

import pytest

from spark.platform import submit

APP_NAME = "sample.fake_app"


@pytest.fixture
def recorded_commands(monkeypatch):
    calls = []

    def fake_run(cmd, check):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(submit.subprocess, "run", fake_run)
    return calls


def test_local_command_forwards_args_unchanged(recorded_commands):
    submit.main(["--app_name", APP_NAME, "--env", "local", "--ymd", "2026-01-01", "--hms", "010101"])

    cmd = recorded_commands[0]
    assert cmd == [
        sys.executable,
        "-m",
        "spark.platform.entrypoint",
        "--app_name",
        APP_NAME,
        "--env",
        "local",
        "--ymd",
        "2026-01-01",
        "--hms",
        "010101",
    ]


def test_local_command_without_ymd_hms_forwards_nothing_extra(recorded_commands):
    submit.main(["--app_name", APP_NAME, "--env", "local"])

    cmd = recorded_commands[0]
    assert cmd == [sys.executable, "-m", "spark.platform.entrypoint", "--app_name", APP_NAME, "--env", "local"]


@pytest.fixture
def homelab_root(monkeypatch, tmp_path):
    config_dir = tmp_path / "config" / "homelab"
    config_dir.mkdir(parents=True)
    (config_dir / "submit.conf").write_text("spark.master k8s://https://example\nspark.driver.memory 1g\n")
    monkeypatch.setattr(submit.ConfigLoader, "APPS_ROOT", tmp_path)
    monkeypatch.setattr(submit.ConfigLoader, "GLOBAL_CONFIG_ROOT", tmp_path / "config")
    return tmp_path


@pytest.fixture
def captured_properties(monkeypatch):
    """Records each spark-submit call with the properties file's content at that moment."""
    calls = []

    def fake_run(cmd, check):
        path = cmd[cmd.index("--properties-file") + 1]
        calls.append((cmd, submit.load_properties(Path(path))))
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(submit.subprocess, "run", fake_run)
    return calls


def test_homelab_command_shape(homelab_root, captured_properties):
    submit.main(["--app_name", APP_NAME, "--env", "homelab", "--ymd", "2026-01-01", "--hms", "010101"])

    cmd, properties = captured_properties[0]
    assert cmd[0] == submit.SPARK_SUBMIT
    assert cmd[cmd.index(submit.HOMELAB_ENTRYPOINT_PATH) + 1 :] == [
        "--app_name",
        APP_NAME,
        "--env",
        "homelab",
        "--ymd",
        "2026-01-01",
        "--hms",
        "010101",
    ]
    assert properties == {"spark.master": "k8s://https://example", "spark.driver.memory": "1g"}


def test_homelab_app_conf_overrides_submit_conf(homelab_root, captured_properties):
    app_dir = homelab_root.joinpath(*APP_NAME.split("."))
    app_dir.mkdir(parents=True)
    (app_dir / "app.conf").write_text("spark.driver.memory 512m\n")

    submit.main(["--app_name", APP_NAME, "--env", "homelab"])

    _, properties = captured_properties[0]
    assert properties["spark.driver.memory"] == "512m"
    assert properties["spark.master"] == "k8s://https://example"


def test_homelab_properties_file_is_removed(homelab_root, captured_properties):
    submit.main(["--app_name", APP_NAME, "--env", "homelab"])

    cmd, _ = captured_properties[0]
    assert not Path(cmd[cmd.index("--properties-file") + 1]).exists()


def test_env_aws_raises_not_implemented():
    with pytest.raises(NotImplementedError):
        submit.main(["--app_name", APP_NAME, "--env", "aws"])
