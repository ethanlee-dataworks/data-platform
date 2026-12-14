import subprocess
import sys

import pytest

from spark_app import submit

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
        "spark_app.entrypoint",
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
    assert cmd == [sys.executable, "-m", "spark_app.entrypoint", "--app_name", APP_NAME, "--env", "local"]


def test_homelab_command_shape(recorded_commands, monkeypatch, tmp_path):
    monkeypatch.setattr(submit.ConfigLoader, "SPARK_APP_ROOT", tmp_path)

    submit.main(
        [
            "--app_name",
            APP_NAME,
            "--env",
            "homelab",
            "--ymd",
            "2026-01-01",
            "--hms",
            "010101",
        ]
    )

    cmd = recorded_commands[0]
    assert cmd[0] == submit.SPARK_SUBMIT
    assert "--master" in cmd and submit.HOMELAB_MASTER in cmd
    assert "--properties-file" not in cmd
    assert submit.HOMELAB_ENTRYPOINT_PATH in cmd
    assert "--env" in cmd and "homelab" in cmd
    assert "--ymd" in cmd and "2026-01-01" in cmd


def test_homelab_command_includes_properties_file_when_app_conf_exists(recorded_commands, monkeypatch, tmp_path):
    app_dir = tmp_path.joinpath(*APP_NAME.split("."))
    app_dir.mkdir(parents=True)
    (app_dir / "app.conf").write_text("spark.driver.memory 512m\n")
    monkeypatch.setattr(submit.ConfigLoader, "SPARK_APP_ROOT", tmp_path)

    submit.main(["--app_name", APP_NAME, "--env", "homelab"])

    cmd = recorded_commands[0]
    assert "--properties-file" in cmd
    assert str(app_dir / "app.conf") in cmd
    assert not any(c.startswith("spark.driver.memory=") for c in cmd)


def test_env_aws_raises_not_implemented():
    with pytest.raises(NotImplementedError):
        submit.main(["--app_name", APP_NAME, "--env", "aws"])
