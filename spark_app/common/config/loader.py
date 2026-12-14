import argparse
from pathlib import Path

from dotenv import load_dotenv

from spark_app.common.config.merge import deep_merge, expand_env, load_properties

ENV_CHOICES = ("local", "homelab", "aws")


def add_app_env_args(parser: argparse.ArgumentParser) -> None:
    """Add the --app_name/--env pair shared by every spark_app CLI entry point.

    Kept dependency-light (no pyspark import) so submit.py can use it without paying
    the cost of importing the app framework just to dispatch a subprocess.
    """
    parser.add_argument("--app_name", required=True)
    parser.add_argument("--env", required=True, choices=ENV_CHOICES)


class ConfigLoader:
    """Loads and merges global + app config for a given env and app."""

    SPARK_APP_ROOT = Path(__file__).resolve().parents[2]
    REPO_ROOT = SPARK_APP_ROOT.parent
    GLOBAL_CONFIG_ROOT = SPARK_APP_ROOT / "config"

    CONFIG_FILE = "app.conf"
    GLOBAL_CONFIG_FILE = "spark.conf"

    @classmethod
    def load_global(cls, env: str) -> dict:
        """Load the .env.{env} file and this env's spark.conf, ${VAR}-expanded.

        Self-contained (safe to call directly, e.g. from notebooks) — expansion only
        substitutes from os.environ, so expanding here vs. after merging with an app
        overlay produces the same result either way.
        """
        env_file = cls.REPO_ROOT / f".env.{env}"
        if not env_file.is_file():
            raise FileNotFoundError(f"Missing {env_file} (copy .env.{env}.example → .env.{env})")
        load_dotenv(env_file)

        global_config_path = cls.GLOBAL_CONFIG_ROOT / env / cls.GLOBAL_CONFIG_FILE
        if not global_config_path.is_file():
            raise FileNotFoundError(
                f"Missing required file: {global_config_path} (each env must provide {cls.GLOBAL_CONFIG_FILE})"
            )

        return expand_env(load_properties(global_config_path))

    @classmethod
    def load(cls, app_name: str, env: str) -> dict:
        """Merge spark.conf for env with the app's app.conf (app wins)."""
        global_config = cls.load_global(env)

        app_config_path = cls.app_dir(app_name) / cls.CONFIG_FILE
        if not app_config_path.is_file():
            raise FileNotFoundError(
                f"Missing required file: {app_config_path} (each app must provide {cls.CONFIG_FILE})"
            )

        return deep_merge(global_config, expand_env(load_properties(app_config_path)))

    @classmethod
    def app_dir(cls, app_name: str) -> Path:
        """Resolve a dotted app name (e.g. 'sample.orders_summary') to its package dir."""
        return cls.SPARK_APP_ROOT / Path(*app_name.split("."))
