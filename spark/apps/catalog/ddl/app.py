"""Make Iceberg tables match the CREATE TABLE files under catalog/ddl/."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.errors import ParseException
from pyspark.sql import SparkSession

from spark.apps.catalog.ddl.diff import TablePlan, plan_table
from spark.apps.catalog.ddl.tables import load_table, parse_ddl
from spark.platform.bases.ops import SparkOpsAppBase
from spark.platform.config.loader import ConfigLoader

DDL_ROOT = ConfigLoader.REPO_ROOT / "catalog" / "ddl"
# Layer = catalog, domain = namespace.
LAYERS = ("bronze", "silver", "gold")


def _resolve_sql_files(layer: str | None, domain: str | None, table: str | None) -> list[Path]:
    if layer and layer not in LAYERS:
        raise ValueError(f"layer must be one of {LAYERS}, got {layer!r}")
    if table and not domain:
        raise ValueError("--table requires --domain")
    if domain and not layer:
        raise ValueError("--domain requires --layer")

    files = sorted(DDL_ROOT.glob(f"{layer or '*'}/{domain or '*'}/{table or '*'}.sql"))
    if not files:
        raise FileNotFoundError(f"No DDL files under {DDL_ROOT} for layer={layer} domain={domain} table={table}")
    return files


def _table_name(path: Path) -> str:
    layer, domain = path.parts[-3:-1]
    return f"{layer}.{domain}.{path.stem}"


def _is_truthy(value: str | None) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes"}


class CatalogDdlApp(SparkOpsAppBase):
    """Plan every table first, then apply. Any error in the plan stops the run before a change.

    --layer/--domain/--table narrow the scope, --dry_run true stops after the plan.
    --drop true drops one table (local teardown; the Airflow DAG does not offer it).
    """

    def run(self, spark: SparkSession) -> None:
        # Airflow passes unset params as empty strings.
        layer, domain, table = (self.extra_args.get(key) or None for key in ("layer", "domain", "table"))

        if _is_truthy(self.extra_args.get("drop")):
            self._drop(spark, layer, domain, table)
            return

        self.logger.info("DDL files from commit %s", os.environ.get("GIT_SHA", "unknown"))
        plans = [self._plan(spark, path) for path in _resolve_sql_files(layer, domain, table)]
        self._report(plans)

        failed = [plan.name for plan in plans if plan.errors]
        if failed:
            raise ValueError(f"DDL plan has errors, nothing applied: {', '.join(failed)}")
        if _is_truthy(self.extra_args.get("dry_run")):
            self.logger.info("Dry run, nothing applied")
            return

        for plan in plans:
            for statement in plan.statements:
                self.logger.info("Running | %s", statement)
                spark.sql(statement)

    def _plan(self, spark: SparkSession, path: Path) -> TablePlan:
        name = _table_name(path)
        sql = path.read_text(encoding="utf-8")
        try:
            declared = parse_ddl(spark, sql, name)
        except (ParseException, ValueError) as error:
            return TablePlan(name, errors=[str(error)])
        return plan_table(declared, load_table(spark, name), sql)

    def _report(self, plans: list[TablePlan]) -> None:
        for plan in plans:
            if not (plan.statements or plan.warnings or plan.errors):
                self.logger.info("Plan | %s: no change", plan.name)
            for statement in plan.statements:
                self.logger.info("Plan | %s: %s", plan.name, statement)
            for warning in plan.warnings:
                self.logger.warning("Plan | %s: %s", plan.name, warning)
            for error in plan.errors:
                self.logger.error("Plan | %s: %s", plan.name, error)

    def _drop(self, spark: SparkSession, layer: str | None, domain: str | None, table: str | None) -> None:
        if not (layer and domain and table):
            raise ValueError("--drop requires --layer, --domain, and --table")
        self.logger.info("Dropping %s.%s.%s", layer, domain, table)
        spark.sql(f"DROP TABLE IF EXISTS {layer}.{domain}.{table}")
