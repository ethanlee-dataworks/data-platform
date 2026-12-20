# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Data platform repo for running Spark apps (PySpark 4.1.1 + Iceberg 1.11.0, matching EMR's LTS). Single Python package `spark` (hatchling wheel): framework in `spark/platform/`, apps in `spark/apps/<domain>/<app>/`, env config in `spark/config/<env>/`, tests in `spark/tests/`, managed with `mise` (Python version + task runner) and `uv` (deps/venv). Two execution targets: `local` (docker-compose SeaweedFS/Polaris/Postgres) and `homelab` (real k8s cluster at `k8s.revelly.io`, namespace `compute`).

## Commands

Always use `mise run <task>`, not raw `uv`/`pytest`/`ruff`/`sqlfluff` invocations.

- `mise run setup` — installs Python 3.12 + `uv sync`
- `mise run format` — ruff (`check --fix` + `format`) + sqlfluff fix (sparksql dialect) + prettier (markdown). Subtasks `format:py` / `format:sql` / `format:docs` take `-f/--file <path>` to scope. `mise run lint` is the check-only version (CI runs it).
- `mise run test` — `uv run pytest`. Needs Java, not Docker. In `spark/tests/`, framework tests use the mocked `spark` fixture; app logic a mock cannot check uses `spark_session` (real local Spark, no catalogs or S3). `simulator/tests/` runs real DuckDB on small in-memory rows.
- `mise run criteo:download` / `criteo:split [--start --end]` — fetch the Criteo dataset to `data/criteo/` (gitignored) and write it to local landing as daily impression/click/conversion files. Code in `simulator/criteo/` (DuckDB, not in the Spark image): it stands in for systems outside the platform, so Spark apps must not import it.
- `mise run gold --ymd <d> [--full-refresh]` — `dbt build` (dbt-duckdb, project in `dbt/`) for the gold tables on the local stack. `gold` tables belong to dbt, not to `catalog/ddl/`. Models are `incremental` with `delete+insert`; `table` fails on Iceberg REST. `dbt/` SQL is DuckDB + Jinja, linted from inside `dbt/` (`dbt/.sqlfluff`).
- `mise run infra:up` / `infra:down` — local SeaweedFS (S3 + STS) + Polaris (on Postgres) stack (docker compose). `infra:up` also runs the idempotent setup services: buckets + landing fixture (`seaweedfs-setup`), Polaris catalogs/principal/grants (`polaris-setup`, official `polaris setup apply` CLI on `docker/polaris/setup.yaml`)
- `mise run catalog:apply [--layer <l> --domain <d> --table <t>] [--dry-run]` / `catalog:drop --layer --domain --table` — local only. Homelab DDL runs through the `catalog_ddl` Airflow DAG
- `mise run spark-app -- --app_name <dotted> --env <local|homelab|aws> [--ymd --hms] [--key value ...]` — generic runner via `spark.platform.submit`; caller must supply `--ymd`/`--hms` themselves if the target app needs them (this task doesn't know the app's type)
- `mise run sample:ingest` / `mise run sample` — runs `sample.orders_ingest` / `sample.orders_summary` via `spark.platform.submit`, auto-computing `--ymd`/`--hms` via shell `date` (these two tasks know their target apps are `SparkBatchAppBase`); `-e local` (default) executes in-process, `-e homelab` dispatches a real `spark-submit --deploy-mode cluster` (no Spark Operator/CRD — plain client-mode submit)
- `spark-app`/`sample*` first eval `scripts/homelab-env.sh`, which exports the read-only `compute/spark-reader` Secret (made by platform-infra `secrets:sync`) when the cluster is reachable, and prints nothing otherwise. Laptops never get a key that writes to homelab.

CI: `.github/workflows/check.yml` runs `mise run lint` and `mise run test` on every push. `build-spark-image.yml` builds/pushes the Spark Docker image on changes under `spark/**` (except tests), `catalog/**`, `pyproject.toml`, `uv.lock`, `docker/spark/**`; `build-images.yml` builds the `simulator` and `dbt` images (`docker/<image>/`) on `main`. Neither waits for the checks.

## Architecture

- `spark/platform/bases/`: `SparkAppBase` (abstract; template method `execute()` builds the session, then `_prepare()` → `_log_startup()` → `run()`, stops in `finally`) has two **sibling** subclasses:
  - `SparkBatchAppBase` — ymd/hms + `DatasetContext`, requires the app's `app.conf`. For partitioned ETL apps (`sample.orders_ingest`, `sample.orders_summary`).
  - `SparkOpsAppBase` — no ymd/hms, `app.conf` optional (merged if present). For one-off/maintenance apps (`catalog.ddl`; future: compaction/snapshot-expiry family).
  - Naming: new sibling subclasses must keep the shared `<Category>AppBase` suffix (e.g. don't introduce `SparkJobBase` — it breaks the pattern that makes siblings recognizable by name). Leaf/concrete classes (never subclassed further) don't get a `*Base` suffix, e.g. `CatalogDdlApp`, `OrdersIngestApp`.
- `AppFactory` (`spark/platform/app_factory.py`) resolves `--app_name` (dotted → `spark/apps/{app_name}/app.py`), requires exactly one concrete `SparkAppBase` subclass per module, and requires `--ymd`/`--hms` iff the resolved class is a `SparkBatchAppBase`.
- Config is **not YAML** — Spark-native `key value` properties files, so they double directly as `spark-submit --properties-file` input. Merge = `deep_merge(spark/config/{env}/spark.conf, app's own app.conf)` (app wins). `${VAR}` is expanded from `os.environ` (plus `.env.{env}` via python-dotenv, if the file exists); a missing var raises. Local's spark.conf has no `${VAR}`s: its dev values are written inline.
- Submit-time vs session-time: `spark/config/homelab/submit.conf` (master, image, namespace, service account `spark`, `secretKeyRef`s to `compute/spark-env`) and driver-pod resources in each app's `app.conf` are needed _before_ `spark-submit` creates the pod; `submit.py` merges the two (app wins) into a temp `--properties-file`. Catalog/S3/event-log/executor config lives in `spark/config/{env}/spark.conf` because it's resolved _after_ the pod starts, inside `entrypoint.py`. `${VAR:-default}` is supported.
- `entrypoint.py` is deliberately context-agnostic — it never detects local vs. cluster; it just runs `AppFactory().build().execute()`. The local-vs-homelab choice (direct exec vs. `spark-submit --deploy-mode cluster`) lives in `spark/platform/submit.py`, a thin dispatcher that `subprocess.run()`s either `python -m spark.platform.entrypoint ...` (local) or `spark-submit --deploy-mode cluster ... local:///opt/app/spark/platform/entrypoint.py ...` (homelab). `submit.py` is deliberately blind to app classes and `--ymd`/`--hms` semantics — it just forwards whatever args it's given, unchanged; `AppFactory` (inside whichever `entrypoint.py` process ends up running) is still the sole place that requires `--ymd`/`--hms` for `SparkBatchAppBase` apps and raises if missing. Callers that know their target app is a batch app (mise's `sample`/`sample:ingest` tasks) compute `--ymd`/`--hms` via shell `date` and pass them through explicitly, same as before this dispatcher existed; the generic `spark-app` task doesn't, so its caller must supply them. `mise.toml`'s `spark-app`/`sample`/`sample:ingest` tasks all forward to `uv run python -m spark.platform.submit`. `catalog:apply`/`catalog:drop` go through `submit.py` too, always with `--env local`.
- Catalogs are the layers `bronze`/`silver`/`gold` (one Polaris catalog each, same names in every env); the namespace is the domain, so `bronze.sample.orders` means the same table under any `--env`. Spark holds no storage key for tables: catalogs send `X-Iceberg-Access-Delegation: vended-credentials` and Polaris returns short-lived S3 keys scoped to the table path. Only the file buckets outside the catalog (landing, logs) use a fixed s3a key.
- Inputs: apps name a role per input, never an env: `spark.table(self.input("prod").table("bronze.ads.clicks"))`, `spark.read.parquet(self.input().landing("..."))` (`spark/platform/inputs.py`). `self.input()` = the running env; a role maps to an env via `spark.dataworks.<role>` in spark.conf; landing buckets via `spark.dataworks.landing.<env>`. A table read from another env becomes `<env>_<layer>.<domain>.<table>` (read-only catalogs registered only in local's spark.conf). Writes always target the running env. Only landing is read by path; Iceberg tables only through the catalog. Local's `spark.dataworks.prod` is `homelab`: local reads homelab tables through `homelab_bronze/silver/gold` (reader principal, credential `${HOMELAB_READER_CREDENTIAL:-}`, fails only when used). Local reads homelab landing too (`spark.dataworks.landing.homelab`, per-bucket s3a endpoint + read-only key `${HOMELAB_LANDING_*:-}`).
- `catalog/ddl/{layer}/{domain}/{table}.sql` (layers: `bronze`/`silver`/`gold`) holds one `CREATE TABLE` with the table's current shape: edit it to change the table, never write `ALTER`. `catalog.ddl` (`spark/apps/catalog/ddl/`) reads files with Spark's parser and tables from the catalog (`tables.py`), compares them (`diff.py`, pure logic), plans every table, then applies (`app.py`). New columns and wider types are applied, removed columns are kept with a warning, anything else is an error and nothing is applied. No `LOCATION` (Polaris places tables).
- `dags/` is what Airflow loads (git-sync on `main`). Every DAG starts Spark apps through `spark_app()` (`dags/common/spark.py`): `SparkSubmitOperator` in cluster mode with `track_driver_via_k8s_api=True`, using the same `submit.conf` + `app.conf` as `submit.py` and the `spark_k8s` connection (platform-infra orchestration stack). Don't call `submit.py --env homelab` from a DAG: `spark-submit` cluster mode exits 0 even when the driver fails. Driver logs are in Grafana (VictoriaLogs), not in the task log.
- `dags/ad_attribution/`: `criteo_source` (by hand; simulator pod: original dataset → `dataworks-homelab-source` bucket → landing) and `ad_attribution_daily` (catchup over 2024-01-01..03-01: bronze → silver → gold). Non-Spark pods go through `image_pod()` (`dags/common/pod.py`). One table, one writer at a time (`max_active_tis_per_dag=1`): parallel commits to one Iceberg table run out of retries.
- `spark/apps/ad_attribution/`: transforms are plain DataFrame functions in `transforms.py`, tested with `spark_session`; `quality.py` checks run before the write, so a bad day writes nothing. Days are replaced with `replace_day()` (`day.py`).
- Homelab hostnames are the same inside and outside the cluster (`https://polaris-homelab.revelly.io`, `https://s3-homelab.revelly.io`; pods resolve them to Traefik), so in-cluster drivers and local's read-only `homelab_*` catalogs use the same addresses. Drivers write event logs to `s3a://dataworks-homelab-logs/spark-events` for the History Server (platform-infra compute stack). No Spark Operator.

## Conventions

- Commits: single-line message, no body, no `Co-authored-by` trailer. Feature commits are a capitalized descriptive sentence with no type prefix; `chore:` prefix for chores only. Split work into small dependency-ordered commits when asked.
- Solo project — commits go straight to `main`, no branch/PR workflow.
- Ruff line-length 120. sqlfluff dialect `sparksql`, rule `RF05` excluded (false-positives on Iceberg `TBLPROPERTIES` keys).

## Docs

- `docs/` is for external readers and is written in English.
- Korean notes, progress logs, and anything not meant for sharing go under `work/` (gitignored).

## Env setup

- No `.env` files. `--env local` uses committed dev values; homelab secrets live only in k8s Secrets created by platform-infra (`secrets:sync`).
- `mise run infra:up` must be running before local Spark apps that touch SeaweedFS/Polaris. Every key in the local stack is a fixed dev value committed on purpose (`docker/compose.yml`, `docker/seaweedfs/iam.json`).
