# Spark App Framework

Design notes for the PySpark execution framework in this repository (`spark/platform/`).

For setup and CLI usage, see the root [README](../README.md). This page is a map — the details live in three focused docs:

- **[lifecycle.md](spark-app/lifecycle.md)** — how an app runs, the template-method lifecycle, and a walk through the core flow. **Start here.**
- **[scala-udf.md](spark-app/scala-udf.md)** — writing, testing and shipping a Scala UDF for PySpark apps.
- **[config.md](spark-app/config.md)** — config merge, `load_global` vs `load`, the SparkSession builder, submit-time vs session-time config.

## Goals

- Provide a **single entrypoint** for all Spark apps (`spark.platform.entrypoint`), unchanged regardless of where it runs (local process, or the driver pod a `spark-submit --deploy-mode cluster` creates for `--env homelab`).
- Merge **environment infra config** and **per-app config** once at build time, using Spark's own native config format (no custom YAML schema) so the same files work directly with `spark-submit --properties-file`.
- Keep the framework small — apps read/write via plain `spark.table(...)` / `spark.read`/`write` calls using each env's own Iceberg catalog (named identically to `--env`) or `s3a://{env}/...` paths; no dataset abstraction layer.

## App layout

Each app is a Python package under `spark/apps/` whose `app.py` defines exactly one concrete `SparkAppBase` subclass — either a `SparkBatchAppBase` app (ymd/hms-partitioned, requires `app.conf`) or a `SparkOpsAppBase` app (one-off/maintenance, `app.conf` optional):

```
spark/apps/
└── sample/orders_summary/
    ├── app.py        # OrdersSummaryApp(SparkBatchAppBase)
    └── app.conf       # app-specific Spark config (merged on top of spark/config/{env}/spark.conf)

spark/apps/catalog/
└── ddl/
    └── app.py        # CatalogDdlApp(SparkOpsAppBase) — no app.conf needed
```

Run by dotted package name:

```bash
mise run spark-app \
  --app_name sample.orders_summary \
  --env local \
  --ymd 2026-07-01 \
  --hms 120000
```

`--ymd`/`--hms` are required only when `--app_name` resolves to a `SparkBatchAppBase` subclass (`AppFactory` checks this after importing the app class); `SparkOpsAppBase` apps reject them.

Package depth is not limited — e.g. `ads.attribution.daily_summary` maps to `spark/apps/ads/attribution/daily_summary/app.py`. Intermediate directories must be valid Python packages (`__init__.py`).

## `--env local` vs `--env homelab`

`mise run spark-app` / `sample` / `sample:ingest` all forward to `spark/platform/submit.py` (`uv run python -m spark.platform.submit ...`), which decides once, per invocation, which command to run:

- **`--env local`**: `submit.py` runs `python -m spark.platform.entrypoint ...` directly — a plain local process, `spark.master=local[*]`.
- **`--env homelab`**: `submit.py` runs `spark-submit --deploy-mode cluster --master k8s://... ... local:///opt/app/spark/platform/entrypoint.py ...` (no Spark Operator/CRD). `spark-submit` creates the driver pod and exits; `entrypoint.py` itself never knows or cares which context it's running in — it always just does `AppFactory().build().execute()`.

This branch deliberately does **not** live inside `entrypoint.py`: it's a pre-launch "which command do I run" decision (in-process exec vs. shelling out to `spark-submit`), not one process behaving differently at runtime, so putting it in `entrypoint.py` would give it nothing reliable to branch on. `submit.py` is deliberately blind to app classes and `--ymd`/`--hms` — it just forwards whatever args it's given, unchanged; `AppFactory` (see below) is still the only place that requires `--ymd`/`--hms` for `SparkBatchAppBase` apps and raises if they're missing. `mise run sample`/`sample:ingest` know their target app is a batch app, so they compute `--ymd`/`--hms` via shell `date` and pass them through explicitly; `mise run spark-app` doesn't know the target app ahead of time, so its caller must supply them. Airflow does not call `submit.py`, because `spark-submit --deploy-mode cluster` exits 0 even when the driver fails. DAGs use `spark_app()` (`dags/common/spark.py`): a `SparkSubmitOperator` that submits the same entrypoint with the same `submit.conf` + `app.conf`, then follows the driver pod and fails the task when the driver fails.

See [config.md](spark-app/config.md) for what has to be known before the pod exists (driver's own image/resources, in each app's `app.conf`) versus what's resolved once the app starts (catalog/S3/ executor config, in `spark/config/{env}/spark.conf`).

## Class hierarchy

```mermaid
classDiagram
    class SparkAppBase {
        <<abstract>>
        +app_name env config extra_args logger
        +execute() template method
        +run(spark) abstract
        #_build_spark()
        #_load_config()
        +load_overlay_config() hook, default empty
        +_prepare(spark) hook, default no-op
        +_log_startup() hook, default no-op
    }
    class SparkBatchAppBase {
        <<abstract>>
        +ymd hms
        +load_overlay_config() reads app.conf
        +_log_startup() log_batch_startup
    }
    class SparkOpsAppBase {
        <<abstract>>
        +_log_startup() log_ops_startup
    }
    class OrdersIngestApp
    class OrdersSummaryApp
    class CatalogDdlApp

    SparkAppBase <|-- SparkBatchAppBase
    SparkAppBase <|-- SparkOpsAppBase
    SparkBatchAppBase <|-- OrdersIngestApp
    SparkBatchAppBase <|-- OrdersSummaryApp
    SparkOpsAppBase <|-- CatalogDdlApp
```

`SparkBatchAppBase` and `SparkOpsAppBase` are **siblings**, not parent/child. Both fill the same hooks that `SparkAppBase.execute()` calls; each fills them differently. See [lifecycle.md](spark-app/lifecycle.md#the-one-idea-a-template-method-with-holes) for the hook-by-hook breakdown.

| Base                | ymd/hms  | `app.conf` | Example apps                                  |
| ------------------- | -------- | ---------- | --------------------------------------------- |
| `SparkBatchAppBase` | required | required   | `OrdersIngestApp`, `OrdersSummaryApp`         |
| `SparkOpsAppBase`   | rejected | optional   | `CatalogDdlApp` (+ future Iceberg compaction) |

## Core components

| Class / function | Module | Role |
| --- | --- | --- |
| **AppFactory** | `common/app_factory.py` | **Factory** — parse CLI, import & find the app class, require `--ymd`/`--hms` only for Batch apps |
| **submit** | `submit.py` | **Dispatcher** — decides `--env local` (in-process) vs `--env homelab` (`spark-submit` subprocess); blind to app classes, forwards `--ymd`/`--hms` unchanged |
| **ConfigLoader** | `common/config/loader.py` | `load_global(env)` and `load(app_name, env)`; `${VAR}` expand via `config/merge.expand_env` |
| **SparkAppBase** | `common/bases/base.py` | **Template Method** — fixed lifecycle: load config → build spark → `_prepare` → `_log_startup` → `run` → stop |
| **SparkBatchAppBase** | `common/bases/batch.py` | ymd/hms, required `app.conf` |
| **SparkOpsAppBase** | `common/bases/ops.py` | No ymd/hms; `app.conf` optional |
| **build_spark_session** | `common/spark_session.py` | Pure `(app_name, config) → SparkSession`, shared by app bases and notebooks |

Supporting modules: `config/merge.py` (`deep_merge`, `expand_env`, `load_properties`), `bases/logging.py` (`log_batch_startup`, `log_ops_startup`).

## Testing

`spark/tests/` contains **framework smoke tests only** — mock-based, no Docker, object storage or Spark cluster required.

Coverage: `ConfigLoader` (merge + env substitution), `AppFactory`, `SparkAppBase` / `SparkBatchAppBase` / `SparkOpsAppBase`, `CatalogDdlApp`.

Integration / E2E tests against real infra are not included yet.

Run: `mise run test`
