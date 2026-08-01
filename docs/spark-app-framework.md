# Spark App Framework

Design notes for the `spark_app` PySpark execution framework in this repository.

For setup and CLI usage, see the root [README](../README.md). This page is a map — the details live in two focused docs:

- **[lifecycle.md](spark-app/lifecycle.md)** — how an app runs, the template-method lifecycle, and a walk through the core flow. **Start here.**
- **[config.md](spark-app/config.md)** — config merge, `load_global` vs `load`, the SparkSession builder, submit-time vs session-time config.

## Goals

- Provide a **single entrypoint** for all Spark apps (`spark_app.entrypoint`), unchanged regardless of where it runs
  (local process, or the driver pod a `spark-submit --deploy-mode cluster` creates for `--env homelab`).
- Merge **environment infra config** and **per-app config** once at build time, using Spark's own native config
  format (no custom YAML schema) so the same files work directly with `spark-submit --properties-file`.
- Keep the framework small — apps read/write via plain `spark.table(...)` / `spark.read`/`write` calls using each
  env's own Iceberg catalog (named identically to `--env`) or `s3a://{env}/...` paths; no dataset abstraction layer.

## App layout

Each app is a Python package under `spark_app/` whose `app.py` defines exactly one concrete `SparkAppBase`
subclass — either a `SparkBatchAppBase` app (ymd/hms-partitioned, requires `app.conf`) or a `SparkOpsAppBase` app
(one-off/maintenance, `app.conf` optional):

```
spark_app/
└── sample/orders_summary/
    ├── app.py        # OrdersSummaryApp(SparkBatchAppBase)
    └── app.conf       # app-specific Spark config (merged on top of spark_app/config/{env}/spark.conf)

spark_app/catalog/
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

`--ymd`/`--hms` are required only when `--app_name` resolves to a `SparkBatchAppBase` subclass (`AppFactory` checks
this after importing the app class); `SparkOpsAppBase` apps reject them.

Package depth is not limited — e.g. `mart.orders.daily_summary` maps to `spark_app/mart/orders/daily_summary/app.py`.
Intermediate directories must be valid Python packages (`__init__.py`).

## `--env local` vs `--env homelab`

- **`--env local`**: `mise run sample` runs `uv run python -m spark_app.entrypoint ...` directly — a plain local
  process, `spark.master=local[*]`.
- **`--env homelab`**: `mise run sample --env homelab` wraps the same `entrypoint.py` in
  `spark-submit --deploy-mode cluster --master k8s://...` (no Spark Operator/CRD). `spark-submit` creates the
  driver pod and exits; `entrypoint.py` itself never knows or cares which context it's running in — it always just
  does `AppFactory().build().execute()`. See [config.md](spark-app/config.md) for what has to be known before the
  pod exists (driver's own image/resources, in each app's `app.conf`) versus what's resolved once the app starts
  (catalog/S3/executor config, in `spark_app/config/{env}/spark.conf`).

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

`SparkBatchAppBase` and `SparkOpsAppBase` are **siblings**, not parent/child. Both fill the same hooks that
`SparkAppBase.execute()` calls; each fills them differently. See
[lifecycle.md](spark-app/lifecycle.md#the-one-idea-a-template-method-with-holes) for the hook-by-hook breakdown.

| Base | ymd/hms | `app.conf` | Example apps |
| --- | --- | --- | --- |
| `SparkBatchAppBase` | required | required | `OrdersIngestApp`, `OrdersSummaryApp` |
| `SparkOpsAppBase` | rejected | optional | `CatalogDdlApp` (+ future Iceberg compaction) |

## Core components

| Class / function | Module | Role |
| --- | --- | --- |
| **AppFactory** | `common/app_factory.py` | **Factory** — parse CLI, import & find the app class, require `--ymd`/`--hms` only for Batch apps |
| **ConfigLoader** | `common/config/loader.py` | `load_global(env)` and `load(app_name, env)`; `${VAR}` expand via `config/merge.expand_env` |
| **SparkAppBase** | `common/bases/base.py` | **Template Method** — fixed lifecycle: load config → build spark → `_prepare` → `_log_startup` → `run` → stop |
| **SparkBatchAppBase** | `common/bases/batch.py` | ymd/hms, required `app.conf` |
| **SparkOpsAppBase** | `common/bases/ops.py` | No ymd/hms; `app.conf` optional |
| **build_spark_session** | `common/spark_session.py` | Pure `(app_name, config) → SparkSession`, shared by app bases and notebooks |

Supporting modules: `config/merge.py` (`deep_merge`, `expand_env`, `load_properties`), `bases/logging.py`
(`log_batch_startup`, `log_ops_startup`).

## Testing

`tests/` contains **framework smoke tests only** — mock-based, no Docker/MinIO/Spark cluster required.

Coverage: `ConfigLoader` (merge + env substitution), `AppFactory`, `SparkAppBase` / `SparkBatchAppBase` /
`SparkOpsAppBase`, `CatalogDdlApp`.

Integration / E2E tests against real infra are not included yet.

Run: `mise run test`
