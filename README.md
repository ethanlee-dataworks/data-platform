# data-platform

A data platform repository for running Spark apps.

Framework design (config merge, datasets, components): [docs/spark-app-framework.md](docs/spark-app-framework.md).

## Prerequisites

Install these on the host before `mise run setup`. System Python is not required.

| Tool | Purpose | Install (macOS) |
| --- | --- | --- |
| [mise](https://mise.jdx.dev/) | Python version + task runner | `brew install mise` |
| [uv](https://docs.astral.sh/uv/) | venv + package sync | `brew install uv` |
| OpenJDK | PySpark (JVM) | `brew install openjdk` |
| Docker | Local stack (SeaweedFS, Polaris) | [Docker Desktop](https://www.docker.com/products/docker-desktop/) |

Configure mise in `~/.zshrc`:

```bash
eval "$(mise activate zsh)"
```

Then `source ~/.zshrc`.

## Host setup

One-time project setup:

```bash
cd data-platform
mise trust                       # trust mise.toml
mise run setup                   # Python 3.12 + .venv + packages
```

No secrets file is needed. `--env local` uses fixed dev values; `--env homelab` reads k8s Secrets that platform-infra creates (laptops get only the read-only one, via `scripts/homelab-env.sh`).

`mise run setup` runs:

1. `mise install` — Python 3.12 (from `mise.toml`)
2. `uv sync` — create `.venv` and install packages from `pyproject.toml`

Packages installed into `.venv` include:

| Group   | Packages                                                    |
| ------- | ----------------------------------------------------------- |
| runtime | `pyspark` (4.1.1), `pyyaml`, `python-dotenv`                |
| dev     | `pytest`, `ruff`, `sqlfluff`, `jupyterlab`, `duckdb`, `dbt` |

`mise run setup` does **not** install or start: OpenJDK, Docker, or Jupyter. Use `mise run jupyter` when you want a notebook server.

Entering the project directory auto-activates `.venv` (`python.uv_venv_auto`).

### Jupyter (after setup)

```bash
mise run jupyter   # opens notebooks/
```

Get a `SparkSession` using the same env config (`spark/config/{env}/spark.conf`) as the app framework:

```python
from spark.platform.config.loader import ConfigLoader
from spark.platform.spark_session import build_spark_session

spark = build_spark_session("notebooks", ConfigLoader.load_global("local"))
```

See `notebooks/sample.ipynb` for a full example.

## Local stack

Docker Compose (`docker/compose.yml`) runs the same storage, catalog and credential path as the homelab cluster:

- **SeaweedFS**: S3 API and STS. Buckets `dataworks-local-landing`, `-warehouse`, `-logs`. The sample parquet from `docker/seaweedfs/fixtures/` is copied to `landing/sample/orders/`.
- **Polaris** on **Postgres**: Iceberg REST catalogs `bronze`, `silver`, `gold`, and a `spark` principal that can write to all three.

Spark holds no storage key for tables. It logs in to Polaris, and Polaris returns short-lived S3 keys scoped to the table path (credential vending through SeaweedFS STS). Only the landing and logs buckets, which sit outside the catalog, use a fixed SeaweedFS key.

```bash
mise run infra:up
```

| Service           | URL                               |
| ----------------- | --------------------------------- |
| SeaweedFS S3, STS | http://localhost:8333             |
| Polaris           | http://localhost:8181/api/catalog |

Every key and password in the stack is a fixed development value, committed on purpose (`docker/compose.yml`, `spark/config/local/spark.conf`). The setup services are safe to run again; `infra:up` repeats them each time.

Apply Iceberg DDL (once per fresh stack, or after DDL changes):

```bash
mise run catalog:apply --env local --layer bronze --domain sample --table orders
```

## Run apps

Requires OpenJDK. Use `--env local` on the Mac; `--env homelab` or `--env aws` for remote targets (see `spark/config/{env}/`).

Start the local stack before running apps (`mise run infra:up`).

### Sample apps

**Ingest**: landing parquet → `bronze.sample.orders`:

```bash
mise run catalog:apply
mise run sample:ingest
```

**Summary**: read `bronze.sample.orders`, aggregate by status, print:

```bash
mise run sample
```

Ingest reads `s3a://dataworks-local-landing/sample/orders/orders.parquet`. Summary reads `bronze.sample.orders` from the env that plays the prod role.

### Criteo source data

The ad pipeline uses the [Criteo attribution dataset](https://huggingface.co/datasets/criteo/criteo-attribution-dataset) (CC BY-NC-SA 4.0): 16.5 million ad impressions, each already joined with its click and its later conversion. The data is not in this repository.

```bash
mise run criteo:download   # about 650 MB, checked against a pinned SHA-256, to data/criteo/
mise run criteo:split      # daily files in the local landing bucket
```

In production these arrive separately: the ad server sends impressions and clicks as they happen, and the advertiser reports conversions once a day. `criteo:split` restores that, and drops everything an ad server could not have known at the time, such as which clicks led to a conversion. Timestamp 0 becomes 2024-01-01 00:00 UTC.

| Path in landing | Days | Complete when |
| --- | --- | --- |
| `criteo/impressions/dt=YYYY-MM-DD/part-0.parquet` | 2024-01-01 to 01-31 | `_SUCCESS` exists (also on later days, which have no ads) |
| `criteo/clicks/dt=YYYY-MM-DD/part-0.parquet` | 2024-01-01 to 01-31 | same |
| `criteo/conversions/dt=YYYY-MM-DD/conversions.parquet` | 2024-01-01 to 03-01 | the file exists |

Running a day again replaces the same files with the same content. `--start` and `--end` limit the days.

Load one day into bronze (`--table` is `impressions`, `clicks` or `conversions`):

```bash
mise run catalog:apply --layer bronze --domain criteo
mise run spark-app -- --app_name ad_attribution.bronze_ingest --env local --ymd 2024-01-15 --hms 000000 --table clicks
```

The next steps take the same arguments, without `--table`. Run them in this order:

| App | Writes |
| --- | --- |
| `ad_attribution.bronze_ingest` | `bronze.criteo.impressions`, `clicks`, `conversions`: landing files with their values unchanged |
| `ad_attribution.silver_events` | `silver.criteo.impressions`, `clicks`: checked and cleaned |
| `ad_attribution.silver_conversions` | `silver.criteo.conversions`: one row per `(conversion_id, user_id)`, because users share a `conversion_id` |
| `ad_attribution.silver_attribution` | `silver.criteo.user_journeys`: which ads came before each conversion. `attribution`: how four models share its credit |

Then build gold with dbt, which runs DuckDB and reaches Iceberg through Polaris:

```bash
mise run gold --ymd 2024-01-15                  # one day, plus the 30 days before it that it can still change
mise run gold --ymd 2024-03-01 --full-refresh   # every day in silver
```

| Table | One row per |
| --- | --- |
| `gold.ads.campaign_daily` | campaign and day: cost, clicks, CTR, conversions, and CPA for each attribution model |
| `gold.ads.attribution_comparison` | conversion day, campaign and model, next to what the advertiser credited |
| `gold.ads.conversion_lag` | conversion day, campaign and number of days from ad to conversion |

The dataset records which clicks led to each conversion. The pipeline never reads that, so it works as an answer key: the journeys built in silver match it exactly for 99.96% of the 438,730 conversions.

On homelab, the `criteo_source` Airflow DAG fills landing and `ad_attribution_daily` runs all of the above day by day (`dags/ad_attribution/`).

`bronze_ingest` replaces that day in `bronze.criteo.<table>` and changes no values. It stops without writing when the day is not complete in landing, or when the files and the table have different columns.

### Table DDL

Each Iceberg table has one file, `catalog/ddl/{layer}/{domain}/{table}.sql`, holding the `CREATE TABLE` for its current shape. To change a table, edit the file. `catalog.ddl` compares the file with the table and runs what is missing:

| Difference                                                                    | Result                      |
| ----------------------------------------------------------------------------- | --------------------------- |
| Table does not exist                                                          | Created, with its namespace |
| New column in the file                                                        | Added at the same position  |
| Wider type (`INT` → `BIGINT`, `FLOAT` → `DOUBLE`, larger `DECIMAL` precision) | Applied                     |
| Column in the table but not in the file                                       | Kept, with a warning        |
| Different column comment                                                      | Not applied, with a warning |
| Any other type change, `NOT NULL`, partitioning, table properties             | Error                       |

Every table is planned first, and one error stops the run before anything changes. Locally, run `mise run catalog:apply` (`--dry-run` shows the plan). On homelab, trigger the `catalog_ddl` Airflow DAG (`dags/catalog/ddl.py`).

### Reading inputs from another env

App code says which role each input comes from, never which env:

```python
clicks = spark.table(self.input("prod").table("bronze.ads.clicks"))  # prod data
convs = spark.table(self.input().table("bronze.ads.conversions"))    # the env the app runs in
files = spark.read.parquet(self.input().landing("ads/conversions/"))  # landing file
```

`spark/config/{env}/spark.conf` maps the role to an env (`spark.dataworks.prod`) and each env to its landing bucket (`spark.dataworks.landing.<env>`). Under `--env homelab` or `--env aws`, prod is the env itself, so the same code reads its own data. Under `--env local`, prod data comes through read-only `<env>_<layer>` catalogs (`homelab_bronze.ads.clicks`). Writes always go to the env the app runs in. Iceberg tables are read through the catalog only, never by path.

### Any app

```bash
mise run spark-app \
  --app_name sample.orders_summary \
  --env local \
  --ymd 2026-07-14 \
  --hms 100000
```

Extra CLI flags (key-value pairs after required args):

```bash
mise run spark-app \
  --app_name sample.orders_summary \
  --env local \
  --ymd 2026-07-14 \
  --hms 100000 \
  --bucket my-bucket
```

### CLI arguments

| Argument      | Required                          | Description                                     |
| ------------- | --------------------------------- | ----------------------------------------------- |
| `--app_name`  | yes                               | App package path (e.g. `sample.orders_summary`) |
| `--env`       | yes                               | `local`, `homelab`, or `aws`                    |
| `--ymd`       | only for `SparkBatchAppBase` apps | Date (`YYYY-MM-DD`)                             |
| `--hms`       | only for `SparkBatchAppBase` apps | Time (`HHMMSS`)                                 |
| `--key value` | no                                | Extra args passed to `self.extra_args`          |

`--ymd`/`--hms` are required when `--app_name` resolves to a `SparkBatchAppBase` app (e.g. the sample apps) and rejected otherwise (e.g. `SparkOpsAppBase` apps like `catalog.ddl`).

Config merge, app layout, and startup logs: [docs/spark-app-framework.md](docs/spark-app-framework.md).

## mise tasks

| Task | Description |
| --- | --- |
| `mise run setup` | Install Python 3.12, sync `.venv` |
| `mise run infra:up` | Start SeaweedFS + Polaris + Postgres, create buckets, catalogs and the spark principal |
| `mise run infra:down` | Stop local stack |
| `mise run catalog:apply [--layer … --domain … --table …] [--dry-run]` | Make local Iceberg tables match `catalog/ddl/` |
| `mise run catalog:drop --layer … --domain … --table …` | Drop a local Iceberg table |
| `mise run criteo:download` | Download the Criteo dataset to `data/criteo/` |
| `mise run criteo:split [--start … --end …]` | Split it into daily files in the local landing bucket |
| `mise run gold --ymd … [--full-refresh]` | Build and test the gold tables with dbt |
| `mise run lint` / `mise run test` | What CI runs on every push |
| `mise run sample:ingest` | Run `sample.orders_ingest` (needs catalog:apply) |
| `mise run sample` | Run `sample.orders_summary` (needs sample:ingest) |
| `mise run spark-app -- ...` | Run any Spark app |
| `mise run clean-cache` | Remove pytest/ruff/`__pycache__` caches |
