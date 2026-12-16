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
cp .env.local.example .env.local # required — dev credentials for the local stack
```

Each `--env` reads its own secrets file (gitignored): `.env.local`, `.env.homelab`, …  
Templates are committed as `.env.<env>.example`.

`mise run setup` runs:

1. `mise install` — Python 3.12 (from `mise.toml`)
2. `uv sync` — create `.venv` and install packages from `pyproject.toml`

Packages installed into `.venv` include:

| Group   | Packages                                     |
| ------- | -------------------------------------------- |
| runtime | `pyspark` (4.1.1), `pyyaml`, `python-dotenv` |
| dev     | `pytest`, `ruff`, `jupyterlab`               |

`mise run setup` does **not** install or start: OpenJDK, Docker, or Jupyter. Use `mise run jupyter` when you want a notebook server.

Entering the project directory auto-activates `.venv` (`python.uv_venv_auto`).

### Jupyter (after setup)

```bash
mise run jupyter   # opens notebooks/
```

Get a `SparkSession` using the same env config (`spark_app/config/{env}/spark.conf`) as the app framework:

```python
from spark_app.common.config.loader import ConfigLoader
from spark_app.common.spark_session import build_spark_session

spark = build_spark_session("notebooks", ConfigLoader.load_global("local"))
```

See `notebooks/sample.ipynb` for a full example.

## Local stack

Docker Compose (`docker/compose.yml`) runs the same storage, catalog and credential path as the homelab cluster:

- **SeaweedFS**: S3 API and STS. Buckets `dataworks-local-landing`, `-warehouse`, `-logs`. The sample parquet from `fixtures/` is copied to `landing/sample/orders/`.
- **Polaris** on **Postgres**: Iceberg REST catalogs `bronze`, `silver`, `gold`, and a `spark` principal that can write to all three.

Spark holds no storage key for tables. It logs in to Polaris, and Polaris returns short-lived S3 keys scoped to the table path (credential vending through SeaweedFS STS). Only the landing and logs buckets, which sit outside the catalog, use a fixed SeaweedFS key.

```bash
mise run infra:up
```

| Service           | URL                               |
| ----------------- | --------------------------------- |
| SeaweedFS S3, STS | http://localhost:8333             |
| Polaris           | http://localhost:8181/api/catalog |

Every key and password in the stack is a fixed development value, committed on purpose (`docker/compose.yml`, `.env.local.example`). The setup services are safe to run again; `infra:up` repeats them each time.

Apply Iceberg DDL (once per fresh stack, or after DDL changes):

```bash
mise run catalog:apply --env local --layer bronze --domain sample --table orders
```

## Run apps

Requires OpenJDK. Use `--env local` on the Mac; `--env homelab` or `--env aws` for remote targets (see `spark_app/config/{env}/`).

Start the local stack before running apps (`mise run infra:up`).

### Sample apps

**Ingest**: landing parquet → `bronze.sample.orders`:

```bash
mise run catalog:apply --env local --layer bronze --domain sample --table orders
mise run sample:ingest
```

**Summary**: read `bronze.sample.orders`, aggregate by status, print:

```bash
mise run sample
```

Ingest reads `s3a://dataworks-local-landing/sample/orders/orders.parquet`. Summary reads `bronze.sample.orders` from the env that plays the prod role.

### Reading inputs from another env

App code says which role each input comes from, never which env:

```python
clicks = spark.table(self.input("prod").table("bronze.ads.clicks"))  # prod data
convs = spark.table(self.input().table("bronze.ads.conversions"))    # the env the app runs in
files = spark.read.parquet(self.input().landing("ads/conversions/"))  # landing file
```

`spark_app/config/{env}/spark.conf` maps the role to an env (`spark.dataworks.prod`) and each env to its landing bucket (`spark.dataworks.landing.<env>`). Under `--env homelab` or `--env aws`, prod is the env itself, so the same code reads its own data. Under `--env local`, prod data comes through read-only `<env>_<layer>` catalogs (`homelab_bronze.ads.clicks`). Writes always go to the env the app runs in. Iceberg tables are read through the catalog only, never by path.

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
| `mise run catalog:apply --env local --layer … --domain … --table …` | Apply Iceberg DDL |
| `mise run catalog:drop --env local --layer … --domain … --table …` | Drop Iceberg table |
| `mise run sample:ingest` | Run `sample.orders_ingest` (needs catalog:apply) |
| `mise run sample` | Run `sample.orders_summary` (needs sample:ingest) |
| `mise run spark-app -- ...` | Run any Spark app |
| `mise run clean-cache` | Remove pytest/ruff/`__pycache__` caches |
