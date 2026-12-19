# Config

How an app's merged config is assembled, why config files are in Spark's own native format instead of YAML, and what has to be known before a homelab submission versus what's resolved once the app starts.

Back to the [framework overview](../spark-app-framework.md) · lifecycle context in [lifecycle.md](lifecycle.md).

## Files are Spark-native properties, not YAML

`spark/config/{env}/spark.conf` and each app's `spark/apps/{app_name}/app.conf` use the same format as Spark's own `spark-defaults.conf` — one `key value` pair per line, `#` comments, no nesting:

```
spark.sql.shuffle.partitions 4
spark.sql.catalog.bronze.uri ${POLARIS_URI}
```

This is deliberate: it means an app's `app.conf` can be handed to `spark-submit --properties-file` directly, with zero custom rendering step — see [Submit-time vs session-time](#submit-time-vs-session-time-config) below. Only `spark.*` conf keys live here; there is no app-level dataset/catalog schema anymore — apps call `spark.table(...)` / `spark.read`/`write` directly. Catalog names are the layers (`bronze`, `silver`, `gold`) and are the same in every env, so `bronze.sample.orders` means the same table under `--env local` and `--env homelab`. Which env an input is read from is chosen in code by role (`self.input()` for the running env, `self.input("prod")` for prod data) and resolved through `spark.dataworks.<role>` and `spark.dataworks.landing.<env>` in spark.conf; see `spark/platform/inputs.py`.

## The merge pipeline

```
.env.{env} (optional)               → secrets into os.environ (via load_dotenv)
spark/config/{env}/spark.conf   → shared infra (catalog, warehouse, spark.*)
spark/apps/{app_name}/app.conf       → per-app overrides
```

```mermaid
flowchart LR
    E[".env.{env}"] -->|load_dotenv| OS[(os.environ)]
    G["spark.conf"] --> X1["expand_env"]
    OS -.-> X1
    A["app.conf"] --> X2["expand_env"]
    OS -.-> X2
    X1 --> M["deep_merge<br/>(app wins at leaf keys)"]
    X2 --> M
    M --> C[["merged config dict"]]
```

`--env` selects both the dotenv file and the config directory. `${VAR}` placeholders are substituted from `os.environ` (plus `.env.{env}` if it exists); a missing variable raises `ValueError` rather than silently blanking. `${VAR:-default}` falls back to the default instead. No env ships a `.env` file: homelab's values come from k8s Secrets (see [Secrets](#secrets-secretkeyref-never-literal-values)).

## Two entry points: `load_global` vs `load`

`ConfigLoader` (`common/config/loader.py`) exposes two class methods. The difference is just _whether an app overlay is merged in_:

| Method | Reads | Used by |
| --- | --- | --- |
| `load_global(env)` | `.env.{env}` + `spark.conf`, `${VAR}`-expanded | Ops apps (no overlay), **notebooks**, and internally by `load()` |
| `load(app_name, env)` | `load_global(env)` **+** the app's `app.conf` | Tests and tools that want the merged dict without an app object |

`load_global()` is self-contained and expands `${VAR}` itself, so it is safe to call directly.

### How apps trigger the merge

Apps do not call `ConfigLoader` directly. `SparkAppBase.__init__` does it through a hook:

```python
# common/bases/base.py
def _load_config(self) -> dict:
    global_config = ConfigLoader.load_global(self._env)   # already expanded
    overlay = expand_env(self.load_overlay_config())      # the app's app.conf, if any
    return deep_merge(global_config, overlay)
```

`load_overlay_config()` is the "hole" (see [lifecycle.md](lifecycle.md#the-one-idea-a-template-method-with-holes)): `SparkBatchAppBase` reads the app's required `app.conf`; `SparkOpsAppBase` reads it only if present.

## Building the SparkSession

The merged config (a flat `spark.*` → value dict) feeds a single pure function:

```python
# common/spark_session.py
build_spark_session(app_name, config) -> SparkSession
```

`SparkAppBase._build_spark()` is a one-line wrapper over it. The same function is what notebooks call directly — no app object required:

```python
from spark.platform.config.loader import ConfigLoader
from spark.platform.spark_session import build_spark_session

spark = build_spark_session("notebooks", ConfigLoader.load_global("local"))
```

## Submit-time vs session-time config

For `--env homelab`, some settings have to exist **before** the driver pod does, and some only matter **after** `entrypoint.py` starts running inside it. Mixing these up either breaks submission (spark-submit can't create a pod without an image/namespace) or, worse, silently breaks `--env local` (an app-specific `spark.master` merged into every env's session would override `local[*]`).

|  | Needed at `spark-submit` time | Needed at SparkSession-creation time |
| --- | --- | --- |
| **Same for every app** | `spark/config/{env}/submit.conf`: master, image, namespace, service account, Secret references | `spark/config/{env}/spark.conf`: catalogs, S3, event logs, executor sizing |
| **Varies per app** | the app's `app.conf`: the driver pod's own resources (`spark.driver.memory`, `spark.kubernetes.driver.request/limit.cores`) | the app's `app.conf`, merged over `spark.conf` like any other override |

`spark/platform/submit.py` merges `submit.conf` with the app's `app.conf` (app wins) into one temporary file and passes it as `spark-submit --properties-file`. Driver resources belong there because they fix the driver pod's `requests`/`limits` at creation time; by the time `entrypoint.py` builds the session the pod already exists. Executors are requested by the running driver, so their sizing stays in `spark.conf`.

`app.conf` values are safe to merge into `--env local` sessions too: the k8s-only keys mean nothing under `local[*]`.

### Secrets: `secretKeyRef`, never literal values

`spark.conf` refers to secrets as `${VAR}`; `ConfigLoader` expands them in Python before `.config()`. Spark's own properties parser has no `${VAR}` support, so `submit.conf` instead tells the driver pod where to find the values:

```
spark.kubernetes.driver.secretKeyRef.POLARIS_CREDENTIAL spark-env:POLARIS_CREDENTIAL
```

kubelet turns `<secret>:<key>` into an env var when the driver container starts, so the value never appears in git, in the spark-submit command, or in a conf file. platform-infra's `secrets:sync` creates `compute/spark-env` (the Polaris spark principal and the landing/logs S3 key) and `compute/spark-reader` (the read-only principal).

Laptops get only `compute/spark-reader`: Spark mise tasks first evaluate `scripts/homelab-env.sh`, which exports it when the cluster is reachable. Local runs use it for the read-only `homelab_*` catalogs and homelab landing (`${HOMELAB_READER_CREDENTIAL:-}`, `${HOMELAB_LANDING_ACCESS_KEY:-}`; unset, they fail only when a job reads them). Nothing that writes to homelab runs on a laptop: homelab DDL runs in the cluster through the `catalog_ddl` Airflow DAG, and `catalog:apply` only touches the local stack.

## What lives where

| Concern | `submit.conf` | `spark.conf` | app's `app.conf` |
| --- | --- | --- | --- |
| master, image, namespace, service account (`--env homelab`) | ✅ | — | — |
| secret references for the driver pod | ✅ | — | — |
| catalogs, S3, event logs (secrets via `${VAR}`) | — | ✅ | — |
| executor sizing | — | ✅ (default) | override if a job needs a different shape |
| driver's own pod resources (`--env homelab`) | — | — | ✅ |
