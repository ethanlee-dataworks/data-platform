# Config

How an app's merged config is assembled, why config files are in Spark's own native format instead of YAML, and what has to be known before a homelab submission versus what's resolved once the app starts.

Back to the [framework overview](../spark-app-framework.md) · lifecycle context in [lifecycle.md](lifecycle.md).

## Files are Spark-native properties, not YAML

`spark_app/config/{env}/spark.conf` and each app's `spark_app/{app_name}/app.conf` use the same format as Spark's own `spark-defaults.conf` — one `key value` pair per line, `#` comments, no nesting:

```
spark.sql.shuffle.partitions 4
spark.sql.catalog.bronze.uri ${POLARIS_URI}
```

This is deliberate: it means an app's `app.conf` can be handed to `spark-submit --properties-file` directly, with zero custom rendering step — see [Submit-time vs session-time](#submit-time-vs-session-time-config) below. Only `spark.*` conf keys live here; there is no app-level dataset/catalog schema anymore — apps call `spark.table(...)` / `spark.read`/`write` directly. Catalog names are the layers (`bronze`, `silver`, `gold`) and are the same in every env, so `bronze.sample.orders` means the same table under `--env local` and `--env homelab`. Which env an input is read from is chosen in code by role (`self.input()` for the running env, `self.input("prod")` for prod data) and resolved through `spark.dataworks.<role>` and `spark.dataworks.landing.<env>` in spark.conf; see `spark_app/common/inputs.py`.

## The merge pipeline

```
.env.{env} (optional)               → secrets into os.environ (via load_dotenv)
spark_app/config/{env}/spark.conf   → shared infra (catalog, warehouse, spark.*)
spark_app/{app_name}/app.conf       → per-app overrides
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

`--env` selects both the dotenv file and the config directory. `${VAR}` placeholders are substituted from `os.environ` (plus `.env.{env}` if it exists); a missing variable raises `ValueError` rather than silently blanking. Local's spark.conf uses none.

## Two entry points: `load_global` vs `load`

`ConfigLoader` (`common/config/loader.py`) exposes two class methods. The difference is just _whether an app overlay is merged in_:

| Method | Reads | Used by |
| --- | --- | --- |
| `load_global(env)` | `.env.{env}` + `spark.conf`, `${VAR}`-expanded | Ops apps (no overlay), **notebooks**, and internally by `load()` |
| `load(app_name, env)` | `load_global(env)` **+** the app's `app.conf` | `SparkBatchAppBase` apps (via the `load_overlay_config()` hook) |

`load_global()` is self-contained and expands `${VAR}` itself, so it is safe to call directly.

### How apps trigger the merge

Apps do not call `ConfigLoader` directly. `SparkAppBase.__init__` does it through a hook:

```python
# common/bases/base.py
def _load_config(self) -> dict:
    global_config = ConfigLoader.load_global(self._env)   # already expanded
    overlay = expand_env(self.load_overlay_config())      # {} for Ops, app.conf for Batch
    return deep_merge(global_config, overlay)
```

`load_overlay_config()` is the "hole" (see [lifecycle.md](lifecycle.md#the-one-idea-a-template-method-with-holes)): `SparkBatchAppBase` fills it by reading the app's required `app.conf`; `SparkOpsAppBase` leaves it as `{}`.

## Building the SparkSession

The merged config (a flat `spark.*` → value dict) feeds a single pure function:

```python
# common/spark_session.py
build_spark_session(app_name, config) -> SparkSession
```

`SparkAppBase._build_spark()` is a one-line wrapper over it. The same function is what notebooks call directly — no app object required:

```python
from spark_app.common.config.loader import ConfigLoader
from spark_app.common.spark_session import build_spark_session

spark = build_spark_session("notebooks", ConfigLoader.load_global("local"))
```

## Submit-time vs session-time config

For `--env homelab`, some settings have to exist **before** the driver pod does, and some only matter **after** `entrypoint.py` starts running inside it. Mixing these up either breaks submission (spark-submit can't create a pod without an image/namespace) or, worse, silently breaks `--env local` (an app-specific `spark.master` merged into every env's session would override `local[*]`).

|  | Needed at `spark-submit` time | Needed at SparkSession-creation time |
| --- | --- | --- |
| **Same for every app** | image, namespace, service account — constructed as literal `--conf` flags by `spark_app/submit.py` itself, never in a conf file | `spark_app/config/{env}/spark.conf`: catalog/S3 (secrets via `${VAR}`), executor sizing |
| **Varies per app / tuned often** | each app's own `app.conf`: driver's own pod resources (`spark.driver.memory`, `spark.kubernetes.driver.request/limit.cores`) + `spark.kubernetes.driver.secretKeyRef.*` (secret **references**, not values — see below) | app's `app.conf`, merged over `spark.conf` same as any other override |

Why driver resources live in `app.conf` and get passed straight to `spark-submit --properties-file`: they decide the driver pod's own `resources.requests`/`limits`, which are fixed at pod-creation time — by the time `entrypoint.py`'s `.config()` calls run, the pod already exists and re-setting them has no effect. Executor sizing doesn't have this problem (executors are requested by the already-running driver), so it stays in `spark.conf` where `ConfigLoader` picks it up normally.

`app.conf` values are safe to also merge into `--env local` sessions — none of the k8s-only keys mean anything under `local[*]`, so they're simply ignored there.

### Secrets: `secretKeyRef`, never literal values

`spark.conf`'s catalog/S3 config uses `${VAR}` placeholders resolved by `ConfigLoader` from `.env.{env}` — fine for session-time config, since that substitution happens in Python before `.config()` is called. It does **not** work for `--properties-file` (Spark's own properties parser has no `${VAR}` support), so `app.conf` never contains secret values directly. Instead it references a pre-existing k8s Secret:

```
spark.kubernetes.driver.secretKeyRef.ICEBERG_REST_URI spark-homelab-env:ICEBERG_REST_URI
```

kubelet resolves `<secret-name>:<key>` into a real env var only once the driver container actually starts — the value itself never appears in git, in the spark-submit command, or in `app.conf`. The Secret is created once (not per submission) via `mise run homelab:sync-secret`.

## What lives where

| Concern | `spark_app/config/{env}/spark.conf` | app's `app.conf` |
| --- | --- | --- |
| catalog / S3 (secrets via `${VAR}`) | ✅ | — |
| executor sizing | ✅ (default) | override if a job needs a different shape |
| driver's own pod resources (`--env homelab`) | — | ✅ |
| secret references for the driver pod | — | ✅ |
| image / namespace / service account | — | neither — literal `--conf` flags constructed by `spark_app/submit.py`, same for every app |
