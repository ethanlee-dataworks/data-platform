# Runtime image for k8s cluster-mode submission via native `spark-submit --deploy-mode
# cluster` (see mise.toml's `sample`/`sample:ingest` tasks — no Spark Operator/CRD).
# CI rebuilds this on every push that touches spark_app/**, pyproject.toml, uv.lock, or
# this file — see .github/workflows/build-spark-image.yml. --env local never uses this
# image at all (runs directly via `uv run python -m spark_app.entrypoint`).
#
# Base tag must match pyspark's version in pyproject.toml exactly (pyspark==4.1.2) —
# verify apache/spark:4.1.2-python3 exists before the first build; bump both together.
FROM apache/spark:4.1.2-python3

USER root

# Iceberg + S3 jars, matching the versions spark_app/config/local/spark.conf pulls at
# runtime via spark.jars.packages. The homelab profile has no spark.jars.packages entry
# at all — these are baked in here instead, so driver/executor pods never need Maven
# access at submit time.
#
# Resolved via Ivy (spark-submit --packages), not individual `curl`s — curl-ing just the
# 4 named jars skips transitive dependencies (e.g. iceberg-aws-bundle needs AWS SDK v2's
# S3 Transfer Manager module), which surfaced as ClassNotFoundException at runtime that
# never showed up locally, since --env local resolves the same coordinates via Ivy too.
ARG ICEBERG_VERSION=1.11.0
ARG HADOOP_AWS_VERSION=3.4.1
ARG AWS_SDK_VERSION=1.12.367
RUN echo "print('resolved')" > /tmp/noop.py && \
    "$SPARK_HOME/bin/spark-submit" \
      --packages "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:${ICEBERG_VERSION},org.apache.iceberg:iceberg-aws-bundle:${ICEBERG_VERSION},org.apache.hadoop:hadoop-aws:${HADOOP_AWS_VERSION},com.amazonaws:aws-java-sdk-bundle:${AWS_SDK_VERSION}" \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      /tmp/noop.py && \
    find /tmp/.ivy2/jars -name '*.jar' -exec cp -n {} "$SPARK_HOME/jars/" \; && \
    rm -rf /tmp/.ivy2 /tmp/noop.py

# uv for a fast, lockfile-driven Python env matching pyproject.toml/uv.lock exactly.
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# uv's default behavior: download a *managed* interpreter into /root/.local/share/uv
# (since `uv sync` runs as root, below) and auto-pick the newest version satisfying
# pyproject.toml's open-ended `requires-python = ">=3.12"` — that produced 3.14 here,
# and more importantly /root is not traversable by the `spark` user this image runs
# as, so the venv's python symlink pointed somewhere spark could never reach no matter
# what /opt/app itself is chowned to. Pin the version and relocate the install under
# /opt/app so it's covered by the chown below.
ENV UV_PYTHON=3.12
ENV UV_PYTHON_INSTALL_DIR=/opt/app/.uv-python

WORKDIR /opt/app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

COPY spark_app/ spark_app/
COPY catalog/ catalog/

# ConfigLoader.load_global() requires .env.{env} to exist on disk even though the real
# values are injected as env vars via spark.kubernetes.driver.secretKeyRef.* (see each
# app's app.conf, e.g. spark_app/sample/orders_summary/app.conf) — load_dotenv() never
# overrides an already-set var, so an empty placeholder satisfies the existence check
# without shadowing the Secret-injected values.
RUN touch .env.homelab

# uv sync (above, as root) leaves /opt/app owned by root; the base image runs as `spark`.
RUN chown -R spark:spark /opt/app

# mainApplicationFile runs entrypoint.py as a bare script path (not `python -m`), so only
# its own directory would land on sys.path by default — add the repo root so
# `import spark_app...` resolves.
ENV PYTHONPATH=/opt/app
# Driver and executor Python workers must use the uv-managed venv (pyspark==4.1.2 from
# pyproject.toml), not whatever system python3 the base image ships.
ENV PYSPARK_PYTHON=/opt/app/.venv/bin/python3
ENV PATH="/opt/app/.venv/bin:${PATH}"

# Leave the base image's own ENTRYPOINT/CMD alone — spark-submit --deploy-mode cluster
# relies on it (/opt/entrypoint.sh dispatch) to launch the driver/executor correctly.
USER spark
