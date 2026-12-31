# Runtime image for `--env homelab` (spark-submit --deploy-mode cluster, no Operator/CRD).
# --env local never uses this image. CI rebuilds on every push touching spark/**,
# catalog/**, pyproject.toml, uv.lock, or this file.

# Scala UDFs. The sbt version is also in mise.toml and spark/udf/project/build.properties.
FROM sbtscala/scala-sbt:eclipse-temurin-17.0.21.1_2_1.13.2_2.13.18 AS udf
WORKDIR /udf
# Dependencies first: a code change rebuilds only the last step.
COPY spark/udf/build.sbt ./
COPY spark/udf/project/build.properties project/
RUN sbt --batch update
COPY spark/udf/src/ src/
RUN sbt --batch package

# Base tag must match pyspark's version in pyproject.toml (pyspark==4.1.1).
FROM apache/spark:4.1.1-python3

USER root

# Iceberg/S3 jars, baked in so pods never need Maven access at submit time. Resolved via
# Ivy (spark-submit --packages), not individual curls — curl only grabs the named jars
# and misses transitive deps, which throws ClassNotFoundException at runtime, not at build
# time. One AWS SDK for both Iceberg and S3A, at the version Iceberg was built with: with
# iceberg-aws-bundle there were two, and executors died when Iceberg closed its S3 client
# (NoSuchMethodError: IoUtils.closeQuietlyV2). Keep in step with spark/config/local/spark.conf.
ARG ICEBERG_VERSION=1.11.0
ARG HADOOP_AWS_VERSION=3.4.1
ARG AWS_SDK_VERSION=2.44.4
RUN echo "print('resolved')" > /tmp/noop.py && \
    "$SPARK_HOME/bin/spark-submit" \
      --packages "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:${ICEBERG_VERSION},org.apache.hadoop:hadoop-aws:${HADOOP_AWS_VERSION},software.amazon.awssdk:bundle:${AWS_SDK_VERSION}" \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      /tmp/noop.py && \
    find /tmp/.ivy2/jars -name '*.jar' -exec cp -n {} "$SPARK_HOME/jars/" \; && \
    rm -rf /tmp/.ivy2 /tmp/noop.py

# Scala UDFs (spark/udf/), on the classpath of every driver and executor.
COPY --from=udf /udf/target/data-platform-udf.jar $SPARK_HOME/jars/

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# spark user's $HOME is /nonexistent (see base image's useradd), so uv needs an explicit
# writable cache/python dir. Pin the Python version too — otherwise uv auto-picks past
# pyproject.toml's floor (>=3.12).
ENV UV_PYTHON=3.12
ENV UV_PYTHON_INSTALL_DIR=/opt/app/.uv-python
ENV UV_CACHE_DIR=/opt/app/.uv-cache

# /opt is root-owned in the base image, so `spark` can't create /opt/app itself.
# Do that once as root, then run everything else as spark — avoids a trailing
# `chown -R`, which on overlayfs copies the *entire* tree into a new layer just to
# flip ownership bits (was ~500MB of pure duplication here).
RUN mkdir -p /opt/app && chown spark:spark /opt/app
WORKDIR /opt/app
USER spark

COPY --chown=spark:spark pyproject.toml uv.lock ./
# pyspark deliberately excluded: the base image already bundles a matching pyspark
# (same Spark distribution) at $SPARK_HOME/python — see PYTHONPATH below. Reinstalling
# it from PyPI just to run under k8s would duplicate ~480MB for nothing.
RUN uv sync --frozen --no-dev --no-install-package pyspark && rm -rf "$UV_CACHE_DIR"

# Framework, then env config, then apps: an app-only change rebuilds only the last layer. Tests stay out.
COPY --chown=spark:spark spark/__init__.py spark/
COPY --chown=spark:spark spark/platform/ spark/platform/
COPY --chown=spark:spark spark/config/ spark/config/
COPY --chown=spark:spark catalog/ catalog/
COPY --chown=spark:spark spark/apps/ spark/apps/

# entrypoint.py runs as a bare script path, so only its own dir lands on sys.path by
# default — add the repo root for `import spark...`, plus the base image's own
# pyspark/py4j zips (see the --no-install-package pyspark note above).
ENV PYTHONPATH=/opt/app:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
ENV PYSPARK_PYTHON=/opt/app/.venv/bin/python3
ENV PATH="/opt/app/.venv/bin:${PATH}"

# Logged by catalog.ddl, so a run shows which commit's DDL it applied.
ARG GIT_SHA=unknown
ENV GIT_SHA=${GIT_SHA}

# Base image's own ENTRYPOINT/CMD stays — spark-submit --deploy-mode cluster needs it.
USER spark
