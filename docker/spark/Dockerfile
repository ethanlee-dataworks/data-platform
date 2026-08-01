# Runtime image for `--env homelab` (spark-submit --deploy-mode cluster, no Operator/CRD).
# --env local never uses this image. CI rebuilds on every push touching spark_app/**,
# pyproject.toml, uv.lock, or this file.
#
# Base tag must match pyspark's version in pyproject.toml (pyspark==4.1.2).
FROM apache/spark:4.1.2-python3

USER root

# Iceberg/S3 jars, baked in so pods never need Maven access at submit time. Resolved via
# Ivy (spark-submit --packages), not individual curls — curl only grabs the named jars
# and misses transitive deps (e.g. iceberg-aws-bundle needs AWS SDK v2's S3 Transfer
# Manager), which throws ClassNotFoundException at runtime, not at build time.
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

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# uv would otherwise download its managed Python into /root (uv sync runs as root here),
# which the `spark` user can't traverse, and auto-pick a version past pyproject.toml's
# floor. Pin it and relocate under /opt/app so the chown below covers it.
ENV UV_PYTHON=3.12
ENV UV_PYTHON_INSTALL_DIR=/opt/app/.uv-python

WORKDIR /opt/app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

COPY spark_app/ spark_app/
COPY catalog/ catalog/

# ConfigLoader requires .env.{env} to exist on disk; real values arrive separately via
# spark.kubernetes.driver.secretKeyRef.* (see each app's app.conf). load_dotenv() never
# overrides an already-set var, so an empty placeholder is enough.
RUN touch .env.homelab

RUN chown -R spark:spark /opt/app

# entrypoint.py runs as a bare script path, so only its own dir lands on sys.path by
# default — add the repo root for `import spark_app...`.
ENV PYTHONPATH=/opt/app
ENV PYSPARK_PYTHON=/opt/app/.venv/bin/python3
ENV PATH="/opt/app/.venv/bin:${PATH}"

# Base image's own ENTRYPOINT/CMD stays — spark-submit --deploy-mode cluster needs it.
USER spark
