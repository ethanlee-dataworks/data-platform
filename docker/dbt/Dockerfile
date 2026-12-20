# dbt with DuckDB inside, for the gold tables (dbt/).
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

RUN useradd --create-home --uid 1000 app && mkdir /app && chown app /app
USER app
WORKDIR /app
ENV PATH="/app/.venv/bin:${PATH}" PYTHONUNBUFFERED=1
ENV DBT_PROFILES_DIR=/app/dbt DBT_TARGET_PATH=/tmp/dbt/target DBT_LOG_PATH=/tmp/dbt/logs DBT_SEND_ANONYMOUS_USAGE_STATS=false

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-cache --only-group dbt \
 && python -c "import duckdb; [duckdb.sql(f'INSTALL {e}') for e in ('httpfs', 'iceberg', 'icu')]"

COPY dbt/ dbt/
WORKDIR /app/dbt
