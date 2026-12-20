# Simulated ad server and advertiser (simulator/). Its own image: it stands in for systems outside the platform.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

RUN useradd --create-home --uid 1000 app && mkdir /app && chown app /app
USER app
WORKDIR /app
ENV PATH="/app/.venv/bin:${PATH}" PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-cache --only-group simulator \
 && python -c "import duckdb; duckdb.sql('INSTALL httpfs')"

COPY simulator/__init__.py simulator/
COPY simulator/criteo/ simulator/criteo/
