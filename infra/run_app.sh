#!/usr/bin/env bash
# Run a Spark app for either --env local (docker run -v, live-mounted code) or
# --env homelab (submit a SparkApplication CR via infra/homelab/submit.py). Shared by
# the mise sample/sample:ingest tasks so the local-vs-homelab branch lives in one place —
# neither this script nor entrypoint.py ever "detects" dev/prod, the caller always passes
# --env explicitly.
set -euo pipefail

APP_NAME=""
ENV="local"
YMD="$(date +%Y-%m-%d)"
HMS="$(date +%H%M%S)"

while [ $# -gt 0 ]; do
  case "$1" in
  --app_name)
    APP_NAME="$2"
    shift 2
    ;;
  --env)
    ENV="$2"
    shift 2
    ;;
  --ymd)
    YMD="$2"
    shift 2
    ;;
  --hms)
    HMS="$2"
    shift 2
    ;;
  *)
    echo "unknown arg: $1" >&2
    exit 1
    ;;
  esac
done

if [ -z "$APP_NAME" ]; then
  echo "--app_name is required" >&2
  exit 1
fi

case "$ENV" in
local)
  # host.docker.internal lets the container reach the docker-compose stack's published
  # ports (localhost:9000/8181 on the host); .env.local's own S3A_ENDPOINT/ICEBERG_REST_URI
  # target `localhost`, which means something different inside the container, so override
  # just those two.
  docker run --rm \
    --add-host=host.docker.internal:host-gateway \
    --env-file .env.local \
    -e S3A_ENDPOINT=http://host.docker.internal:9000 \
    -e ICEBERG_REST_URI=http://host.docker.internal:8181 \
    -v "$(pwd)/spark_app:/opt/app/spark_app" \
    data-platform/spark:local \
    python /opt/app/spark_app/entrypoint.py \
    --app_name "$APP_NAME" --env local --ymd "$YMD" --hms "$HMS"
  ;;
homelab)
  BRANCH="$(git rev-parse --abbrev-ref HEAD)"
  uv run python infra/homelab/submit.py \
    --app_name "$APP_NAME" --branch "$BRANCH" --ymd "$YMD" --hms "$HMS"
  ;;
*)
  echo "unsupported --env: $ENV (local | homelab)" >&2
  exit 1
  ;;
esac
