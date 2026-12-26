#!/usr/bin/env bash
# Run one pipeline stage locally in the task image (same image Kestra uses), with the
# stack reached through host.docker.internal:<published port>.
#
#   ./deploy/run_stage.sh conform --report-out /app/artifacts/conform_report.json
#   ./deploy/run_stage.sh dbt                     # dbt build --target prod (writes gold)
#   DBT_TARGET=dev ./deploy/run_stage.sh dbt      # dbt build --target dev  (writes gold_dev)
#
# Stage args are passed through verbatim; /app/artifacts is the host ./artifacts dir.
# The `dbt` pseudo-stage runs the dbt CLI in the same image against the mounted dbt/ project.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
stage="$1"; shift
mkdir -p artifacts

image="${TASK_IMAGE:-lakehouse-task:1.1.0}"
common_env=(
  -e S3_ENDPOINT=http://host.docker.internal:8333
  -e S3_ACCESS_KEY -e S3_SECRET_KEY
  -e TRINO_HOST=host.docker.internal -e TRINO_PORT=8090 -e TRINO_CATALOG=lake
  -e MLFLOW_TRACKING_URI=http://host.docker.internal:5002
  -e PG_HOST=host.docker.internal -e PG_PORT=5442 -e PG_DB=lakehouse
  -e POSTGRES_USER -e POSTGRES_PASSWORD
  -e KESTRA_RUN_ID -e RUN_ID
)

if [ "$stage" = "dbt" ]; then
  target="${DBT_TARGET:-prod}"
  docker run --rm --add-host=host.docker.internal:host-gateway \
    "${common_env[@]}" \
    -v "$(pwd -W)/dbt:/app/dbt" \
    -v "$(pwd -W)/scripts:/app/scripts" \
    -v "$(pwd -W)/artifacts:/app/artifacts" \
    lakehouse-task:1.1.0 \
    dbt build --project-dir /app/dbt --profiles-dir /app/dbt --target "$target" "$@"
  exit $?
fi

docker run --rm --add-host=host.docker.internal:host-gateway \
  "${common_env[@]}" \
  -v "$(pwd -W)/scripts:/app/scripts" \
  -v "$(pwd -W)/artifacts:/app/artifacts" \
  "$image" python "/app/scripts/${stage}.py" "$@"
