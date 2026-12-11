#!/usr/bin/env bash
set +x
set -euo pipefail

usage='Usage: bash src/silver/iceberg/run_iceberg.sh {convert|register} BUCKET'
action="${1:?$usage}"
bucket="${2:?$usage}"
namespace="${KUBERNETES_NAMESPACE:?Run from an Onyxia service}"
case "$action" in
  convert|register) ;;
  *) printf '%s\n' "$usage" >&2; exit 2 ;;
esac
if [[ ! "$bucket" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]; then
  printf '%s\n' 'Supply a valid S3 bucket name.' >&2
  exit 2
fi

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
run_dir="$HOME/work/.beer-iceberg-spark43"
endpoint=https://s3.seaweedfs.adm.adaltas.cloud
export AWS_PROFILE=default
export BEER_S3_ENDPOINT="$endpoint"
export UV_PROJECT_ENVIRONMENT="$run_dir/venv"

mkdir -p "$run_dir"
exec 9>"$run_dir/run.lock"
flock 9

if [[ "$action" == register ]]; then
  if [[ -z "${POLARIS_DEV_CREDENTIAL:-}" ]]; then
    if [[ "${POLARIS_URI:-http://beer-polaris:8181}" == http://beer-polaris:8181 &&
          -n "$(kubectl -n "$namespace" get svc beer-polaris --ignore-not-found -o name)" ]]; then
      POLARIS_URI=http://beer-polaris:8181
      POLARIS_DEV_CREDENTIAL="$(kubectl -n "$namespace" get secret beer-polaris-client \
        -o 'jsonpath={.data.credential}' | base64 -d)"
    elif [[ -r "$HOME/.polaris-credentials.env" ]]; then
      source "$HOME/.polaris-credentials.env"
    else
      POLARIS_DEV_CREDENTIAL="$(kubectl -n "$namespace" logs job/polaris-bootstrap |
        jq -Rr 'fromjson? | select(.principal == "dev") |
          .credentials | select(.clientId and .clientSecret) |
          [.clientId, .clientSecret] | join(":")' |
        tail -n 1)"
    fi
  fi
  : "${POLARIS_DEV_CREDENTIAL:?Load the Polaris client credential for the chosen service}"
  export POLARIS_DEV_CREDENTIAL
  export POLARIS_URI="${POLARIS_URI:-http://polaris:8181}"
  export POLARIS_CATALOG="${POLARIS_CATALOG:-$bucket}"
fi

uv sync --project "$project_dir"
export PYSPARK_PYTHON="$UV_PROJECT_ENVIRONMENT/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"

spark-submit --master 'local[2]' \
  --conf "spark.pyspark.python=$PYSPARK_PYTHON" \
  --conf "spark.pyspark.driver.python=$PYSPARK_DRIVER_PYTHON" \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.parquet.fieldId.write.enabled=false \
  --conf "spark.hadoop.fs.s3a.endpoint=$endpoint" \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider \
  --conf 'spark.redaction.regex=(?i)secret|password|token|access[.]?key|credential' \
  "$project_dir/publish_iceberg.py" "$action" "$bucket" "$run_dir/$bucket.json"

TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "$namespace"
