#!/usr/bin/env bash
set -euo pipefail

bucket="${1:?Usage: bash src/silver/run_silver.sh BUCKET}"
namespace="${KUBERNETES_NAMESPACE:-$bucket}"
project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work_dir="$(mktemp -d)"
endpoint=https://s3.seaweedfs.adm.adaltas.cloud
bronze_uri="s3://$bucket/bigdata_project/raw/beer_profile_and_ratings.csv"
silver_uri="s3://$bucket/bigdata_project/silver/beer_ratings.parquet"
bronze_sha256=addc880893b788bf916d5c4bf28506c4d2b73bb250f92de32ae73520f7b092e9
aws_cli=(aws --profile default --endpoint-url "$endpoint" --region us-east-1)

export BEER_BRONZE_CSV="$work_dir/beer_profile_and_ratings.csv"
export BEER_DUCKDB_PATH="$work_dir/beer_silver.duckdb"
export BEER_SILVER_PARQUET="$work_dir/beer_ratings.parquet"
export UV_PROJECT_ENVIRONMENT="$work_dir/venv"
export DBT_ENGINE_LOG_PATH="$work_dir/dbt-logs"
export DBT_ENGINE_TARGET_PATH="$work_dir/dbt-target"
export DBT_SEND_ANONYMOUS_USAGE_STATS=false

printf 'Silver run files %s\n' "$work_dir"
"${aws_cli[@]}" s3 cp "$bronze_uri" "$BEER_BRONZE_CSV" --only-show-errors
printf '%s  %s\n' "$bronze_sha256" "$BEER_BRONZE_CSV" | sha256sum --check

uv run --project "$project_dir" dbt build \
  --project-dir "$project_dir" --profiles-dir "$project_dir"
TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "$namespace"

"${aws_cli[@]}" s3 cp "$BEER_SILVER_PARQUET" "$silver_uri" --only-show-errors

readback="$work_dir/readback.parquet"
"${aws_cli[@]}" s3 cp "$silver_uri" "$readback" --only-show-errors
local_checksum="$(sha256sum "$BEER_SILVER_PARQUET")"
printf '%s  %s\n' "${local_checksum%% *}" "$readback" | sha256sum --check

duckdb -batch -bail <<SQL
CREATE TEMP VIEW published_silver AS
SELECT * FROM read_parquet('$readback');
DESCRIBE published_silver;
SELECT
    count(*) AS beer_rows,
    count(DISTINCT style) AS styles,
    sum(number_of_reviews) AS reviews
FROM published_silver;
SELECT style, count(*) AS beers, sum(number_of_reviews) AS reviews
FROM published_silver
WHERE style = 'Wild Ale'
GROUP BY style;
SQL

printf 'Silver Parquet %s\n' "$silver_uri"
"${aws_cli[@]}" s3 ls "$silver_uri"
TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "$namespace"
