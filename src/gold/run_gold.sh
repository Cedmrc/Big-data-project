#!/usr/bin/env bash
set -euo pipefail

namespace="${KUBERNETES_NAMESPACE:?Run from an Onyxia service}"
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
working_dir="$(mktemp -d)"
trap 'rm -f -- "$working_dir/build_gold.sql" "$working_dir/beer_profile_and_ratings.csv" "$working_dir/beer_style_ratings.csv" "$working_dir/download.csv"; rmdir -- "$working_dir"' EXIT

cd "$repo"
aws_cli=(aws --profile default --endpoint-url https://s3.seaweedfs.adm.adaltas.cloud --region us-east-1)

trino() {
  kubectl -n "$namespace" exec deployment/beer-trino -c trino -- \
    java -Xmx128m -jar /usr/bin/trino --server http://127.0.0.1:8080 --user beer_analyst "$@"
}

query='SELECT "rank", style, beer_count, total_reviews, weighted_mean
       FROM polaris.gold.beer_style_ratings ORDER BY "rank"'

prepare_sql() {
  local sql_path="$1"
  local version silver_snapshot silver_stats

  version="$(trino --output-format TSV --execute 'SELECT version()')"
  printf 'Trino version %s\n' "$version"

  silver_snapshot="$(trino --output-format TSV --execute \
    "SELECT snapshot_id FROM polaris.silver.\"beer_ratings\$refs\" WHERE name = 'main'")"
  if [[ ! "$silver_snapshot" =~ ^[0-9]+$ ]]; then
    printf '%s\n' 'Expected a Silver Iceberg snapshot on the main branch.' >&2
    exit 1
  fi

  silver_stats="$(trino --output-format TSV --execute "
    SELECT count(*), count(DISTINCT style), sum(number_of_reviews)
    FROM polaris.silver.beer_ratings FOR VERSION AS OF $silver_snapshot
  ")"
  printf 'Silver table polaris.silver.beer_ratings\nSilver snapshot %s\n' "$silver_snapshot"
  printf 'Silver rows, distinct styles, reviews %s\n' "$silver_stats"
  if [[ "$silver_stats" != $'3197\t111\t745812' ]]; then
    printf '%s\n' 'Silver totals differ from the validated beer dataset.' >&2
    exit 1
  fi
  sed "s/__SILVER_SNAPSHOT__/$silver_snapshot/g" src/gold/build_gold.sql > "$sql_path"
}

publish_csv() {
  local ranking="$1"
  local bronze="$working_dir/beer_profile_and_ratings.csv"
  local output

  "${aws_cli[@]}" s3 cp "s3://$namespace/bigdata_project/raw/beer_profile_and_ratings.csv" \
    "$bronze" --only-show-errors
  python3 -m src.gold.verify_gold "$ranking" "$bronze"

  output="s3://$namespace/bigdata_project/gold/beer_style_ratings.csv"
  "${aws_cli[@]}" s3 cp "$ranking" "$output" --only-show-errors
  "${aws_cli[@]}" s3 cp "$output" "$working_dir/download.csv" --only-show-errors
  cmp "$ranking" "$working_dir/download.csv"

  printf 'Gold table polaris.gold.beer_style_ratings\n'
  trino --output-format ALIGNED --execute "$query LIMIT 5"
  printf 'Gold CSV %s\n' "$output"
  printf '%s\n' 'PASS: Gold ranking verified and the published CSV matches the Trino export.'
  TZ=Europe/Paris date -Iseconds
  printf 'Onyxia namespace %s\n' "$namespace"
}

case "${1:-run}" in
  prepare-sql)
    prepare_sql "${2:?Supply the path for the prepared SQL}"
    ;;
  publish-csv)
    publish_csv "${2:?Supply the path to the exported CSV}"
    ;;
  run)
    sql_file="$working_dir/build_gold.sql"
    ranking="$working_dir/beer_style_ratings.csv"
    prepare_sql "$sql_file"
    trino --execute "$(<"$sql_file")"
    trino --output-format CSV_HEADER --execute "$query" > "$ranking"
    publish_csv "$ranking"
    ;;
  *)
    printf '%s\n' 'Usage: bash src/gold/run_gold.sh [prepare-sql SQL_PATH | publish-csv CSV_PATH]' >&2
    exit 2
    ;;
esac
