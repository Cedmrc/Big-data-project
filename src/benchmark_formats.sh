#!/usr/bin/env bash
set -euo pipefail

bucket="${1:?Usage: bash src/benchmark_formats.sh BUCKET}"
export AWS_PROFILE=default
export LC_ALL=C

endpoint=https://s3.seaweedfs.adm.adaltas.cloud
raw="s3a://$bucket/bigdata_project/raw/beer_profile_and_ratings.csv"
prefix="bigdata_project/benchmarks/$(date -u +%Y%m%dT%H%M%SZ)-$$"
work="$(mktemp -d)"
results="$work/results.tsv"

spark_options=(
  --master 'local[2]'
  --conf "spark.hadoop.fs.s3a.endpoint=$endpoint"
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1
  --conf spark.hadoop.fs.s3a.path.style.access=true
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider
)

printf 'Run logs %s\n' "$work"
printf 'format\tseconds\tbytes\tstyles\tchecksum\n' > "$results"

for run in 1 2 3; do
  formats=(parquet csv)
  if [[ "$run" == 2 ]]; then
    formats=(csv parquet)
  fi

  for format in "${formats[@]}"; do
    key="$prefix/$format/run-$run/"
    log="$work/$format-$run.log"
    printf 'Running %s trial %s\n' "$format" "$run"

    if ! { time -p spark-submit "${spark_options[@]}" src/beer_style_ratings.py \
      "$raw" "s3a://$bucket/$key" --format "$format"; } >"$log" 2>&1; then
      cat "$log" >&2
      exit 1
    fi

    bytes="$(aws --profile "$AWS_PROFILE" --endpoint-url "$endpoint" \
      --region us-east-1 s3 ls "s3://$bucket/$key" --recursive |
      awk '$4 ~ /\/part-.*\.(parquet|csv)$/ { bytes += $3 } END { print bytes + 0 }')"
    seconds="$(awk '$1 == "real" {print $2}' "$log")"
    styles="$(awk '/^Ranked styles / {print $3}' "$log")"
    checksum="$(awk '/^Ranking SHA-256 / {print $3}' "$log")"

    printf '%s\t%s\t%s\t%s\t%s\n' \
      "$format" "$seconds" "$bytes" "$styles" "$checksum" >> "$results"
  done
done

python3 - "$results" <<'PY'
import csv
import sys
from statistics import median

with open(sys.argv[1], newline="", encoding="utf-8") as source:
    results = list(csv.DictReader(source, delimiter="\t"))

checksums = {row["checksum"] for row in results}
if (
    len(results) != 6
    or {row["styles"] for row in results} != {"91"}
    or len(checksums) != 1
    or "" in checksums
    or any(int(row["bytes"]) <= 0 for row in results)
):
    raise SystemExit("Benchmark failed validation. Check the run logs.")

print("Ranking check PASS (91 styles, same checksum across all six runs)")
print(f"Ranking SHA-256 {next(iter(checksums))}")
print("Format   Run times (s)              Median (s)   Data bytes per run")
for output_format in ("parquet", "csv"):
    runs = [row for row in results if row["format"] == output_format]
    times = [float(row["seconds"]) for row in runs]
    times_text = ", ".join(f"{value:.3f}" for value in times)
    sizes_text = ", ".join(row["bytes"] for row in runs)
    print(f"{output_format:<8} {times_text:<26} {median(times):>10.3f}   {sizes_text}")
PY

printf 'Benchmark outputs s3://%s/%s/\n' "$bucket" "$prefix"
TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "${KUBERNETES_NAMESPACE:-}"
