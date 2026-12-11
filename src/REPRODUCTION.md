# Execution checks and recovery

Start with the setup in the [project README](../README.md). Run these commands from the repository root in the Onyxia terminal.

## Bronze audits and independent verification

Download the original CSV from S3. Use DuckDB to inspect its data quality and Spark RDDs to reproduce the rating aggregation directly from the raw records. The independent Python check compares the reported Gold result for Wild Ale with a fresh calculation from the same CSV.

```bash
BUCKET="$KUBERNETES_NAMESPACE"
AUDIT_DIR="$(mktemp -d)"
CSV="$AUDIT_DIR/beer_profile_and_ratings.csv"

aws --profile default --endpoint-url https://s3.seaweedfs.adm.adaltas.cloud \
  --region us-east-1 s3 cp "s3://$BUCKET/bigdata_project/raw/beer_profile_and_ratings.csv" "$CSV"

printf "SET VARIABLE beer_csv = '%s';\n.read src/bronze/inspect_beer_csv.sql\n" "$CSV" |
  duckdb -batch -bail

spark-submit --master 'local[2]' src/bronze/inspect_beer_rdd.py "$CSV"
python3 src/verify_style_rating.py "$CSV" "Wild Ale" 4.269975 23 5219
```

[DuckDB audit](../evidence/07_bronze_duckdb.png) · [Spark RDD audit](../evidence/08_bronze_pyspark_rdd.png) · [Independent check](../evidence/04_independent_verification.png)

## Parquet and CSV benchmark

The script runs three jobs per output format with the same input and ranking logic. It prints the median elapsed time and the bytes written for each format, and checks that all six rankings have the same checksum.

```bash
bash src/benchmark_formats.sh "$KUBERNETES_NAMESPACE"
```

[Benchmark evidence](../evidence/05_csv_parquet_benchmark.png)

## Rebuild Gold

Use the registered Silver table as input. The first command runs the standalone Trino build and checks. The second runs the Apache Hop workflow, which also rebuilds the ranking and publishes the CSV.

```bash
bash src/gold/run_gold.sh
bash src/hop/run_hop_gold.sh
```

[Trino execution](../evidence/13_trino_gold_ranking.png) · [Published CSV](../evidence/14_gold_csv_s3.png) · [Hop execution](../evidence/15_apache_hop_gold.png)

## Recover an interrupted run

If Silver conversion succeeded, run registration in the same PySpark service with its saved metadata pointer. Once the table is registered, use it for subsequent Gold runs. Each Hop run prints the directory containing its log and CSV.

If S3 returns `ExpiredToken`, renew the shared `default` profile in Onyxia Data Storage. Refresh the Kubernetes S3 Secret and restart Polaris and Trino to load it. The rollout strategy below lets the single Polaris pod be replaced within the Onyxia quota and temporarily interrupts its API.

```bash
BUCKET="$KUBERNETES_NAMESPACE"
python3 src/polaris/provision.py secrets "$BUCKET"
kubectl -n "$BUCKET" patch deployment beer-polaris --type=merge \
  -p '{"spec":{"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxSurge":0,"maxUnavailable":1}}}}'
kubectl -n "$BUCKET" rollout restart deployment/beer-polaris
kubectl -n "$BUCKET" rollout status deployment/beer-polaris --timeout=5m
kubectl -n "$BUCKET" rollout restart deployment/beer-trino
kubectl -n "$BUCKET" rollout status deployment/beer-trino --timeout=5m
```

Retry the interrupted command once the services are ready.
