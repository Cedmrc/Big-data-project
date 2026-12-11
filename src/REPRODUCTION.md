# Reproduction and validation guide

This guide complements the one-page project README with the full execution sequence, the recorded results, and recovery commands. Execute the Bash commands from the repository root in an Onyxia VS Code PySpark service, except for the initial clone. [Project README](../README.md)

## 1. Execution environment and input

- Use PySpark 4.3.0 and Java 21 in Onyxia. The commands also use Python 3, Git, uv, the DuckDB CLI, AWS CLI v2, kubectl, Helm, and curl.
- Configure a current AWS CLI shared profile called `default` through Onyxia Data Storage. The namespace and personal bucket share the same name on the reference deployment.
- Keep the PySpark service in the namespace that hosts Polaris and Trino. The scripts use `$KUBERNETES_NAMESPACE` for its value.
- Save the original Kaggle download as `archive.zip` beside the repository. Ingestion validates the size and SHA-256 of the selected CSV.

The Silver scripts install the dbt and PyIceberg dependencies from the repository. The Polaris deployment uses Apache Polaris 1.8.0 with a PostgreSQL metastore. Trino and Hop versions are pinned by the deployment manifest and installation script.

The project uses `beer_profile_and_ratings.csv` from the Beer Profile and Ratings Data Set by ruthgn. The reference download was recorded on 10 December 2026. The CSV has 3,197 records, 25 columns, and 1,249,676 bytes. It has SHA-256 `addc880893b788bf916d5c4bf28506c4d2b73bb250f92de32ae73520f7b092e9`. The archive also contains lookup files and a workbook. [Kaggle dataset](https://www.kaggle.com/datasets/ruthgn/beer-profile-and-ratings-data-set) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

```bash
cd /home/onyxia/work
git clone https://github.com/Cedmrc/Big-data-project.git bigdata_project
cd bigdata_project
BUCKET="$KUBERNETES_NAMESPACE"
S3_ENDPOINT=https://s3.seaweedfs.adm.adaltas.cloud
```

## 2. Data flow and table contracts

```mermaid
flowchart LR
    Kaggle["Kaggle CSV archive"] --> Ingest["Kubernetes Job"]
    Ingest --> Bronze["S3 Bronze CSV"]
    Bronze --> Audit["DuckDB audit and Spark RDD cross-check"]
    Bronze --> DBT["dbt with DuckDB"]
    DBT --> Silver["S3 Silver Parquet"]
    Silver --> Spark["PySpark write and PyIceberg snapshot"]
    Spark --> Polaris["Silver Iceberg registered in Polaris"]
    Polaris --> Trino["Trino ranking query"]
    Trino --> Gold["Gold Iceberg table"]
    Gold --> CSV["S3 Gold CSV"]
    Hop["Apache Hop workflow"] --> Trino
    Hop --> CSV
```

Bronze retains the original CSV bytes. Silver has one row per beer, brewery, and style. Gold has one row per eligible style. The Trino SQL groups an explicit Silver snapshot and calculates `SUM(review_overall * number_of_reviews) / SUM(number_of_reviews)`. It orders styles by score descending and then style ascending, assigns consecutive ranks, and stores scores at six decimal places. [Silver dbt model](silver/models/beer_ratings.sql) · [Gold SQL](gold/build_gold.sql)

| Layer | Fields and types |
|---|---|
| Silver | `beer_name`, `brewery`, and `style` as strings · `review_overall` as `DECIMAL(7,6)` · `number_of_reviews` as `BIGINT` |
| Gold | `rank`, `beer_count`, and `total_reviews` as `BIGINT` · `style` as `VARCHAR` · `weighted_mean` as `DECIMAL(7,6)` |

The dbt tests cover null values, rating and review-count ranges, beer identity uniqueness, and reference totals. The validated Silver table contains 3,197 beer rows, 111 styles, and 745,812 reviews. Of those styles, 91 meet the 20-beer minimum. [dbt model tests](silver/models/beer_ratings.yml) · [Reference totals test](silver/tests/reference_coverage.sql)

| Layer | Path in the reference bucket |
|---|---|
| Bronze input | `s3://user-c-morciano-ece/bigdata_project/raw/beer_profile_and_ratings.csv` |
| Silver Parquet | `s3://user-c-morciano-ece/bigdata_project/silver/beer_ratings.parquet` |
| Silver Iceberg files | `s3://user-c-morciano-ece/warehouse/silver/` |
| Gold Iceberg files | `s3://user-c-morciano-ece/warehouse/gold/` |
| Gold delivery CSV | `s3://user-c-morciano-ece/bigdata_project/gold/beer_style_ratings.csv` |

## 3. Reproduce the pipeline

### Bronze ingestion and audits

The ingestion script mounts the source archive in a Kubernetes Job and uploads the verified CSV to the personal bucket. The audit commands use that same object. The Python check calculates Wild Ale's weighted score from the original CSV.

```bash
bash src/bronze/run_ingest_job.sh ../archive.zip

AUDIT_DIR="$(mktemp -d)"
CSV="$AUDIT_DIR/beer_profile_and_ratings.csv"
aws --profile default --endpoint-url "$S3_ENDPOINT" --region us-east-1 \
  s3 cp "s3://$BUCKET/bigdata_project/raw/beer_profile_and_ratings.csv" "$CSV"

printf "SET VARIABLE beer_csv = '%s';\n.read src/bronze/inspect_beer_csv.sql\n" "$CSV" |
  duckdb -batch -bail
spark-submit --master 'local[2]' src/bronze/inspect_beer_rdd.py "$CSV"
python3 src/verify_style_rating.py "$CSV" "Wild Ale" 4.269975 23 5219
```

The DuckDB audit found 63 repeated beer names across 194 rows. The 12 beers named Oktoberfest belong to 12 breweries, so the Silver identity uses beer name, brewery, and style. The placeholder description for Alpha King was found once. The ranking selects rating fields and retains that beer's valid rating. The 69 beers with a single review remain valid and carry a weight of one each. The reference input has zero duplicate Silver identities and zero records outside the scoring rules. [DuckDB audit](../evidence/07_bronze_duckdb.png) · [RDD audit](../evidence/08_bronze_pyspark_rdd.png)

### Silver Parquet and Iceberg registration

The dbt build validates the model and checks the published Parquet by downloading it. The Iceberg conversion writes Parquet with PySpark 4.3 and commits an Iceberg v2 snapshot with PyIceberg. The conversion checks row equality and registration checks that Polaris serves the same snapshot.

```bash
bash src/silver/run_silver.sh "$BUCKET"
bash src/polaris/deploy_polaris.sh "$BUCKET"
bash src/silver/iceberg/run_iceberg.sh convert "$BUCKET"
bash src/silver/iceberg/run_iceberg.sh register "$BUCKET"
```

Keep the conversion and registration in the same PySpark service. The conversion saves its metadata pointer in `~/work/.beer-iceberg-spark43/`. The recorded Silver snapshot is `5930357317374093839`. [dbt build](../evidence/09_silver_dbt_build.png) · [Iceberg conversion](../evidence/11_silver_iceberg.png) · [Polaris registration](../evidence/12_polaris_registration.png)

### Trino and Apache Hop

Deploy the single-node Trino 484 service in the same namespace as Polaris. Hop 2.20.0 and the Trino JDBC 484 driver are installed into `~/work/.beer-hop/` by the installer.

```bash
kubectl -n "$BUCKET" apply -f k8s/trino/gold-trino.yaml
kubectl -n "$BUCKET" rollout status deployment/beer-trino --timeout=10m
curl --noproxy '*' -fsS --max-time 10 http://beer-trino:8080/v1/info

bash src/hop/install_hop.sh
bash src/hop/run_hop_gold.sh

aws --profile default --endpoint-url "$S3_ENDPOINT" --region us-east-1 \
  s3 ls "s3://$BUCKET/bigdata_project/gold/"
```

Hop checks the current Silver snapshot, runs the SQL through JDBC, and exports the ranking in rank order. It runs the independent calculation before publication. The runner downloads the published CSV and compares it byte for byte with the export. For the standalone Trino run, use `bash src/gold/run_gold.sh`. [Trino deployment](../k8s/trino/gold-trino.yaml) · [Hop workflow](hop/produce_gold.hwf) · [Gold verification](gold/verify_gold.py)

## 4. Results and measured alternatives

The Gold dataset answers the research question with 91 eligible styles. The five highest-scoring styles in the recorded run are shown below.

| Rank | Style | Beers | Reviews | Weighted mean |
|---:|---|---:|---:|---:|
| 1 | Wild Ale | 23 | 5,219 | 4.269975 |
| 2 | Stout - American Imperial | 34 | 23,316 | 4.147131 |
| 3 | Farmhouse Ale - Saison | 31 | 10,769 | 4.119835 |
| 4 | Lambic - Gueuze | 25 | 3,658 | 4.110169 |
| 5 | Stout - Oatmeal | 33 | 14,660 | 4.109823 |

The independent Bronze calculation returned 4.269975031 for Wild Ale. The absolute difference from the stored six-decimal result was 0.000000031. Both calculations returned 23 beers and 5,219 reviews. [Independent verification](../evidence/04_independent_verification.png) · [Trino results](../evidence/13_trino_gold_ranking.png)

```bash
bash src/benchmark_formats.sh "$BUCKET"
```

| Spark output format | Trials in seconds | Median | Data bytes |
|---|---|---:|---:|
| Parquet | 38.160, 38.910, 35.390 | 38.160 s | 4,483 |
| CSV | 37.450, 36.280, 34.910 | 36.280 s | 4,520 |

All six runs produced the same ranking checksum. The measurement covered Spark startup, processing and S3 output for 91 ranked rows. Parquet preserves the typed Silver schema, Iceberg and Polaris provide the snapshot and catalog used by Trino, and the CSV gives readers a portable final result. [Benchmark script](benchmark_formats.sh) · [Benchmark output](../evidence/05_csv_parquet_benchmark.png)

### Limitations and a larger dataset

The ranking reflects the selected Kaggle sample and the distribution of review counts across its beers. A high-volume beer contributes more to its style's mean. The minimum size applies to the number of beers, so styles close to that threshold can enter or leave the ranking with new observations.

At 100 times the reference size, the raw CSV would be about 125 MB with similar row widths. Large archives should enter S3 directly because the Bronze Kubernetes Job mounts its archive through a ConfigMap with a 1 MiB limit. Silver conversion and equality checks should work in partitions to limit memory use, and the format test should be rerun at that scale. Update the reference hash and expected counts when adopting a new baseline. [Kubernetes ConfigMaps](https://kubernetes.io/docs/concepts/configuration/configmap/)

A cutoff sensitivity calculation that repeats each reference row 100 times makes all 111 styles eligible before identity validation. Each style's mean stays the same. IPA - New England, which had four beers and 724 reviews in the original sample, would lead that calculation at 4.557321. The production uniqueness test would reject those duplicate identities. A larger collection of distinct beers requires recomputing the means and ranks.

## 5. Resume after an interruption

| Situation | Resume point |
|---|---|
| The Bronze Job failed | Inspect the Job output, then rerun the ingestion script with the reference archive and a current S3 profile. |
| Silver Parquet exists and conversion is pending | Run the Iceberg conversion from the same PySpark setup. |
| Iceberg conversion succeeded and registration is pending | Run registration in the same service with its saved metadata pointer. |
| Silver is already registered | Use the registered table for the next Trino or Hop run. |
| Hop stopped after loading the Silver snapshot | Inspect the log directory printed by Hop, then rerun the workflow after correcting the failing step. |

Renew the shared `default` profile in Onyxia Data Storage when the S3 session expires. Refresh the Kubernetes Secret before restarting Polaris and Trino. The rollout strategy below lets the single Polaris pod be replaced within the Onyxia quota and temporarily interrupts its API.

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

## 6. Evidence index

Keep the Onyxia namespace or identifier and the execution timestamp visible in each screenshot used in the report.

| Evidence | What it records |
|---|---|
| [01](../evidence/01_s3_raw_dataset.png) | Original CSV in the Onyxia bucket |
| [02](../evidence/02_spark_execution.png), [03](../evidence/03_s3_processed.png) | Initial Spark ranking and its S3 output |
| [04](../evidence/04_independent_verification.png), [05](../evidence/05_csv_parquet_benchmark.png) | Independent score verification and the format benchmark |
| [06](../evidence/06_bronze_kubernetes.png), [07](../evidence/07_bronze_duckdb.png), [08](../evidence/08_bronze_pyspark_rdd.png) | Bronze ingestion Job and the two audits |
| [09](../evidence/09_silver_dbt_build.png), [10](../evidence/10_silver_parquet_s3.png) | dbt build and Silver Parquet on S3 |
| [11](../evidence/11_silver_iceberg.png), [12](../evidence/12_polaris_registration.png) | Iceberg snapshot and Polaris registration |
| [13](../evidence/13_trino_gold_ranking.png), [14](../evidence/14_gold_csv_s3.png), [15](../evidence/15_apache_hop_gold.png) | Trino ranking, final S3 CSV, and Hop publication |
