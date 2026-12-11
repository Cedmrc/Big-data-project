# Beer Style Ratings on Onyxia

**Authors** · MORCIANO, Cédric · KEFIF, Sacha

**Prerequisites** · Onyxia VS Code PySpark 4.3.0 with Java 21, Python 3, Git, uv, the DuckDB CLI, AWS CLI v2, kubectl, and Helm. Use a personal namespace with Kubernetes deployment permissions and configure the `default` shared AWS profile from Onyxia Data Storage.

**Dataset** · Beer Profile and Ratings Data Set, published by ruthgn and downloaded on 10 December 2026. The project input, `beer_profile_and_ratings.csv`, contains 3,197 beer profiles and 25 columns. Its original size is 1,249,676 bytes (about 1.25 MB). Silver retains beer name, brewery, style, overall rating, and review count, covering 111 styles and 745,812 reviews. [Kaggle dataset](https://www.kaggle.com/datasets/ruthgn/beer-profile-and-ratings-data-set) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

**Problem statement** · Which beer styles rank highest by review-count-weighted mean overall rating among styles with at least 20 beers with valid ratings and positive review counts? Each beer's mean rating is weighted by its review count. Style name breaks ties before scores are displayed to six decimal places.

**S3 paths** · The reference bucket is `s3://user-c-morciano-ece/`.

| Layer | S3 object or prefix | Iceberg table in Trino |
|---|---|---|
| Bronze | `bigdata_project/raw/beer_profile_and_ratings.csv` | |
| Silver | `bigdata_project/silver/beer_ratings.parquet`, `warehouse/silver/` | `polaris.silver.beer_ratings` |
| Gold | `bigdata_project/gold/beer_style_ratings.csv`, `warehouse/gold/` | `polaris.gold.beer_style_ratings` |

**Reproduction** · Save the original Kaggle ZIP as `archive.zip` in the Onyxia `work` folder. Run each command in order from that folder on a fresh setup. Ingestion uses a Kubernetes Job, dbt and DuckDB build Silver, PySpark and PyIceberg prepare the Iceberg snapshot, and Hop runs the Trino Gold build and CSV publication.

```bash
git clone https://github.com/Cedmrc/Big-data-project.git bigdata_project
cd bigdata_project
BUCKET="$KUBERNETES_NAMESPACE"
bash src/bronze/run_ingest_job.sh ../archive.zip
bash src/silver/run_silver.sh "$BUCKET"
bash src/polaris/deploy_polaris.sh "$BUCKET"
bash src/silver/iceberg/run_iceberg.sh convert "$BUCKET"
bash src/silver/iceberg/run_iceberg.sh register "$BUCKET"
kubectl -n "$BUCKET" apply -f k8s/trino/gold-trino.yaml
kubectl -n "$BUCKET" rollout status deployment/beer-trino --timeout=10m
bash src/hop/install_hop.sh
bash src/hop/run_hop_gold.sh
```

**Restart** · Keep the same PySpark service through Iceberg registration so the saved metadata pointer remains available. With Silver registered and Trino ready, rerun Hop. If the S3 session expires, renew the shared profile and reload the service credentials. [Recovery commands](src/REPRODUCTION.md#5-resume-after-an-interruption)

**Verify** · Expect the Hop publication check to pass and the Gold CSV to contain 91 styles. Wild Ale ranks first at **4.269975** from 23 beers and 5,219 reviews. [Independent check](evidence/04_independent_verification.png) · [Full runbook, schema, benchmark, and evidence](src/REPRODUCTION.md)
