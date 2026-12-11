# Beer Style Ratings on Onyxia

**Authors** MORCIANO, Cédric and KEFIF, Sacha.

**Prerequisites** Onyxia VS Code PySpark 4.3.0 with Java 21, Python 3, uv, DuckDB CLI, AWS CLI v2, kubectl, and Helm. Set up an active `default` AWS shared profile from Onyxia Data Storage.

**Dataset** Beer Profile and Ratings Data Set by ruthgn, downloaded on 10 December 2026. The selected CSV contains 3,197 records and is 1,249,676 bytes. [Kaggle dataset](https://www.kaggle.com/datasets/ruthgn/beer-profile-and-ratings-data-set) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

**Research question** Which beer styles rank highest by review-count-weighted mean overall rating among styles with at least 20 beers with valid ratings and positive review counts?

**S3 paths** The project bucket is `s3://user-c-morciano-ece/`.

| Layer | Object key or prefix |
|---|---|
| Bronze | `bigdata_project/raw/beer_profile_and_ratings.csv` |
| Silver | `bigdata_project/silver/beer_ratings.parquet`, `warehouse/silver/` |
| Gold | `bigdata_project/gold/beer_style_ratings.csv`, `warehouse/gold/` |

**Reproduction** Save the Kaggle download as `archive.zip` in the Onyxia `work` folder. Run these commands there on a fresh setup. The scripts use the current namespace as the bucket name.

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

**Restart** Keep the same PySpark service through Iceberg registration. With Silver registered and Trino running, rerun Hop to refresh Gold. [Audits, benchmark, and recovery](src/REPRODUCTION.md)

**Result** The Gold table `polaris.gold.beer_style_ratings` contains 91 styles. Wild Ale ranks first at 4.269975 from 23 beers and 5,219 reviews. [Independent verification](evidence/04_independent_verification.png) · [Execution evidence](evidence/)
