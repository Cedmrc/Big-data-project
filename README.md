cd /home/onyxia/work/bigdata_project
git pull --ff-only origin main

cat > README.md <<'MD'
# Beer Style Ratings on Onyxia

**Authors** MORCIANO, Cédric and KEFIF, Sacha.

**Prerequisites** Onyxia VS Code PySpark 4.3.0 with Hadoop S3A, Python 3, AWS CLI and Git. Configure an active AWS profile named `default` from Onyxia's S3 Profile Details.

**Dataset** [Beer Profile and Ratings Data Set](https://www.kaggle.com/datasets/ruthgn/beer-profile-and-ratings-data-set) by `ruthgn`, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The reference copy was downloaded on 10 December 2026. The raw CSV contains 3,197 records and is 1,249,676 bytes.

**Problem statement** Which beer styles rank highest by review-count-weighted mean overall rating among styles with at least 20 beers with valid ratings and positive review counts?

**S3 paths** In bucket `user-c-morciano-ece`, bronze is `bigdata_project/raw/beer_profile_and_ratings.csv` and gold is `bigdata_project/processed/style_ratings/` (Parquet). Silver is the validated DataFrame inside the Spark job.

## Reproduction

1. Download the Kaggle ZIP and upload the extracted `beer_profile_and_ratings.csv` to the bronze path via Onyxia's Data Storage. Set `BUCKET` to your own bucket if needed.
2. Run in the Onyxia Bash terminal. Use the Wild Ale values printed by Spark in the verification command. The example uses the recorded result.

```bash
git clone https://github.com/Cedmrc/Big-data-project.git bigdata_project
cd bigdata_project
export AWS_PROFILE=default
BUCKET=user-c-morciano-ece
ENDPOINT=https://s3.seaweedfs.adm.adaltas.cloud
PROVIDER=software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider
ROOT="$BUCKET/bigdata_project"
KEY="$ROOT/raw/beer_profile_and_ratings.csv"
spark-submit --master 'local[2]' \
  --conf "spark.hadoop.fs.s3a.endpoint=$ENDPOINT" \
  --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=$PROVIDER" \
  src/beer_style_ratings.py "s3a://$KEY" "s3a://$ROOT/processed/style_ratings/"
CSV="$(mktemp)"
aws --endpoint-url "$ENDPOINT" --region us-east-1 s3 cp "s3://$KEY" "$CSV"
python3 src/verify_style_rating.py "$CSV" "Wild Ale" 4.269975 23 5219
bash src/benchmark_formats.sh "$BUCKET"
```

**Restart** Relaunch PySpark with a fresh S3 profile, reopen or reclone the checkout, and rerun from `export AWS_PROFILE=default`. The ranking job overwrites the gold prefix. [Execution evidence](evidence/).
MD

git diff --check
git --no-pager diff -- README.md