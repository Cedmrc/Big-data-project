# Beer Style Ratings on Onyxia

## Authors

- MORCIANO, Cédric
- KEFIF, Sacha

## Prerequisites

An Onyxia PySpark service with S3 access, Git, and write access to the project bucket.

## Dataset

- **Source** [Beer Profile and Ratings Data Set by `ruthgn` on Kaggle](https://www.kaggle.com/datasets/ruthgn/beer-profile-and-ratings-data-set)
- **License** [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/)
- **Download date** 10 December 2026 for the public reference copy.
- **Raw input** `beer_profile_and_ratings.csv` (1,249,676 bytes uncompressed, 3,197 records).

## Problem statement

Which beer styles rank highest by review-count-weighted mean overall rating? Include styles with at least 20 beers rated above 0 and at most 5 with positive review counts.

## S3 paths

- **Raw** `s3://user-c-morciano-ece/bigdata_project/raw/beer_profile_and_ratings.csv`
- **Processed** `s3://user-c-morciano-ece/bigdata_project/processed/style_ratings/` (Parquet)

## Procedure for reproduction

1. Launch PySpark on Onyxia and open its terminal.

   ```sh
   git clone https://github.com/Cedmrc/Big-data-project.git bigdata_project
   cd bigdata_project
   spark-submit --version
   ```

2. Download the Kaggle ZIP, extract `beer_profile_and_ratings.csv`, and upload the original CSV to the raw path using Onyxia **My Files**.
3. Use the project bucket below or set `BUCKET` to your own writable Onyxia bucket. Run the planned Spark command once `src/beer_style_ratings.py` is implemented.

   ```sh
   BUCKET=user-c-morciano-ece
   RAW="s3a://$BUCKET/bigdata_project/raw/beer_profile_and_ratings.csv"
   OUT="s3a://$BUCKET/bigdata_project/processed/style_ratings/"
   spark-submit src/beer_style_ratings.py "$RAW" "$OUT"
   ```

4. If the service ends, relaunch PySpark and reopen the checkout. Rerun the job with the same raw CSV and overwrite the processed output at `$OUT`.
5. Recalculate `sum(review_overall * number_of_reviews) / sum(number_of_reviews)` for one style from the raw CSV using Python's `csv` module. The reference result for `Wild Ale` is 4.269975 across 23 beers and 5,219 reviews.
6. Save numbered S3 and execution screenshots in `evidence/` with the Onyxia ID or namespace, date, and time visible.
