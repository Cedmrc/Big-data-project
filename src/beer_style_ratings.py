from argparse import ArgumentParser
from hashlib import sha256

from pyspark.sql import SparkSession, Window, functions as F


def read_ratings(spark, raw_uri):
    return (
        spark.read.option("header", True)
        .option("escape", '"')
        .csv(raw_uri)
        .select(
            F.trim(F.col("Style")).alias("style"),
            F.col("review_overall").try_cast("double").alias("review_overall"),
            F.col("number_of_reviews").try_cast("long").alias("number_of_reviews"),
        )
    )


def rank_styles(valid_ratings):
    scores = (
        valid_ratings.groupBy("style")
        .agg(
            F.count("*").alias("beer_count"),
            F.sum("number_of_reviews").alias("total_reviews"),
            F.sum(F.col("review_overall") * F.col("number_of_reviews")).alias(
                "weighted_sum"
            ),
        )
        .where(F.col("beer_count") >= 20)
        .withColumn("weighted_mean", F.col("weighted_sum") / F.col("total_reviews"))
    )
    order = Window.orderBy(F.desc("weighted_mean"), F.asc("style"))
    return scores.withColumn("rank", F.row_number().over(order)).select(
        "rank", "style", "beer_count", "total_reviews", "weighted_mean"
    )


def main():
    parser = ArgumentParser(description="Rank beer styles by review-count-weighted mean rating.")
    parser.add_argument("raw_uri", help="S3A path to the original CSV")
    parser.add_argument(
        "output_uri", nargs="?", help="S3A directory for the Parquet ranking"
    )
    parser.add_argument(
        "--format", choices=("parquet", "csv"), default="parquet", help="Output format"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Beer style ratings").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        ratings = read_ratings(spark, args.raw_uri)
        rating = F.col("review_overall")
        valid = (
            (F.length("style") > 0)
            & (rating > 0)
            & (rating <= 5)
            & (F.col("number_of_reviews") > 0)
        )
        stats = ratings.agg(
            F.count("*").alias("input_rows"),
            F.count(F.when(valid, 1)).alias("valid_rows"),
            F.count_distinct(F.when(valid, F.col("style"))).alias("styles"),
        ).first()

        print(f"Input {args.raw_uri}")
        print(f"Spark master {spark.sparkContext.master}")
        print(f"Spark application {spark.sparkContext.applicationId}")
        print(f"Input rows {stats.input_rows}")
        print(f"Valid rows {stats.valid_rows}")
        print(f"Invalid rows {stats.input_rows - stats.valid_rows}")
        print(f"Distinct valid styles {stats.styles}")

        if args.output_uri is not None:
            ranking = rank_styles(ratings.where(valid))
            writer = ranking.write.mode("overwrite").format(args.format)
            reader = spark.read.format(args.format)
            if args.format == "csv":
                writer = writer.option("header", True)
                reader = reader.option("header", True).schema(ranking.schema)
            writer.save(args.output_uri)

            displayed = reader.load(args.output_uri).orderBy("rank").withColumn(
                "weighted_mean", F.round("weighted_mean", 6)
            )
            rows = displayed.toJSON().collect()
            checksum = sha256("\n".join(rows).encode("utf-8")).hexdigest()
            print(f"Output {args.output_uri}")
            print(f"Ranked styles {len(rows)}")
            print(f"Ranking SHA-256 {checksum}")
            displayed.show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
